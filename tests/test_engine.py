"""Comprehensive unit tests for Dataset Merge, Dedupe & Clean."""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from src.cli import main as cli_main
from src.engine import (
    DEFAULT_NORMALIZE,
    get_by_path,
    is_empty_row,
    merge_and_dedupe,
    normalize_string,
)
from src.loaders import parse_text_dataset, rows_to_csv_bytes


class TestNormalization(unittest.TestCase):
    def test_email_normalization(self):
        self.assertEqual(normalize_string("  Sales@Acme.COM  ", DEFAULT_NORMALIZE), "sales@acme.com")
        self.assertEqual(
            normalize_string("mailto:Hello@Example.Org?subject=Hi", DEFAULT_NORMALIZE),
            "hello@example.org",
        )

    def test_domain_normalization(self):
        self.assertEqual(
            normalize_string("https://www.Example.com/about?utm_source=x#top", DEFAULT_NORMALIZE),
            "example.com",
        )
        self.assertEqual(normalize_string("http://example.com/", DEFAULT_NORMALIZE), "example.com")
        self.assertEqual(normalize_string("www.example.com/pricing", DEFAULT_NORMALIZE), "example.com")

    def test_strip_url_params_without_domain_collapse(self):
        opts = dict(DEFAULT_NORMALIZE, normalizeDomain=False, stripUrlParams=True)
        self.assertEqual(
            normalize_string("https://www.Example.com/about/?utm_source=1#sec", opts),
            "https://www.example.com/about",
        )
        self.assertEqual(
            normalize_string("https://www.example.com/pricing?ref=abc", opts),
            "https://www.example.com/pricing",
        )
        self.assertNotEqual(
            normalize_string("https://example.com/a", opts),
            normalize_string("https://example.com/b", opts),
        )

    def test_phone_normalization_and_non_phone_safety(self):
        self.assertEqual(normalize_string("(602) 555-0142", DEFAULT_NORMALIZE), "6025550142")
        self.assertEqual(normalize_string("+1 602-555-0142", DEFAULT_NORMALIZE), "6025550142")
        self.assertEqual(normalize_string("1.602.555.0142", DEFAULT_NORMALIZE), "6025550142")
        self.assertEqual(normalize_string("2026-12-20", DEFAULT_NORMALIZE), "2026-12-20")
        self.assertEqual(normalize_string("12345.67", DEFAULT_NORMALIZE), "12345.67")


class TestConflictStrategies(unittest.TestCase):
    def setUp(self):
        self.rows = [
            (
                "src1",
                {
                    "email": "Alice@Acme.com",
                    "name": "Alice",
                    "phone": "",
                    "city": "Phoenix",
                    "meta": {"tier": "free", "notes": ""},
                },
            ),
            (
                "src2",
                {
                    "email": "mailto:alice@acme.com",
                    "name": "Alice Smith",
                    "phone": "602-555-0100",
                    "city": None,
                    "meta": {"tier": "pro", "notes": "VIP lead"},
                },
            ),
        ]

    def test_keep_first(self):
        res = merge_and_dedupe(self.rows, dedupe_fields=["email"], conflict_strategy="keepFirst")
        self.assertEqual(res.unique_output_rows, 1)
        self.assertEqual(res.duplicates_removed, 1)
        self.assertEqual(res.rows[0]["name"], "Alice")
        self.assertEqual(res.rows[0]["phone"], "")

    def test_keep_last(self):
        res = merge_and_dedupe(self.rows, dedupe_fields=["email"], conflict_strategy="keepLast")
        self.assertEqual(res.unique_output_rows, 1)
        self.assertEqual(res.duplicates_removed, 1)
        self.assertEqual(res.rows[0]["name"], "Alice Smith")
        self.assertEqual(res.rows[0]["phone"], "602-555-0100")

    def test_merge_non_empty_recursive(self):
        res = merge_and_dedupe(self.rows, dedupe_fields=["email"], conflict_strategy="mergeNonEmpty")
        self.assertEqual(res.unique_output_rows, 1)
        self.assertEqual(res.duplicates_removed, 1)
        row = res.rows[0]
        self.assertEqual(row["name"], "Alice")
        self.assertEqual(row["phone"], "602-555-0100")
        self.assertEqual(row["city"], "Phoenix")
        self.assertEqual(row["meta"]["tier"], "free")
        self.assertEqual(row["meta"]["notes"], "VIP lead")

    def test_invalid_strategy_raises(self):
        with self.assertRaises(ValueError):
            merge_and_dedupe(self.rows, conflict_strategy="invalid")


class TestNestedPathsAndEdgeCases(unittest.TestCase):
    def test_nested_dot_paths(self):
        rows = [
            ("s1", {"contact": {"email": "Bob@Co.io"}, "company": "Co"}),
            ("s2", {"contact": {"email": "bob@co.io "}, "company": "Co LLC"}),
            ("s3", {"contact": {"email": "carol@co.io"}, "company": "Other"}),
        ]
        res = merge_and_dedupe(rows, dedupe_fields=["contact.email"])
        self.assertEqual(res.unique_output_rows, 2)
        self.assertEqual(res.duplicates_removed, 1)
        self.assertEqual(get_by_path(rows[0][1], "contact.email"), "Bob@Co.io")

    def test_full_record_hash_ignores_source_tag(self):
        rows = [
            ("dataset:a", {"company": "Acme", "email": "hi@acme.com"}),
            ("dataset:b", {"company": "acme ", "email": "HI@ACME.COM"}),
        ]
        res = merge_and_dedupe(rows, dedupe_fields=[], add_source_tag=True)
        self.assertEqual(res.unique_output_rows, 1)
        self.assertEqual(res.duplicates_removed, 1)
        self.assertEqual(res.rows[0]["_source"], "dataset:a")

    def test_missing_dedupe_field_does_not_collapse_distinct_rows(self):
        rows = [
            ("s1", {"company": "Alpha LLC", "email": ""}),
            ("s2", {"company": "Beta LLC", "email": None}),
            ("s3", {"company": "Alpha LLC", "email": ""}),
        ]
        res = merge_and_dedupe(rows, dedupe_fields=["email"])
        self.assertEqual(res.unique_output_rows, 2)
        self.assertEqual(res.duplicates_removed, 1)

    def test_rename_before_dedupe_and_keep_drop_fields(self):
        rows = [
            ("s1", {"Email Address": "team@panda.dev", "Company Name": "Panda", "internalId": 1}),
            ("s2", {"email": "TEAM@PANDA.DEV", "company": "Panda Inc", "internalId": 2}),
        ]
        res = merge_and_dedupe(
            rows,
            dedupe_fields=["email"],
            rename_fields={"Email Address": "email", "Company Name": "company"},
            keep_fields=["email", "company"],
            add_source_tag=True,
        )
        self.assertEqual(res.unique_output_rows, 1)
        self.assertEqual(res.duplicates_removed, 1)
        self.assertEqual(set(res.rows[0].keys()), {"email", "company", "_source"})

    def test_drop_fields_and_empty_rows_and_zero_false_preservation(self):
        rows = [
            ("s1", {"a": "", "b": None, "c": []}),
            ("s2", {"a": 0, "b": False, "secret": "x"}),
        ]
        self.assertTrue(is_empty_row(rows[0][1]))
        self.assertFalse(is_empty_row(rows[1][1]))
        res = merge_and_dedupe(rows, drop_fields=["secret"], drop_empty_rows=True)
        self.assertEqual(res.empty_rows_dropped, 1)
        self.assertEqual(res.unique_output_rows, 1)
        self.assertEqual(res.rows[0], {"a": 0, "b": False})

    def test_max_output_rows(self):
        rows = [("s1", {"id": i}) for i in range(10)]
        res = merge_and_dedupe(rows, dedupe_fields=["id"], max_output_rows=3)
        self.assertEqual(res.unique_output_rows, 3)


class TestLoadersAndCli(unittest.TestCase):
    def test_parse_json_array_and_wrapper(self):
        arr = parse_text_dataset('[{"a": 1}, {"a": 2}]')
        self.assertEqual(len(arr), 2)
        wrapped = parse_text_dataset('{"items": [{"x": "y"}]}')
        self.assertEqual(wrapped, [{"x": "y"}])

    def test_parse_jsonl(self):
        txt = '{"email": "a@b.com"}\n{"email": "c@d.com"}\n'
        rows = parse_text_dataset(txt, url="data.jsonl")
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[1]["email"], "c@d.com")

    def test_parse_csv_and_export_csv(self):
        csv_txt = "\ufeffcompany,email,website\nAcme,a@acme.com,https://acme.com\nBeta,b@beta.com,beta.com\n"
        rows = parse_text_dataset(csv_txt, content_type="text/csv")
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["company"], "Acme")
        out_bytes = rows_to_csv_bytes(rows, ["company", "email", "website"])
        self.assertIn(b"Acme,a@acme.com,https://acme.com", out_bytes)

    def test_cli_end_to_end(self):
        with tempfile.TemporaryDirectory() as td:
            f1 = Path(td) / "a.json"
            f2 = Path(td) / "b.csv"
            out = Path(td) / "clean.json"
            f1.write_text(json.dumps([{"email": "a@x.com", "name": "A", "city": ""}]), encoding="utf-8")
            f2.write_text("email,name,city\nA@X.COM,,Phoenix\nb@x.com,B,Tucson\n", encoding="utf-8")
            rc = cli_main([str(f1), str(f2), "-f", "email", "-s", "mergeNonEmpty", "--source-tag", "-o", str(out)])
            self.assertEqual(rc, 0)
            cleaned = json.loads(out.read_text(encoding="utf-8"))
            self.assertEqual(len(cleaned), 2)
            self.assertEqual(cleaned[0]["city"], "Phoenix")
            self.assertEqual(cleaned[0]["_source"], "a.json")


if __name__ == "__main__":
    unittest.main()

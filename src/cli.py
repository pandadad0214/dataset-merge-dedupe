"""Standalone CLI for local JSON, JSONL, and CSV merge/dedupe/clean."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .engine import DEFAULT_NORMALIZE, merge_and_dedupe
from .loaders import parse_text_dataset, rows_to_csv_bytes


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="dataset-dedupe",
        description="Merge, deduplicate, and clean JSON, JSONL, and CSV files.",
    )
    p.add_argument("files", nargs="+", help="Input JSON, JSONL, or CSV files")
    p.add_argument("-o", "--output", default="-", help="Output file (.json or .csv), or '-' for stdout JSON")
    p.add_argument("-f", "--fields", default="", help="Comma-separated dedupe fields/dot-paths (empty = full record)")
    p.add_argument(
        "-s",
        "--strategy",
        default="keepFirst",
        choices=["keepFirst", "keepLast", "mergeNonEmpty"],
        help="Duplicate conflict strategy (default: keepFirst)",
    )
    p.add_argument("--keep", default="", help="Comma-separated fields to keep")
    p.add_argument("--drop", default="", help="Comma-separated fields to drop")
    p.add_argument("--source-tag", action="store_true", help="Attach _source filename tag")
    p.add_argument("--keep-empty", action="store_true", help="Do not drop empty rows")
    p.add_argument("--summary", action="store_true", help="Print summary stats to stderr")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    sourced_rows = []
    for fpath in args.files:
        p = Path(fpath)
        text = p.read_text(encoding="utf-8")
        rows = parse_text_dataset(text, url=p.name)
        for r in rows:
            sourced_rows.append((p.name, r))

    res = merge_and_dedupe(
        sourced_rows,
        dedupe_fields=[x.strip() for x in args.fields.split(",") if x.strip()],
        normalize=DEFAULT_NORMALIZE,
        conflict_strategy=args.strategy,
        keep_fields=[x.strip() for x in args.keep.split(",") if x.strip()],
        drop_fields=[x.strip() for x in args.drop.split(",") if x.strip()],
        drop_empty_rows=not args.keep_empty,
        add_source_tag=args.source_tag,
    )

    if args.output == "-":
        sys.stdout.write(json.dumps(res.rows, ensure_ascii=False, indent=2) + "\n")
    elif args.output.lower().endswith(".csv"):
        Path(args.output).write_bytes(rows_to_csv_bytes(res.rows, res.fields_detected))
    else:
        Path(args.output).write_text(json.dumps(res.rows, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    if args.summary:
        sys.stderr.write(
            json.dumps(
                {
                    "totalInputRows": res.total_input_rows,
                    "uniqueOutputRows": res.unique_output_rows,
                    "duplicatesRemoved": res.duplicates_removed,
                    "emptyRowsDropped": res.empty_rows_dropped,
                    "fieldsDetected": res.fields_detected,
                },
                indent=2,
            )
            + "\n"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

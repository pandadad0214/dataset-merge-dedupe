"""Core dataset merge, normalization, deduplication, and schema-cleaning engine."""
from __future__ import annotations

import copy
import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import Any, Iterable
from urllib.parse import urlparse, urlunparse

DEFAULT_NORMALIZE: dict[str, bool] = {
    "lowercase": True,
    "trim": True,
    "stripUrlParams": True,
    "normalizeDomain": True,
    "normalizeEmail": True,
    "normalizePhone": True,
}

VALID_STRATEGIES = ("keepFirst", "keepLast", "mergeNonEmpty")

_DOMAIN_LIKE_RE = re.compile(
    r"^(?:https?://|//|www\.)\S+$|^[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)*\.[a-zA-Z]{2,}(?:/\S*)?$",
    re.IGNORECASE,
)
_EMAIL_LIKE_RE = re.compile(r"^(?:mailto:)?[^\s@]+@[^\s@]+\.[^\s@]+$", re.IGNORECASE)
_ISO_DATE_RE = re.compile(r"^\d{4}[-/]\d{1,2}[-/]\d{1,2}(?:[T\s].*)?$")
_FLOAT_RE = re.compile(r"^-?\d+\.\d+$")
_PHONE_CHARS_RE = re.compile(r"^[\s+\-().\d]{7,28}$")


def is_empty_value(val: Any) -> bool:
    """Return True if val should be treated as missing/empty. 0 and False are non-empty."""
    if val is None:
        return True
    if isinstance(val, str):
        return val.strip() == ""
    if isinstance(val, (list, tuple, dict, set)):
        return len(val) == 0
    return False


def is_empty_row(row: dict[str, Any], ignore_keys: tuple[str, ...] = ("_source",)) -> bool:
    """Return True if every non-ignored value in row is empty."""
    for k, v in row.items():
        if k in ignore_keys:
            continue
        if not is_empty_value(v):
            return False
    return True


def get_by_path(row: dict[str, Any], path: str) -> Any:
    """Retrieve a value by top-level key or dot-separated nested path."""
    if not path:
        return None
    if path in row:
        return row[path]
    cur: Any = row
    for part in path.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        elif isinstance(cur, list) and part.isdigit():
            idx = int(part)
            if 0 <= idx < len(cur):
                cur = cur[idx]
            else:
                return None
        else:
            return None
    return cur


def _looks_like_phone(s: str) -> bool:
    if not _PHONE_CHARS_RE.match(s):
        return False
    if _ISO_DATE_RE.match(s) or _FLOAT_RE.match(s):
        return False
    digits = re.sub(r"\D", "", s)
    return 7 <= len(digits) <= 15


def normalize_string(raw: str, opts: dict[str, bool]) -> str:
    s = raw
    if opts.get("trim", True):
        s = s.strip()
    if not s:
        return s

    # 1. Email normalization
    if opts.get("normalizeEmail", True) and _EMAIL_LIKE_RE.match(s):
        e = s
        if e.lower().startswith("mailto:"):
            e = e[7:]
        if "?" in e:
            e = e.split("?", 1)[0]
        e = e.strip()
        if opts.get("lowercase", True) or opts.get("normalizeEmail", True):
            e = e.lower()
        return e

    # 2. URL / domain normalization
    if (opts.get("normalizeDomain", True) or opts.get("stripUrlParams", True)) and "@" not in s and " " not in s:
        if _DOMAIN_LIKE_RE.match(s):
            candidate = s
            if candidate.startswith("//"):
                candidate = "https:" + candidate
            elif not re.match(r"^https?://", candidate, re.IGNORECASE):
                candidate = "https://" + candidate
            parsed = urlparse(candidate)
            host = (parsed.hostname or "").lower().rstrip(".")
            if host:
                if opts.get("normalizeDomain", True):
                    if host.startswith("www."):
                        host = host[4:]
                    return host
                if opts.get("stripUrlParams", True):
                    scheme = (parsed.scheme or "https").lower()
                    netloc = host
                    if parsed.port:
                        netloc = f"{host}:{parsed.port}"
                    path = parsed.path or ""
                    if path != "/" and path.endswith("/"):
                        path = path.rstrip("/")
                    elif path == "/":
                        path = ""
                    rebuilt = urlunparse((scheme, netloc, path, "", "", ""))
                    return rebuilt.lower() if opts.get("lowercase", True) else rebuilt

    # 3. Phone normalization
    if opts.get("normalizePhone", True) and _looks_like_phone(s):
        digits = re.sub(r"\D", "", s)
        if len(digits) == 11 and digits.startswith("1"):
            digits = digits[1:]
        return digits

    # 4. General lowercase
    if opts.get("lowercase", True):
        s = s.lower()

    return s


def normalize_value(val: Any, opts: dict[str, bool]) -> Any:
    if isinstance(val, str):
        return normalize_string(val, opts)
    if isinstance(val, dict):
        return {k: normalize_value(v, opts) for k, v in sorted(val.items())}
    if isinstance(val, list):
        return [normalize_value(v, opts) for v in val]
    return val


def canonical_row_hash(row: dict[str, Any], opts: dict[str, bool]) -> str:
    clean = {k: normalize_value(v, opts) for k, v in row.items() if k != "_source"}
    payload = json.dumps(clean, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def compute_dedupe_key(
    row: dict[str, Any],
    dedupe_fields: list[str],
    opts: dict[str, bool],
) -> tuple[Any, ...]:
    if not dedupe_fields:
        return ("__full__", canonical_row_hash(row, opts))

    parts: list[Any] = []
    all_empty = True
    for path in dedupe_fields:
        raw_val = get_by_path(row, path)
        norm_val = normalize_value(raw_val, opts)
        if not is_empty_value(norm_val):
            all_empty = False
        if isinstance(norm_val, (dict, list)):
            norm_val = json.dumps(norm_val, sort_keys=True, ensure_ascii=False, default=str)
        parts.append(norm_val)

    # If every dedupe field is empty/missing on this row, fall back to full-record hash
    # so distinct records that happen to lack e.g. email are NOT collapsed into one row.
    if all_empty:
        return ("__full__", canonical_row_hash(row, opts))

    return ("__fields__", *parts)


def merge_non_empty(base: dict[str, Any], incoming: dict[str, Any]) -> dict[str, Any]:
    """Fill missing or empty fields in base from incoming (recursively for nested dicts)."""
    merged = copy.deepcopy(base)
    for k, v in incoming.items():
        if k == "_source":
            if is_empty_value(merged.get(k)) and not is_empty_value(v):
                merged[k] = v
            continue
        if k not in merged or is_empty_value(merged[k]):
            if not is_empty_value(v):
                merged[k] = copy.deepcopy(v)
        elif isinstance(merged[k], dict) and isinstance(v, dict):
            merged[k] = merge_non_empty(merged[k], v)
    return merged


def apply_rename(row: dict[str, Any], rename_fields: dict[str, str]) -> dict[str, Any]:
    if not rename_fields:
        return dict(row)
    out: dict[str, Any] = {}
    for k, v in row.items():
        if k not in rename_fields:
            out[k] = v
    for old_k, new_k in rename_fields.items():
        if old_k in row and new_k:
            if new_k not in out or is_empty_value(out[new_k]):
                out[new_k] = row[old_k]
    return out


def apply_field_filter(
    row: dict[str, Any],
    keep_fields: list[str],
    drop_fields: list[str],
    add_source_tag: bool,
) -> dict[str, Any]:
    out = dict(row)
    if keep_fields:
        allowed = set(keep_fields)
        if add_source_tag and "_source" not in drop_fields:
            allowed.add("_source")
        out = {k: v for k, v in out.items() if k in allowed}
    if drop_fields:
        drop_set = set(drop_fields)
        out = {k: v for k, v in out.items() if k not in drop_set}
    return out


@dataclass
class DedupeResult:
    rows: list[dict[str, Any]] = field(default_factory=list)
    total_input_rows: int = 0
    unique_output_rows: int = 0
    duplicates_removed: int = 0
    empty_rows_dropped: int = 0
    fields_detected: list[str] = field(default_factory=list)


def merge_and_dedupe(
    sourced_rows: Iterable[tuple[str, dict[str, Any]]],
    *,
    dedupe_fields: list[str] | None = None,
    normalize: dict[str, bool] | None = None,
    conflict_strategy: str = "keepFirst",
    rename_fields: dict[str, str] | None = None,
    keep_fields: list[str] | None = None,
    drop_fields: list[str] | None = None,
    drop_empty_rows: bool = True,
    add_source_tag: bool = False,
    max_output_rows: int = 0,
) -> DedupeResult:
    if conflict_strategy not in VALID_STRATEGIES:
        raise ValueError(
            f"Invalid conflictStrategy '{conflict_strategy}'. Must be one of {VALID_STRATEGIES}."
        )

    opts = dict(DEFAULT_NORMALIZE)
    if normalize:
        for k, v in normalize.items():
            opts[k] = bool(v)

    d_fields = [f.strip() for f in (dedupe_fields or []) if f and str(f).strip()]
    r_fields = {str(k): str(v) for k, v in (rename_fields or {}).items() if k and v}
    k_fields = [str(f).strip() for f in (keep_fields or []) if f and str(f).strip()]
    x_fields = [str(f).strip() for f in (drop_fields or []) if f and str(f).strip()]

    key_to_idx: dict[tuple[Any, ...], int] = {}
    records: list[dict[str, Any]] = []
    total_in = 0
    dupes = 0
    empties = 0

    for source_label, raw in sourced_rows:
        if not isinstance(raw, dict):
            continue
        total_in += 1

        row = apply_rename(raw, r_fields)
        if add_source_tag:
            row["_source"] = source_label

        if drop_empty_rows and is_empty_row(row):
            empties += 1
            continue

        key = compute_dedupe_key(row, d_fields, opts)
        if key not in key_to_idx:
            key_to_idx[key] = len(records)
            records.append(row)
        else:
            dupes += 1
            idx = key_to_idx[key]
            if conflict_strategy == "keepLast":
                records[idx] = row
            elif conflict_strategy == "mergeNonEmpty":
                records[idx] = merge_non_empty(records[idx], row)

    final_rows: list[dict[str, Any]] = []
    seen_fields: list[str] = []
    seen_field_set: set[str] = set()

    limit = max_output_rows if (max_output_rows and max_output_rows > 0) else None

    for rec in records:
        cleaned = apply_field_filter(rec, k_fields, x_fields, add_source_tag)
        if drop_empty_rows and is_empty_row(cleaned):
            empties += 1
            continue
        for fk in cleaned.keys():
            if fk not in seen_field_set:
                seen_field_set.add(fk)
                seen_fields.append(fk)
        final_rows.append(cleaned)
        if limit is not None and len(final_rows) >= limit:
            break

    return DedupeResult(
        rows=final_rows,
        total_input_rows=total_in,
        unique_output_rows=len(final_rows),
        duplicates_removed=dupes,
        empty_rows_dropped=empties,
        fields_detected=seen_fields,
    )

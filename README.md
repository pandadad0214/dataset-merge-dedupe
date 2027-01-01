# Dataset Merge, Dedupe & Clean

**Free demo:** blank input runs a free demo of up to 5 rows. Demo rows carry `demo: true` and have no per-result charge; the small Apify Actor-start fee can still apply. Enter your own input to run for real.

**Merge multiple Apify Datasets, public JSON/JSONL/CSV URLs, or inline JSON arrays into one clean, deduplicated dataset — with smart email/URL/domain/phone normalization and non-empty field merging.**

> **What it is not:** not a cloud upload service or relational database — it merges, normalizes, and deduplicates CSV/JSON/JSONL datasets. **Try it free in your browser (zero uploads):** [pandafederation.com/tools/dataset-merge-dedupe/](https://pandafederation.com/tools/dataset-merge-dedupe/). **Pricing:** free browser tool & MIT CLI; [Apify Actor](https://apify.com/pandadad0214/dataset-merge-dedupe) is $0.0001/cleaned row (+ $0.00005 start).

- **Run on Apify Store:** [apify.com/pandadad0214/dataset-merge-dedupe](https://apify.com/pandadad0214/dataset-merge-dedupe) — **$0.0001 per clean row** ($0.10 per 1,000 rows, plus $0.00005 Actor start; free first 5s)
- **Download ready-to-use CLI package:** [GitHub Release v1.0.0](https://github.com/pandadad0214/dataset-merge-dedupe/releases/tag/v1.0.0)
- **Try it free in your browser (no signup):** [CSV & JSON Dataset Merge, Dedupe & Clean](https://pandafederation.com/tools/dataset-merge-dedupe/)

---

## Install & Use

### 1. Run on Apify (Cloud / API / Scheduled ETL)

Open [Dataset Merge, Dedupe & Clean on Apify](https://apify.com/pandadad0214/dataset-merge-dedupe) and pass any combination of `datasetIds`, `dataUrls`, or `inlineItems`:

```json
{
  "datasetIds": ["abc123DatasetId", "xyz789DatasetId"],
  "dataUrls": ["https://example.com/leads.csv"],
  "dedupeFields": ["email"],
  "normalize": {
    "lowercase": true,
    "trim": true,
    "stripUrlParams": true,
    "normalizeDomain": true,
    "normalizeEmail": true,
    "normalizePhone": true
  },
  "conflictStrategy": "mergeNonEmpty",
  "renameFields": { "Email Address": "email", "Company Name": "company" },
  "dropEmptyRows": true,
  "addSourceTag": true
}
```

### 2. For AI agents & MCP (Claude, Cursor, Copilot)

Add the Apify MCP server (`https://mcp.apify.com`) with `Pandadad0214/dataset-merge-dedupe`, or pass `inlineItems` directly in a single tool call:

```json
{
  "inlineItems": [
    { "company": "Acme Solar", "email": "Sales@AcmeSolar.com ", "city": "Phoenix", "employees": null },
    { "company": "Acme Solar LLC", "email": "mailto:sales@acmesolar.com", "city": "", "employees": 45 }
  ],
  "dedupeFields": ["email"],
  "conflictStrategy": "mergeNonEmpty"
}
```

### 3. One-Command Local CLI Install (JSON, JSONL & CSV)

Install the standalone CLI from [Release v1.0.0](https://github.com/pandadad0214/dataset-merge-dedupe/releases/tag/v1.0.0):

```bash
pip install https://github.com/pandadad0214/dataset-merge-dedupe/releases/download/v1.0.0/dataset_merge_dedupe-1.0.0-py3-none-any.whl
```

Then merge and deduplicate local files:

```bash
dataset-dedupe leads_jan.csv leads_feb.json -f email,website -s mergeNonEmpty --source-tag --summary -o clean_leads.csv
```

---

## Features

- **Multi-source merge:** Combine Apify Datasets (`datasetIds`), public JSON / JSONL / NDJSON / CSV URLs (`dataUrls` with SSRF protection), and direct JSON arrays (`inlineItems`) in one run.
- **Flexible deduplication keys:** Deduplicate on one or more fields, nested dot-paths (e.g. `["contact.email"]`, `["website", "company"]`), or leave `dedupeFields` empty for full-record canonical SHA-256 deduplication. Rows where all specified dedupe fields are empty fall back to full-record hashing so distinct records missing an email are never collapsed together.
- **Smart key normalization (original output values preserved):**
  - `trim` & `lowercase`
  - `normalizeEmail`: strips `mailto:`, query suffixes, and whitespace, and lowercases
  - `normalizeDomain`: collapses `https://www.Example.com/about?ref=1` to `example.com`
  - `stripUrlParams`: strips `?query`, `#fragment`, and trailing slashes while preserving path when `normalizeDomain` is `false`
  - `normalizePhone`: normalizes formatted phone numbers like `(602) 555-0142` and `+1 602-555-0142` to `6025550142` without mangling dates or decimals
- **Conflict resolution strategies:**
  - `keepFirst`: keep the first seen record
  - `keepLast`: keep the latest duplicate
  - `mergeNonEmpty`: preserve the first record and fill any missing/empty fields (recursively for nested objects) from subsequent duplicates
- **Schema cleanup:**
  - `renameFields`: align mismatched column names across sources *before* deduplication
  - `keepFields` / `dropFields`: select or strip output columns
  - `dropEmptyRows`: remove rows where all fields are null, blank, `[]`, or `{}`
  - `addSourceTag`: attach `_source` showing which dataset, URL, or inline batch produced each row
- **Rich outputs:** Clean rows in the default Apify Dataset, one-click `CLEAN_CSV` and `CLEAN_JSON` exports, and a structured `SUMMARY` record in the Key-Value Store (`totalInputRows`, `uniqueOutputRows`, `duplicatesRemoved`, `emptyRowsDropped`, `sourcesProcessed`, `fieldsDetected`, `takeaway`).

---

## Task examples

Set a maximum charge for each run before starting a larger job.

### Deduplicate a prospect list by email

```json
{
  "inlineItems": [
    {
      "email": "a@example.com",
      "name": "A"
    },
    {
      "email": "A@example.com",
      "name": "A"
    },
    {
      "email": "b@example.com",
      "name": "B"
    }
  ],
  "dedupeFields": [
    "email"
  ],
  "maxOutputRows": 10
}
```

## Pricing (Apify Store)

Pay-per-event pricing — pay only for clean unique rows returned:

| Event | Price (FREE tier) | Notes |
| --- | --- | --- |
| `apify-actor-start` | $0.00005 / start | Free first 5 seconds on Apify |
| `row-cleaned` | $0.0001 / clean row | $0.10 per 1,000 unique rows (volume discounts up to 30% on paid Apify tiers) |

---

## For Developers

```bash
git clone https://github.com/pandadad0214/dataset-merge-dedupe.git
cd dataset-merge-dedupe
python3 -m unittest discover -s tests -v
```

### Project Layout

- `src/engine.py` — pure, dependency-free merge, normalization, deduplication, and schema-cleaning engine
- `src/loaders.py` — JSON, JSONL/NDJSON, CSV parser, SSRF-guarded URL loader, and CSV serializer
- `src/netguard.py` — public HTTP(S) SSRF guard with redirect validation
- `src/main.py` — Apify Actor entrypoint
- `src/cli.py` — standalone `dataset-dedupe` CLI
- `tests/test_engine.py` — automated unit test suite

## License

MIT — built by [Panda Federation](https://pandafederation.com).

## Rate limits and error handling

- HTTP dataset/URL fetches automatically retry transient `429`, `500`, `502`, `503`, and `504` responses, honoring `Retry-After` headers before applying jittered exponential backoff.

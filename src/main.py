"""Apify Actor entrypoint for Dataset Merge, Dedupe & Clean."""
from __future__ import annotations

import json
from typing import Any

import httpx

import asyncio as _retry_asyncio
import email.utils as _retry_email_utils
import random as _retry_random
from datetime import datetime as _retry_dt, timezone as _retry_tz

_RETRY_STATUSES = {429, 500, 502, 503, 504}


def _retry_delay(resp: httpx.Response | None, attempt: int) -> float:
    if resp is not None:
        ra = resp.headers.get("Retry-After")
        if ra:
            ra = ra.strip()
            if ra.isdigit():
                return min(float(ra), 30.0)
            try:
                dt = _retry_email_utils.parsedate_to_datetime(ra)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=_retry_tz.utc)
                return max(0.5, min((dt - _retry_dt.now(_retry_tz.utc)).total_seconds(), 30.0))
            except Exception:
                pass
    return min(30.0, (1.5 * (2 ** attempt)) * _retry_random.uniform(0.8, 1.3))


class _RetryingTransport(httpx.AsyncBaseTransport):
    def __init__(self, retries: int = 3):
        self._inner = httpx.AsyncHTTPTransport()
        self._retries = retries

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        last_exc = None
        for attempt in range(self._retries + 1):
            try:
                resp = await self._inner.handle_async_request(request)
                if resp.status_code not in _RETRY_STATUSES or attempt >= self._retries:
                    return resp
                delay = _retry_delay(resp, attempt)
                await resp.aclose()
                await _retry_asyncio.sleep(delay)
            except httpx.TransportError as exc:
                last_exc = exc
                if attempt >= self._retries:
                    raise
                await _retry_asyncio.sleep(_retry_delay(None, attempt))
        raise last_exc
from apify import Actor

from .engine import DEFAULT_NORMALIZE, merge_and_dedupe
from .loaders import fetch_url_rows, rows_to_csv_bytes

EVENT_NAME = "row-cleaned"

DEMO_ITEMS: list[dict[str, Any]] = [
    {
        "company": "Acme Solar LLC",
        "email": "Sales@AcmeSolar.com ",
        "website": "https://www.acmesolar.com/?utm_source=google",
        "phone": "(602) 555-0142",
        "city": "Phoenix",
        "employees": None,
    },
    {
        "company": "Acme Solar",
        "email": "mailto:sales@acmesolar.com",
        "website": "http://acmesolar.com/about#team",
        "phone": "1-602-555-0142",
        "city": "",
        "employees": 45,
    },
    {
        "company": "Desert Robotics Inc",
        "email": "hello@desertrobotics.io",
        "website": "https://desertrobotics.io",
        "phone": "+1 480 555 0199",
        "city": "Scottsdale",
        "employees": 18,
    },
    {
        "company": "Desert Robotics Inc.",
        "email": "HELLO@DESERTROBOTICS.IO",
        "website": "www.desertrobotics.io/pricing",
        "phone": "480.555.0199",
        "city": "Scottsdale",
        "employees": 18,
    },
    {
        "company": "Canyon Cloud Systems",
        "email": "info@canyoncloud.dev",
        "website": "https://canyoncloud.dev",
        "phone": "520-555-0110",
        "city": "Tucson",
        "employees": 12,
    },
    {
        "company": "",
        "email": "",
        "website": None,
        "phone": None,
        "city": "",
        "employees": None,
    },
]

NEXT_STEPS = [
    {
        "tool": "Local Business Leads",
        "url": "https://apify.com/pandadad0214/local-business-leads",
        "why": "pull fresh B2B lead datasets before merging and deduping",
    },
    {
        "tool": "Panda Federation Tools (MCP)",
        "url": "https://github.com/pandadad0214/panda-federation-tools",
        "why": "connect 40+ public-data and cleanup tools directly to Claude, Cursor, or any MCP client",
    },
]


async def _load_apify_dataset(dataset_id: str) -> list[dict[str, Any]]:
    ds = await Actor.open_dataset(id=dataset_id)
    rows: list[dict[str, Any]] = []
    async for item in ds.iterate_items():
        if isinstance(item, dict):
            rows.append(item)
    return rows


async def main() -> None:
    async with Actor:
        inp = await Actor.get_input() or {}

        dataset_ids = [str(x).strip() for x in (inp.get("datasetIds") or []) if x and str(x).strip()]
        data_urls = [str(x).strip() for x in (inp.get("dataUrls") or []) if x and str(x).strip()]
        inline_items = inp.get("inlineItems") or []
        if not isinstance(inline_items, list):
            await Actor.fail(status_message="Invalid input: inlineItems must be an array of JSON objects. Nothing was charged.")
            return

        demo_mode = False
        if not dataset_ids and not data_urls and not inline_items:
            demo_mode = True
            inline_items = DEMO_ITEMS
            Actor.log.warning(
                "No datasetIds, dataUrls, or inlineItems provided — running built-in 6-row demo "
                "with dedupeFields=['email'] and conflictStrategy='mergeNonEmpty'."
            )
            Actor.log.warning("Free demo: up to 5 sample rows, no per-result charge (the small Apify Actor-start fee can still apply). To run for real, enter your own input and start again.")

        dedupe_fields = inp.get("dedupeFields")
        if demo_mode and not dedupe_fields:
            dedupe_fields = ["email"]
        conflict_strategy = inp.get("conflictStrategy") or ("mergeNonEmpty" if demo_mode else "keepFirst")
        normalize_opts = dict(DEFAULT_NORMALIZE)
        if isinstance(inp.get("normalize"), dict):
            normalize_opts.update(inp["normalize"])

        rename_fields = inp.get("renameFields") or {}
        keep_fields = inp.get("keepFields") or []
        drop_fields = inp.get("dropFields") or []
        drop_empty_rows = inp.get("dropEmptyRows", True)
        add_source_tag = bool(inp.get("addSourceTag", False))
        try:
            max_output_rows = int(inp.get("maxOutputRows") or 0)
            if max_output_rows < 0:
                raise ValueError("maxOutputRows must be >= 0")
        except (ValueError, TypeError) as exc:
            await Actor.fail(status_message=f"Invalid input: {exc}. Nothing was charged.")
            return

        sourced_rows: list[tuple[str, dict[str, Any]]] = []
        sources_processed: list[dict[str, Any]] = []

        # 1. Apify Datasets
        for dsid in dataset_ids:
            Actor.log.info(f"Loading Apify dataset: {dsid}")
            try:
                items = await _load_apify_dataset(dsid)
                for it in items:
                    sourced_rows.append((f"dataset:{dsid}", it))
                sources_processed.append({"source": dsid, "type": "dataset", "rowsRead": len(items)})
            except Exception as exc:
                Actor.log.error(f"Failed to load dataset {dsid}: {exc}")
                sources_processed.append({"source": dsid, "type": "dataset", "rowsRead": 0, "error": str(exc)})

        # 2. Public URLs
        if data_urls:
            async with httpx.AsyncClient(transport=_RetryingTransport(), 
                timeout=30.0,
                headers={"User-Agent": "PandaFederation-DatasetDedupe/1.0 (+https://pandafederation.com)"},
            ) as http:
                for url in data_urls:
                    Actor.log.info(f"Fetching URL: {url}")
                    try:
                        items = await fetch_url_rows(http, url)
                        for it in items:
                            sourced_rows.append((f"url:{url}", it))
                        sources_processed.append({"source": url, "type": "url", "rowsRead": len(items)})
                    except Exception as exc:
                        Actor.log.error(f"Failed to fetch URL {url}: {exc}")
                        sources_processed.append({"source": url, "type": "url", "rowsRead": 0, "error": str(exc)})

        # 3. Inline items
        if inline_items:
            valid_inline = [it for it in inline_items if isinstance(it, dict)]
            label = "demo" if demo_mode else "inline"
            for it in valid_inline:
                sourced_rows.append((label, it))
            sources_processed.append({"source": label, "type": label, "rowsRead": len(valid_inline)})

        res = merge_and_dedupe(
            sourced_rows,
            dedupe_fields=dedupe_fields,
            normalize=normalize_opts,
            conflict_strategy=conflict_strategy,
            rename_fields=rename_fields,
            keep_fields=keep_fields,
            drop_fields=drop_fields,
            drop_empty_rows=drop_empty_rows,
            add_source_tag=add_source_tag,
            max_output_rows=max_output_rows,
        )

        if demo_mode:
            res.rows = res.rows[:5]  # blank-input demo is capped at 5 rows
            for row in res.rows:
                row['demo'] = True
        # Push cleaned rows to default dataset, charging per clean row
        pushed = 0
        batch_size = 500
        for i in range(0, len(res.rows), batch_size):
            raw_batch = res.rows[i : i + batch_size]
            batch = [
                {
                    **row,
                    "agentSummary": row.get("agentSummary")
                    or "; ".join(f"{k}={str(v)[:60]}" for k, v in list(row.items())[:4] if v not in (None, "")),
                }
                for row in raw_batch
            ]
            if demo_mode:
                await Actor.push_data(batch)  # free demo: no per-row charge
                charge_res = None
            else:
                charge_res = await Actor.push_data(batch, charged_event_name=EVENT_NAME)
            if charge_res is not None and getattr(charge_res, "event_charge_limit_reached", False):
                charged = getattr(charge_res, "charged_count", len(batch))
                pushed += charged
                Actor.log.warning("Maximum charge per run reached; stopping early.")
                break
            pushed += len(batch)

        # Save CSV and JSON exports (up to 50,000 rows)
        if len(res.rows) <= 50_000:
            csv_bytes = rows_to_csv_bytes(res.rows, res.fields_detected)
            await Actor.set_value("CLEAN_CSV", csv_bytes, content_type="text/csv; charset=utf-8")
            await Actor.set_value(
                "CLEAN_JSON",
                json.dumps(res.rows, ensure_ascii=False, indent=2),
                content_type="application/json; charset=utf-8",
            )

        takeaway = (
            f"Merged {len(sources_processed)} source(s): {res.total_input_rows} input rows -> "
            f"{pushed} unique clean rows ({res.duplicates_removed} duplicates removed, "
            f"{res.empty_rows_dropped} empty rows dropped)."
        )

        summary = {
            "totalInputRows": res.total_input_rows,
            "uniqueOutputRows": pushed,
            "duplicatesRemoved": res.duplicates_removed,
            "emptyRowsDropped": res.empty_rows_dropped,
            "sourcesProcessed": sources_processed,
            "fieldsDetected": res.fields_detected,
            "conflictStrategy": conflict_strategy,
            "dedupeFields": dedupe_fields or [],
            "demoMode": demo_mode,
            "takeaway": takeaway,
            "nextStep": f"{NEXT_STEPS[0]['why'].capitalize()} with {NEXT_STEPS[0]['tool']}: {NEXT_STEPS[0]['url']}",
            "nextSteps": NEXT_STEPS,
        }
        await Actor.set_value("SUMMARY", summary)
        Actor.log.info(takeaway)

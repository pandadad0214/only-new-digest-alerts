"""Apify Actor entrypoint for Only-New Digest & Webhook Alerts."""
from __future__ import annotations

from datetime import datetime, timezone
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

from .engine import (
    build_stored_state,
    compute_delta,
    compute_item_key,
    format_markdown_digest,
    parse_stored_state,
    sanitize_state_key,
    sanitize_store_name,
)
from .loaders import fetch_url_rows
from .webhooks import build_webhook_payload, detect_webhook_type, send_webhook

EVENT_NAME = "new-item-emitted"

DEMO_ITEMS: list[dict[str, Any]] = [
    {
        "id": "lead-101",
        "company": "Acme Solar LLC",
        "email": "sales@acmesolar.com",
        "url": "https://acmesolar.com",
        "city": "Phoenix",
    },
    {
        "id": "lead-102",
        "company": "Desert Robotics Inc",
        "email": "hello@desertrobotics.io",
        "url": "https://desertrobotics.io",
        "city": "Scottsdale",
    },
    {
        "id": "lead-103",
        "company": "Canyon Cloud Systems",
        "email": "info@canyoncloud.dev",
        "url": "https://canyoncloud.dev",
        "city": "Tucson",
    },
]

NEXT_STEPS = [
    {
        "tool": "Dataset Merge, Dedupe & Clean",
        "url": "https://apify.com/pandadad0214/dataset-merge-dedupe",
        "why": "merge and normalize multiple datasets before running delta alerts",
    },
    {
        "tool": "Local Business Leads",
        "url": "https://apify.com/pandadad0214/local-business-leads",
        "why": "schedule fresh B2B lead runs and feed their datasets into this digest Actor",
    },
    {
        "tool": "Panda Federation Tools (MCP)",
        "url": "https://github.com/pandadad0214/panda-federation-tools",
        "why": "connect 45+ public-data and automation tools directly to Claude, Cursor, or any MCP client",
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
                "No datasetIds, dataUrls, or inlineItems provided — running built-in 3-item demo "
                "(dryRun enabled so default state is not modified)."
            )
            Actor.log.warning("Free demo: up to 5 sample rows, no per-result charge (the small Apify Actor-start fee can still apply). To run for real, enter your own input and start again.")

        raw_store_name = str(inp.get("stateStoreName") or "only-new-digest-state")
        raw_state_key = str(inp.get("stateKey") or "default")
        state_store_name = sanitize_store_name(raw_store_name)
        state_key = sanitize_state_key(raw_state_key)

        id_fields = [str(x).strip() for x in (inp.get("idFields") or []) if x and str(x).strip()]
        if demo_mode and not id_fields:
            id_fields = ["id"]

        digest_title = str(inp.get("digestTitle") or "New Items Digest")
        summary_fields = [str(x).strip() for x in (inp.get("summaryFields") or []) if x and str(x).strip()]
        try:
            max_digest_items = max(1, min(1000, int(inp.get("maxDigestItems") or 50)))
        except (ValueError, TypeError) as exc:
            await Actor.fail(status_message=f"Invalid maxDigestItems: {exc}. Nothing was charged.")
            return
        webhook_url = str(inp.get("webhookUrl") or "").strip()
        notify_when_empty = bool(inp.get("notifyWhenEmpty", False))
        dry_run = bool(inp.get("dryRun", demo_mode)) or demo_mode  # a free demo never changes saved state
        reset_state = bool(inp.get("resetState", False))

        all_rows: list[dict[str, Any]] = []
        sources_processed: list[dict[str, Any]] = []

        # 1. Apify Datasets
        for dsid in dataset_ids:
            Actor.log.info(f"Loading Apify dataset: {dsid}")
            try:
                items = await _load_apify_dataset(dsid)
                all_rows.extend(items)
                sources_processed.append({"source": dsid, "type": "dataset", "rowsRead": len(items)})
            except Exception as exc:
                Actor.log.error(f"Failed to load dataset {dsid}: {exc}")
                sources_processed.append({"source": dsid, "type": "dataset", "rowsRead": 0, "error": str(exc)})

        # 2. Public URLs
        if data_urls:
            async with httpx.AsyncClient(transport=_RetryingTransport(), 
                timeout=30.0,
                headers={"User-Agent": "PandaFederation-OnlyNewDigest/1.0 (+https://pandafederation.com)"},
            ) as http:
                for url in data_urls:
                    Actor.log.info(f"Fetching URL: {url}")
                    try:
                        items = await fetch_url_rows(http, url)
                        all_rows.extend(items)
                        sources_processed.append({"source": url, "type": "url", "rowsRead": len(items)})
                    except Exception as exc:
                        Actor.log.error(f"Failed to fetch URL {url}: {exc}")
                        sources_processed.append({"source": url, "type": "url", "rowsRead": 0, "error": str(exc)})

        # 3. Inline items
        if inline_items:
            valid_inline = [it for it in inline_items if isinstance(it, dict)]
            label = "demo" if demo_mode else "inline"
            all_rows.extend(valid_inline)
            sources_processed.append({"source": label, "type": label, "rowsRead": len(valid_inline)})

        # 4. Load persistent seen-key state
        state_store = await Actor.open_key_value_store(name=state_store_name)
        raw_state = await state_store.get_value(state_key)
        persisted_keys = parse_stored_state(raw_state)

        delta = compute_delta(
            all_rows,
            persisted_keys,
            id_fields=id_fields,
            reset_state=reset_state or demo_mode,  # the free demo always shows its sample items
        )

        # 5. Push ONLY genuinely new items to default dataset, charging per new item
        pushed = 0
        if demo_mode:
            delta.new_items = delta.new_items[:5]  # blank-input demo is capped at 5 rows
            for row in delta.new_items:
                row['demo'] = True
        batch_size = 500
        for i in range(0, len(delta.new_items), batch_size):
            raw_batch = delta.new_items[i : i + batch_size]
            batch = [
                {
                    **row,
                    "agentSummary": row.get("agentSummary")
                    or ("NEW: " + "; ".join(f"{k}={str(v)[:60]}" for k, v in list(row.items())[:4] if v not in (None, ""))),
                }
                for row in raw_batch
            ]
            if demo_mode:
                await Actor.push_data(batch)  # free demo: no per-item charge
                charge_res = None
            else:
                charge_res = await Actor.push_data(batch, charged_event_name=EVENT_NAME)
            if charge_res is not None and getattr(charge_res, "event_charge_limit_reached", False):
                charged = getattr(charge_res, "charged_count", len(batch))
                pushed += charged
                Actor.log.warning("Maximum charge per run reached; stopping early.")
                break
            pushed += len(batch)

        emitted_items = delta.new_items[:pushed]

        # 6. Persist updated seen keys (unless dryRun)
        now_iso = datetime.now(timezone.utc).isoformat()
        if dry_run:
            total_seen_keys_stored = len(persisted_keys)
        else:
            if pushed < len(delta.new_items):
                # Only mark actually emitted items as seen so remaining items appear next run
                base_keys = [] if reset_state else list(persisted_keys)
                emitted_keys = [compute_item_key(it, id_fields) for it in emitted_items]
                seen_set = set(base_keys)
                keys_to_store = list(base_keys)
                for k in emitted_keys:
                    if k not in seen_set:
                        seen_set.add(k)
                        keys_to_store.append(k)
            else:
                keys_to_store = delta.updated_seen_keys

            await state_store.set_value(
                state_key,
                build_stored_state(keys_to_store, state_key, now_iso=now_iso),
            )
            total_seen_keys_stored = len(keys_to_store)

        # 7. Generate and save DIGEST.md
        digest_md = format_markdown_digest(
            title=digest_title,
            new_items=emitted_items,
            total_checked=delta.total_checked,
            previously_seen_count=delta.previously_seen_count,
            summary_fields=summary_fields,
            max_digest_items=max_digest_items,
            state_key=state_key,
            dry_run=dry_run,
            generated_at=now_iso,
        )
        await Actor.set_value("DIGEST.md", digest_md, content_type="text/markdown; charset=utf-8")

        # 8. Optional webhook notification
        webhook_sent = False
        webhook_status: int | None = None
        webhook_error: str | None = None
        webhook_type = detect_webhook_type(webhook_url) if webhook_url else None

        if webhook_url and (pushed > 0 or notify_when_empty):
            payload = build_webhook_payload(
                webhook_url,
                title=digest_title,
                state_key=state_key,
                new_items=emitted_items,
                total_checked=delta.total_checked,
                previously_seen_count=delta.previously_seen_count,
                digest_markdown=digest_md,
                summary_fields=summary_fields,
                max_digest_items=max_digest_items,
                dry_run=dry_run,
                generated_at=now_iso,
            )
            async with httpx.AsyncClient(transport=_RetryingTransport(), 
                timeout=20.0,
                headers={"User-Agent": "PandaFederation-OnlyNewDigest/1.0 (+https://pandafederation.com)"},
            ) as http:
                webhook_sent, webhook_status, webhook_error = await send_webhook(http, webhook_url, payload)
            if webhook_sent:
                Actor.log.info(f"Webhook ({webhook_type}) delivered with HTTP {webhook_status}.")
            else:
                Actor.log.warning(f"Webhook ({webhook_type}) delivery failed: {webhook_error}")
        elif webhook_url:
            Actor.log.info("Skipping webhook because 0 new items were found and notifyWhenEmpty is false.")

        takeaway = (
            f"Checked {delta.total_checked} row(s) for feed '{state_key}': "
            f"{pushed} genuinely new item(s) emitted, {delta.previously_seen_count} previously seen"
            + (f", {delta.duplicates_in_batch} duplicate(s) in batch" if delta.duplicates_in_batch else "")
            + f". State store '{state_store_name}' holds {total_seen_keys_stored} seen key(s)"
            + (" (dry run — state unchanged)." if dry_run else ".")
        )

        summary: dict[str, Any] = {
            "totalChecked": delta.total_checked,
            "newItemsCount": pushed,
            "previouslySeenCount": delta.previously_seen_count,
            "duplicatesInBatch": delta.duplicates_in_batch,
            "totalSeenKeysStored": total_seen_keys_stored,
            "webhookSent": webhook_sent,
            "webhookStatus": webhook_status,
            "webhookType": webhook_type,
            "webhookError": webhook_error,
            "dryRun": dry_run,
            "resetState": reset_state,
            "stateStoreName": state_store_name,
            "stateKey": state_key,
            "idFields": id_fields,
            "sourcesProcessed": sources_processed,
            "demoMode": demo_mode,
            "takeaway": takeaway,
            "nextStep": f"{NEXT_STEPS[0]['why'].capitalize()} with {NEXT_STEPS[0]['tool']}: {NEXT_STEPS[0]['url']}",
            "nextSteps": NEXT_STEPS,
        }
        await Actor.set_value("SUMMARY", summary)
        Actor.log.info(takeaway)

"""Standalone CLI for Only-New Digest & Webhook Alerts (no Apify account required)."""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from .engine import (
    build_stored_state,
    compute_delta,
    format_markdown_digest,
    parse_stored_state,
)
from .loaders import fetch_url_rows, parse_text_dataset
from .webhooks import build_webhook_payload, send_webhook


async def _load_inputs(paths: list[str], urls: list[str]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for p in paths:
        fp = Path(p)
        text = fp.read_text(encoding="utf-8", errors="replace")
        rows.extend(parse_text_dataset(text, url=str(fp)))

    if urls:
        async with httpx.AsyncClient(
            timeout=30.0,
            headers={"User-Agent": "PandaFederation-OnlyNewDigest/1.0 (+https://pandafederation.com)"},
        ) as http:
            for u in urls:
                rows.extend(await fetch_url_rows(http, u))
    return rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="only-new-digest",
        description="Track seen items locally, emit only new rows, generate DIGEST.md, and fire webhooks.",
    )
    parser.add_argument("inputs", nargs="*", help="Local JSON, JSONL, or CSV files to check.")
    parser.add_argument("--url", dest="urls", action="append", default=[], help="Public JSON/JSONL/CSV URL.")
    parser.add_argument(
        "--state",
        default=".only-new-state.json",
        help="Path to local JSON state file (default: .only-new-state.json).",
    )
    parser.add_argument("--state-key", default="default", help="Feed label shown in digest & webhook.")
    parser.add_argument("--id-fields", default="", help="Comma-separated dot-path ID fields (empty = full-row SHA-256).")
    parser.add_argument("--title", default="New Items Digest", help="Digest title.")
    parser.add_argument("--summary-fields", default="", help="Comma-separated fields to show in DIGEST.md.")
    parser.add_argument("--max-digest-items", type=int, default=50, help="Max items shown in DIGEST.md.")
    parser.add_argument("--out", "-o", default="", help="Output JSON file for only-new items (default: stdout).")
    parser.add_argument("--digest-out", default="", help="Write Markdown digest to this path (e.g. DIGEST.md).")
    parser.add_argument("--webhook", default="", help="Optional Slack, Discord, or generic JSON webhook URL.")
    parser.add_argument("--notify-when-empty", action="store_true", help="Send webhook even when 0 new items.")
    parser.add_argument("--dry-run", action="store_true", help="Do not update the local state file.")
    parser.add_argument("--reset-state", action="store_true", help="Clear seen keys before checking.")
    args = parser.parse_args(argv)

    if not args.inputs and not args.urls:
        parser.error("Provide at least one local file or --url.")

    id_fields = [x.strip() for x in args.id_fields.split(",") if x.strip()]
    summary_fields = [x.strip() for x in args.summary_fields.split(",") if x.strip()]

    rows = asyncio.run(_load_inputs(args.inputs, args.urls))

    state_path = Path(args.state)
    persisted_keys: list[str] = []
    if state_path.exists():
        try:
            persisted_keys = parse_stored_state(json.loads(state_path.read_text(encoding="utf-8")))
        except (OSError, json.JSONDecodeError):
            persisted_keys = []

    delta = compute_delta(rows, persisted_keys, id_fields=id_fields, reset_state=args.reset_state)

    now_iso = datetime.now(timezone.utc).isoformat()
    if args.dry_run:
        total_stored = len(persisted_keys)
    else:
        state_path.parent.mkdir(parents=True, exist_ok=True)
        state_path.write_text(
            json.dumps(build_stored_state(delta.updated_seen_keys, args.state_key, now_iso=now_iso), indent=2),
            encoding="utf-8",
        )
        total_stored = len(delta.updated_seen_keys)

    digest_md = format_markdown_digest(
        title=args.title,
        new_items=delta.new_items,
        total_checked=delta.total_checked,
        previously_seen_count=delta.previously_seen_count,
        summary_fields=summary_fields,
        max_digest_items=args.max_digest_items,
        state_key=args.state_key,
        dry_run=args.dry_run,
        generated_at=now_iso,
    )

    if args.digest_out:
        Path(args.digest_out).write_text(digest_md, encoding="utf-8")

    webhook_sent = False
    webhook_status: int | None = None
    if args.webhook and (delta.new_items_count > 0 or args.notify_when_empty):
        payload = build_webhook_payload(
            args.webhook,
            title=args.title,
            state_key=args.state_key,
            new_items=delta.new_items,
            total_checked=delta.total_checked,
            previously_seen_count=delta.previously_seen_count,
            digest_markdown=digest_md,
            summary_fields=summary_fields,
            max_digest_items=args.max_digest_items,
            dry_run=args.dry_run,
            generated_at=now_iso,
        )

        async def _send() -> tuple[bool, int | None, str | None]:
            async with httpx.AsyncClient(timeout=20.0) as http:
                return await send_webhook(http, args.webhook, payload)

        webhook_sent, webhook_status, err = asyncio.run(_send())
        if not webhook_sent:
            print(f"Webhook delivery failed: {err}", file=sys.stderr)

    rendered = json.dumps(delta.new_items, ensure_ascii=False, indent=2)
    if args.out:
        Path(args.out).write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)

    print(
        f"Checked {delta.total_checked} -> {delta.new_items_count} new, "
        f"{delta.previously_seen_count} previously seen, {total_stored} stored"
        + (f", webhook={'sent' if webhook_sent else 'failed'} ({webhook_status})" if args.webhook else ""),
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

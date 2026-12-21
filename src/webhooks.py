"""Webhook auto-detection (Slack, Discord, generic JSON) and SSRF-safe delivery."""
from __future__ import annotations

from typing import Any
from urllib.parse import urlparse

import httpx

from . import netguard
from .engine import format_item_line, pick_summary_fields


def detect_webhook_type(webhook_url: str) -> str:
    """Detect webhook provider from URL: 'slack', 'discord', or 'generic'."""
    if not webhook_url:
        return "generic"
    p = urlparse(webhook_url.strip())
    host = (p.hostname or "").lower()
    path = (p.path or "").lower()
    if host in ("hooks.slack.com", "hooks.slack-gov.com") or host.endswith(".slack.com") and "/services/" in path:
        return "slack"
    if host in (
        "discord.com",
        "discordapp.com",
        "canary.discord.com",
        "ptb.discord.com",
    ) and "/api/webhooks/" in path:
        return "discord"
    return "generic"


def _truncate(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 1)].rstrip() + "…"


def build_webhook_payload(
    webhook_url: str,
    *,
    title: str,
    state_key: str,
    new_items: list[dict[str, Any]],
    total_checked: int,
    previously_seen_count: int,
    digest_markdown: str,
    summary_fields: list[str] | None = None,
    max_digest_items: int = 50,
    dry_run: bool = False,
    generated_at: str = "",
) -> dict[str, Any]:
    """Build a provider-appropriate payload for Slack, Discord, or generic JSON webhooks."""
    kind = detect_webhook_type(webhook_url)
    clean_title = (title or "New Items Digest").strip() or "New Items Digest"
    limit = max(1, int(max_digest_items or 50))
    shown = new_items[:limit]
    fields = pick_summary_fields(new_items, summary_fields)
    dry_tag = " [DRY RUN]" if dry_run else ""

    summary_line = (
        f"{len(new_items)} new item(s) found "
        f"(checked {total_checked}, previously seen {previously_seen_count}) — feed: {state_key}"
    )

    if kind == "slack":
        item_lines = [f"• {format_item_line(it, fields)}" for it in shown]
        if len(new_items) > len(shown):
            item_lines.append(f"_…and {len(new_items) - len(shown)} more new item(s)._")
        body_text = "\n".join(item_lines) if item_lines else "_No new items found since the last check._"
        return {
            "text": _truncate(f"{clean_title}{dry_tag}: {summary_line}", 1000),
            "blocks": [
                {
                    "type": "header",
                    "text": {"type": "plain_text", "text": _truncate(f"{clean_title}{dry_tag}", 150)},
                },
                {
                    "type": "context",
                    "elements": [{"type": "mrkdwn", "text": summary_line}],
                },
                {
                    "type": "section",
                    "text": {"type": "mrkdwn", "text": _truncate(body_text, 2950)},
                },
            ],
        }

    if kind == "discord":
        item_lines = [f"{i}. {format_item_line(it, fields)}" for i, it in enumerate(shown, start=1)]
        if len(new_items) > len(shown):
            item_lines.append(f"_…and {len(new_items) - len(shown)} more new item(s)._")
        desc = "\n".join(item_lines) if item_lines else "_No new items found since the last check._"
        return {
            "content": _truncate(f"**{clean_title}{dry_tag}** — {summary_line}", 1900),
            "embeds": [
                {
                    "title": _truncate(f"{clean_title}{dry_tag}", 256),
                    "description": _truncate(desc, 4000),
                    "color": 3066993 if new_items else 9807270,
                    "fields": [
                        {"name": "New", "value": str(len(new_items)), "inline": True},
                        {"name": "Checked", "value": str(total_checked), "inline": True},
                        {"name": "Previously Seen", "value": str(previously_seen_count), "inline": True},
                    ],
                    "footer": {"text": f"Feed: {state_key}"},
                }
            ],
        }

    # Generic JSON webhook
    return {
        "event": "only-new-digest",
        "digestTitle": clean_title,
        "stateKey": state_key,
        "generatedAt": generated_at,
        "dryRun": dry_run,
        "summary": {
            "totalChecked": total_checked,
            "newItemsCount": len(new_items),
            "previouslySeenCount": previously_seen_count,
        },
        "digestMarkdown": digest_markdown,
        "items": shown,
    }


async def send_webhook(
    http: httpx.AsyncClient,
    webhook_url: str,
    payload: dict[str, Any],
) -> tuple[bool, int | None, str | None]:
    """Send webhook payload with SSRF protection. Returns (sent_ok, status_code, error)."""
    try:
        status, body_snippet = await netguard.post_json(http, webhook_url, payload)
        if 200 <= status < 300:
            return True, status, None
        return False, status, f"HTTP {status}: {body_snippet}"
    except Exception as exc:
        return False, None, str(exc)

"""Core delta-tracking, hashing, state sanitization, and Markdown digest engine."""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

AUTO_SUMMARY_CANDIDATES = (
    "title",
    "name",
    "company",
    "headline",
    "subject",
    "url",
    "link",
    "website",
    "email",
    "location",
    "city",
    "price",
    "status",
    "date",
    "publishedAt",
    "createdAt",
    "id",
)

URL_FIELD_HINTS = {"url", "link", "website", "href", "permalink", "homepage"}


@dataclass
class DeltaResult:
    new_items: list[dict[str, Any]]
    total_checked: int
    new_items_count: int
    previously_seen_count: int
    duplicates_in_batch: int
    updated_seen_keys: list[str]
    existing_seen_count: int


def sanitize_store_name(name: str) -> str:
    """Sanitize a named Apify Key-Value Store name ([a-zA-Z0-9-], 1..63 chars)."""
    cleaned = re.sub(r"[^a-zA-Z0-9-]+", "-", (name or "").strip()).strip("-")
    if not cleaned:
        return "only-new-digest-state"
    return cleaned[:63].rstrip("-") or "only-new-digest-state"


def sanitize_state_key(key: str) -> str:
    """Sanitize an Apify Key-Value Store record key ([a-zA-Z0-9!-_.'()], 1..256 chars)."""
    cleaned = re.sub(r"[^a-zA-Z0-9!\-_.'()]+", "_", (key or "").strip()).strip("_")
    if not cleaned:
        return "default"
    return cleaned[:256]


def get_dot_path(row: dict[str, Any], path: str) -> Any:
    """Extract a value via dot-path (e.g. 'company.domain' or 'emails.0'), with flat-key fallback."""
    if not isinstance(row, dict) or not path:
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


def _normalize_id_value(val: Any) -> Any:
    if isinstance(val, str):
        return val.strip()
    return val


def _is_empty_value(val: Any) -> bool:
    if val is None:
        return True
    if isinstance(val, str) and not val.strip():
        return True
    if isinstance(val, (list, dict)) and len(val) == 0:
        return True
    return False


def canonical_row_hash(row: dict[str, Any]) -> str:
    """Deterministic SHA-256 hex hash of a full row dict."""
    blob = json.dumps(row, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def compute_item_key(row: dict[str, Any], id_fields: list[str] | None = None) -> str:
    """Compute a stable, collision-resistant key for an item.

    When id_fields is provided and at least one field is non-empty, hashes the
    ordered tuple of extracted dot-path values. Otherwise falls back to the
    canonical SHA-256 hash of the entire row.
    """
    fields = [f.strip() for f in (id_fields or []) if f and f.strip()]
    if fields:
        extracted = [_normalize_id_value(get_dot_path(row, f)) for f in fields]
        if any(not _is_empty_value(v) for v in extracted):
            payload = json.dumps(
                {"f": fields, "v": extracted},
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                default=str,
            )
            return "id:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()
    return "row:" + canonical_row_hash(row)


def parse_stored_state(raw: Any) -> list[str]:
    """Read seen keys from KV store record (supports dict envelope or plain list)."""
    if raw is None:
        return []
    if isinstance(raw, dict):
        keys = raw.get("keys")
        if isinstance(keys, list):
            return [str(k) for k in keys if k is not None and str(k)]
        return []
    if isinstance(raw, list):
        return [str(k) for k in raw if k is not None and str(k)]
    return []


def build_stored_state(keys: list[str], state_key: str, now_iso: str | None = None) -> dict[str, Any]:
    ts = now_iso or datetime.now(timezone.utc).isoformat()
    return {
        "version": 1,
        "stateKey": state_key,
        "updatedAt": ts,
        "count": len(keys),
        "keys": keys,
    }


def compute_delta(
    rows: list[dict[str, Any]],
    seen_keys: list[str] | set[str],
    id_fields: list[str] | None = None,
    *,
    reset_state: bool = False,
) -> DeltaResult:
    """Filter rows down to only genuinely new items not present in seen_keys."""
    if reset_state:
        existing_list: list[str] = []
        existing_set: set[str] = set()
    else:
        existing_list = []
        existing_set = set()
        for k in seen_keys:
            ks = str(k)
            if ks and ks not in existing_set:
                existing_set.add(ks)
                existing_list.append(ks)

    updated_keys = list(existing_list)
    seen_in_run: set[str] = set()
    new_items: list[dict[str, Any]] = []
    previously_seen = 0
    duplicates_in_batch = 0

    for row in rows:
        if not isinstance(row, dict):
            continue
        key = compute_item_key(row, id_fields)
        if key in existing_set:
            previously_seen += 1
            continue
        if key in seen_in_run:
            duplicates_in_batch += 1
            continue
        seen_in_run.add(key)
        updated_keys.append(key)
        new_items.append(row)

    return DeltaResult(
        new_items=new_items,
        total_checked=len([r for r in rows if isinstance(r, dict)]),
        new_items_count=len(new_items),
        previously_seen_count=previously_seen,
        duplicates_in_batch=duplicates_in_batch,
        updated_seen_keys=updated_keys,
        existing_seen_count=len(existing_set),
    )


def pick_summary_fields(
    items: list[dict[str, Any]],
    requested_fields: list[str] | None = None,
    max_fields: int = 5,
) -> list[str]:
    """Choose which fields to display in DIGEST.md and webhook messages."""
    explicit = [f.strip() for f in (requested_fields or []) if f and f.strip()]
    if explicit:
        return explicit

    if not items:
        return []

    # Map lowercase key -> first seen actual key across sample items
    available: dict[str, str] = {}
    ordered_keys: list[str] = []
    for item in items[:25]:
        if not isinstance(item, dict):
            continue
        for k in item.keys():
            kl = k.lower()
            if kl not in available:
                available[kl] = k
                ordered_keys.append(k)

    chosen: list[str] = []
    for cand in AUTO_SUMMARY_CANDIDATES:
        actual = available.get(cand.lower())
        if actual and actual not in chosen:
            chosen.append(actual)
            if len(chosen) >= max_fields:
                break

    if not chosen:
        chosen = ordered_keys[:max_fields]
    return chosen


def _format_scalar(val: Any, max_len: int = 160) -> str:
    if val is None:
        return ""
    if isinstance(val, (dict, list)):
        text = json.dumps(val, ensure_ascii=False)
    else:
        text = str(val)
    text = " ".join(text.split())
    if len(text) > max_len:
        return text[: max_len - 1].rstrip() + "…"
    return text


def format_item_line(item: dict[str, Any], fields: list[str]) -> str:
    """Format a single item as a readable Markdown bullet line."""
    parts: list[str] = []
    primary_text = ""
    primary_url = ""

    # Find first URL-like field to link the primary title if possible
    url_field_used: str | None = None
    for f in fields:
        leaf = f.split(".")[-1].lower()
        val = get_dot_path(item, f)
        if isinstance(val, str) and val.strip().startswith(("http://", "https://")):
            if leaf in URL_FIELD_HINTS or url_field_used is None:
                primary_url = val.strip()
                url_field_used = f
                if leaf in URL_FIELD_HINTS:
                    break

    for f in fields:
        val = get_dot_path(item, f)
        if _is_empty_value(val):
            continue
        s = _format_scalar(val)
        if not s:
            continue
        if not primary_text and f != url_field_used:
            primary_text = s
            continue
        if f == url_field_used and primary_text:
            # Already linked into primary_text
            continue
        parts.append(f"{f}: {s}")

    if primary_text and primary_url:
        head = f"[**{primary_text}**]({primary_url})"
    elif primary_text:
        head = f"**{primary_text}**"
    elif primary_url:
        head = f"<{primary_url}>"
    else:
        head = _format_scalar(item, max_len=140)

    if parts:
        return f"{head} — " + " · ".join(parts)
    return head


def format_markdown_digest(
    *,
    title: str,
    new_items: list[dict[str, Any]],
    total_checked: int,
    previously_seen_count: int,
    summary_fields: list[str] | None = None,
    max_digest_items: int = 50,
    state_key: str = "default",
    dry_run: bool = False,
    generated_at: str | None = None,
) -> str:
    """Render a clean Markdown digest (DIGEST.md) of genuinely new items."""
    ts = generated_at or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    clean_title = (title or "New Items Digest").strip() or "New Items Digest"
    badge = " _(Dry Run)_" if dry_run else ""

    lines = [
        f"# {clean_title}{badge}",
        "",
        (
            f"**Generated:** {ts} | **Feed:** `{state_key}` | "
            f"**New:** {len(new_items)} | **Checked:** {total_checked} | "
            f"**Previously seen:** {previously_seen_count}"
        ),
        "",
    ]

    if not new_items:
        lines.append("_No new items found since the last check._")
        lines.append("")
        return "\n".join(lines)

    fields = pick_summary_fields(new_items, summary_fields)
    limit = max(1, int(max_digest_items or 50))
    shown = new_items[:limit]

    for idx, item in enumerate(shown, start=1):
        lines.append(f"{idx}. {format_item_line(item, fields)}")

    remaining = len(new_items) - len(shown)
    if remaining > 0:
        lines.append("")
        lines.append(f"_…and {remaining} more new item(s) saved in the dataset._")

    lines.append("")
    return "\n".join(lines)

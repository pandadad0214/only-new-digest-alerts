"""Data loaders for JSON, JSONL/NDJSON, CSV, and public URLs."""
from __future__ import annotations

import csv
import io
import json
from typing import Any

import httpx

from . import netguard


def parse_text_dataset(text: str, content_type: str = "", url: str = "") -> list[dict[str, Any]]:
    """Parse JSON array, JSON object wrapper, JSONL/NDJSON, or CSV into a list of dicts."""
    clean = text.lstrip("\ufeff").strip()
    if not clean:
        return []

    ct = (content_type or "").lower()
    lower_url = (url or "").lower().split("?", 1)[0]

    looks_json = (
        clean[0] in ("[", "{")
        or "json" in ct
        or lower_url.endswith((".json", ".jsonl", ".ndjson"))
    )
    if looks_json:
        try:
            parsed = json.loads(clean)
            if isinstance(parsed, list):
                return [item if isinstance(item, dict) else {"value": item} for item in parsed]
            if isinstance(parsed, dict):
                for wrapper_key in ("items", "data", "rows", "results", "records"):
                    if isinstance(parsed.get(wrapper_key), list):
                        return [
                            item if isinstance(item, dict) else {"value": item}
                            for item in parsed[wrapper_key]
                        ]
                return [parsed]
        except json.JSONDecodeError:
            pass

        rows: list[dict[str, Any]] = []
        ok_jsonl = True
        for line in clean.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                rows.append(obj if isinstance(obj, dict) else {"value": obj})
            except json.JSONDecodeError:
                ok_jsonl = False
                break
        if ok_jsonl and rows:
            return rows

    reader = csv.DictReader(io.StringIO(clean))
    if not reader.fieldnames:
        return []
    csv_rows: list[dict[str, Any]] = []
    for r in reader:
        row_dict: dict[str, Any] = {}
        for k, v in r.items():
            if k is None:
                continue
            row_dict[k.strip()] = v
        csv_rows.append(row_dict)
    return csv_rows


async def fetch_url_rows(http: httpx.AsyncClient, url: str) -> list[dict[str, Any]]:
    final_url, status, content_type, body = await netguard.get(http, url)
    if status != 200:
        raise RuntimeError(f"HTTP {status} fetching {url}")
    text = body.decode("utf-8", errors="replace")
    return parse_text_dataset(text, content_type=content_type, url=final_url)

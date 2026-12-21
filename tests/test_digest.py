"""Comprehensive unit tests for Only-New Digest & Webhook Alerts."""
from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path

from src.cli import main as cli_main
from src.engine import (
    build_stored_state,
    canonical_row_hash,
    compute_delta,
    compute_item_key,
    format_markdown_digest,
    get_dot_path,
    parse_stored_state,
    pick_summary_fields,
    sanitize_state_key,
    sanitize_store_name,
)
from src.loaders import parse_text_dataset
from src.netguard import Blocked, check_url
from src.webhooks import build_webhook_payload, detect_webhook_type


class TestDeltaEngine(unittest.TestCase):
    def test_first_run_baseline_and_second_run_delta(self) -> None:
        batch1 = [
            {"id": "1", "company": "Acme Solar", "url": "https://acmesolar.com"},
            {"id": "2", "company": "Desert Robotics", "url": "https://desertrobotics.io"},
            {"id": "3", "company": "Canyon Cloud", "url": "https://canyoncloud.dev"},
        ]
        r1 = compute_delta(batch1, [], id_fields=["id"])
        self.assertEqual(r1.total_checked, 3)
        self.assertEqual(r1.new_items_count, 3)
        self.assertEqual(r1.previously_seen_count, 0)
        self.assertEqual(len(r1.updated_seen_keys), 3)

        batch2 = batch1 + [{"id": "4", "company": "Mesa Bio", "url": "https://mesabio.ai"}]
        r2 = compute_delta(batch2, r1.updated_seen_keys, id_fields=["id"])
        self.assertEqual(r2.total_checked, 4)
        self.assertEqual(r2.new_items_count, 1)
        self.assertEqual(r2.previously_seen_count, 3)
        self.assertEqual(r2.new_items[0]["company"], "Mesa Bio")
        self.assertEqual(len(r2.updated_seen_keys), 4)

    def test_duplicates_within_same_batch(self) -> None:
        rows = [
            {"email": "a@example.com", "name": "Alpha"},
            {"email": " a@example.com ", "name": "Alpha Duplicate"},
            {"email": "b@example.com", "name": "Beta"},
        ]
        res = compute_delta(rows, [], id_fields=["email"])
        self.assertEqual(res.new_items_count, 2)
        self.assertEqual(res.duplicates_in_batch, 1)
        self.assertEqual(res.previously_seen_count, 0)
        self.assertEqual([r["name"] for r in res.new_items], ["Alpha", "Beta"])

    def test_reset_state_reemits_all(self) -> None:
        rows = [{"id": "1"}, {"id": "2"}]
        r1 = compute_delta(rows, [], id_fields=["id"])
        r2 = compute_delta(rows, r1.updated_seen_keys, id_fields=["id"], reset_state=True)
        self.assertEqual(r2.new_items_count, 2)
        self.assertEqual(r2.previously_seen_count, 0)
        self.assertEqual(len(r2.updated_seen_keys), 2)

    def test_dot_path_keys_and_flat_key_fallback(self) -> None:
        row_nested = {"company": {"domain": "acme.io"}, "emails": ["hi@acme.io"]}
        self.assertEqual(get_dot_path(row_nested, "company.domain"), "acme.io")
        self.assertEqual(get_dot_path(row_nested, "emails.0"), "hi@acme.io")
        self.assertIsNone(get_dot_path(row_nested, "emails.5"))

        row_flat = {"company.domain": "flat.io"}
        self.assertEqual(get_dot_path(row_flat, "company.domain"), "flat.io")

        k1 = compute_item_key({"company": {"domain": "acme.io"}, "extra": 1}, ["company.domain"])
        k2 = compute_item_key({"company": {"domain": " acme.io "}, "extra": 99}, ["company.domain"])
        self.assertEqual(k1, k2)
        self.assertTrue(k1.startswith("id:"))

    def test_canonical_hash_fallback(self) -> None:
        r_a = {"b": 2, "a": 1}
        r_b = {"a": 1, "b": 2}
        self.assertEqual(canonical_row_hash(r_a), canonical_row_hash(r_b))
        self.assertEqual(compute_item_key(r_a, []), compute_item_key(r_b, []))
        self.assertTrue(compute_item_key(r_a, []).startswith("row:"))

        # Missing idFields falls back to canonical full-row hash instead of colliding on empty
        k_missing_1 = compute_item_key({"title": "Item A"}, ["url"])
        k_missing_2 = compute_item_key({"title": "Item B"}, ["url"])
        self.assertNotEqual(k_missing_1, k_missing_2)
        self.assertTrue(k_missing_1.startswith("row:"))

    def test_store_and_key_sanitization_and_state_parsing(self) -> None:
        self.assertEqual(sanitize_store_name("my_store / prod!"), "my-store-prod")
        self.assertEqual(sanitize_store_name("   "), "only-new-digest-state")
        self.assertEqual(sanitize_state_key("leads/phoenix daily"), "leads_phoenix_daily")
        self.assertEqual(sanitize_state_key(""), "default")

        env = build_stored_state(["k1", "k2"], "feed1", now_iso="2026-12-20T00:00:00Z")
        self.assertEqual(parse_stored_state(env), ["k1", "k2"])
        self.assertEqual(parse_stored_state(["a", "b"]), ["a", "b"])
        self.assertEqual(parse_stored_state(None), [])


class TestDigestFormatting(unittest.TestCase):
    def test_markdown_digest_auto_fields_and_truncation(self) -> None:
        items = [
            {"title": f"Lead {i}", "url": f"https://example.com/{i}", "email": f"lead{i}@example.com"}
            for i in range(1, 5)
        ]
        fields = pick_summary_fields(items)
        self.assertIn("title", fields)
        self.assertIn("url", fields)
        self.assertIn("email", fields)

        md = format_markdown_digest(
            title="Daily Phoenix Leads",
            new_items=items,
            total_checked=10,
            previously_seen_count=6,
            max_digest_items=2,
            state_key="phoenix-leads",
            dry_run=True,
            generated_at="2026-12-20 12:00:00 UTC",
        )
        self.assertIn("# Daily Phoenix Leads _(Dry Run)_", md)
        self.assertIn("[**Lead 1**](https://example.com/1)", md)
        self.assertIn("email: lead1@example.com", md)
        self.assertIn("and 2 more new item(s)", md)
        self.assertNotIn("Lead 3", md)

    def test_markdown_digest_empty(self) -> None:
        md = format_markdown_digest(
            title="Empty Feed",
            new_items=[],
            total_checked=5,
            previously_seen_count=5,
            state_key="feed-empty",
        )
        self.assertIn("_No new items found since the last check._", md)


class TestWebhooks(unittest.TestCase):
    def test_detect_webhook_type(self) -> None:
        self.assertEqual(detect_webhook_type("https://hooks.slack.com/services/T00/B00/XXX"), "slack")
        self.assertEqual(detect_webhook_type("https://discord.com/api/webhooks/123/abc"), "discord")
        self.assertEqual(detect_webhook_type("https://discordapp.com/api/webhooks/123/abc"), "discord")
        self.assertEqual(detect_webhook_type("https://api.example.com/hooks/new-items"), "generic")

    def test_slack_discord_and_generic_payloads(self) -> None:
        items = [{"title": "New Tender", "url": "https://tenders.example.com/42", "price": "$50k"}]
        common = dict(
            title="Tender Alerts",
            state_key="gov-tenders",
            new_items=items,
            total_checked=12,
            previously_seen_count=11,
            digest_markdown="# Tender Alerts\n1. New Tender",
            generated_at="2026-12-20T12:00:00Z",
        )

        slack = build_webhook_payload("https://hooks.slack.com/services/T1/B1/SECRET", **common)
        self.assertIn("blocks", slack)
        self.assertEqual(slack["blocks"][0]["type"], "header")
        self.assertIn("Tender Alerts", slack["text"])

        discord = build_webhook_payload("https://discord.com/api/webhooks/123/token", **common)
        self.assertIn("embeds", discord)
        self.assertEqual(discord["embeds"][0]["title"], "Tender Alerts")
        self.assertIn("New Tender", discord["embeds"][0]["description"])

        generic = build_webhook_payload("https://example.com/webhook", **common)
        self.assertEqual(generic["event"], "only-new-digest")
        self.assertEqual(generic["summary"]["newItemsCount"], 1)
        self.assertEqual(len(generic["items"]), 1)


class TestLoadersAndSecurity(unittest.TestCase):
    def test_parse_json_jsonl_csv(self) -> None:
        self.assertEqual(len(parse_text_dataset('[{"a":1},{"a":2}]')), 2)
        self.assertEqual(len(parse_text_dataset('{"items":[{"a":1}]}')), 1)
        self.assertEqual(len(parse_text_dataset('{"a":1}\n{"a":2}\n')), 2)
        csv_rows = parse_text_dataset("id,name\n1,Acme\n2,Beta\n", url="leads.csv")
        self.assertEqual(csv_rows, [{"id": "1", "name": "Acme"}, {"id": "2", "name": "Beta"}])

    def test_netguard_blocks_private_targets(self) -> None:
        for bad in ("http://127.0.0.1/hook", "http://localhost:8080/hook", "http://169.254.169.254/latest/meta-data/"):
            with self.assertRaises(Blocked):
                asyncio.run(check_url(bad))


class TestCliEndToEnd(unittest.TestCase):
    def test_cli_first_run_second_run_dry_run_and_reset(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            f1 = td / "run1.json"
            f2 = td / "run2.json"
            state = td / "state.json"
            out1 = td / "out1.json"
            out2 = td / "out2.json"
            out_dry = td / "out_dry.json"
            out_reset = td / "out_reset.json"
            digest_path = td / "DIGEST.md"

            f1.write_text(
                json.dumps([
                    {"id": "a", "company": "Acme"},
                    {"id": "b", "company": "Beta"},
                ]),
                encoding="utf-8",
            )
            f2.write_text(
                json.dumps([
                    {"id": "a", "company": "Acme"},
                    {"id": "b", "company": "Beta"},
                    {"id": "c", "company": "Gamma"},
                ]),
                encoding="utf-8",
            )

            # Run 1: baseline emits 2 items
            rc1 = cli_main([
                str(f1),
                "--state", str(state),
                "--id-fields", "id",
                "--out", str(out1),
                "--digest-out", str(digest_path),
            ])
            self.assertEqual(rc1, 0)
            self.assertEqual(len(json.loads(out1.read_text(encoding="utf-8"))), 2)
            self.assertIn("Acme", digest_path.read_text(encoding="utf-8"))

            # Dry run on f2: sees 1 new item, but does NOT mutate state
            rc_dry = cli_main([
                str(f2),
                "--state", str(state),
                "--id-fields", "id",
                "--dry-run",
                "--out", str(out_dry),
            ])
            self.assertEqual(rc_dry, 0)
            self.assertEqual([x["id"] for x in json.loads(out_dry.read_text(encoding="utf-8"))], ["c"])
            self.assertEqual(len(parse_stored_state(json.loads(state.read_text(encoding="utf-8")))), 2)

            # Run 2 (real): emits only "c" and updates state to 3 keys
            rc2 = cli_main([
                str(f2),
                "--state", str(state),
                "--id-fields", "id",
                "--out", str(out2),
            ])
            self.assertEqual(rc2, 0)
            self.assertEqual([x["id"] for x in json.loads(out2.read_text(encoding="utf-8"))], ["c"])
            self.assertEqual(len(parse_stored_state(json.loads(state.read_text(encoding="utf-8")))), 3)

            # Reset state: re-emits all 3 items
            rc_reset = cli_main([
                str(f2),
                "--state", str(state),
                "--id-fields", "id",
                "--reset-state",
                "--out", str(out_reset),
            ])
            self.assertEqual(rc_reset, 0)
            self.assertEqual(len(json.loads(out_reset.read_text(encoding="utf-8"))), 3)


if __name__ == "__main__":
    unittest.main()

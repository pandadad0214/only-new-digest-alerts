# Only-New Digest & Webhook Alerts

**Free demo:** blank input runs a free demo of up to 5 rows. Demo rows carry `demo: true` and have no per-result charge; the small Apify Actor-start fee can still apply. Enter your own input to run for real.

**Track seen items across scheduled runs, emit only genuinely new rows to your dataset, generate a clean Markdown digest (`DIGEST.md`), and alert Slack, Discord, or any JSON webhook — with zero charges on unchanged runs.**

> **What it is not:** not a web scraper — it tracks seen items across existing Apify Datasets or feeds so scheduled runs emit only genuinely new rows. **Quickstart:** run via the [Apify Store page](https://apify.com/pandadad0214/only-new-digest-alerts) or CLI below. **Pricing:** free MIT source; Apify Actor is $0.0002/new item emitted (+ $0.00005 start).

- **Run on Apify Store:** [apify.com/pandadad0214/only-new-digest-alerts](https://apify.com/pandadad0214/only-new-digest-alerts) — **$0.0002 per new item emitted** ($0.20 / 1,000 new items, plus $0.00005 Actor start; free first 5s; **$0 on duplicate/unchanged runs**)
- **Download ready-to-use CLI package:** [GitHub Release v1.0.0](https://github.com/pandadad0214/only-new-digest-alerts/releases/tag/v1.0.0)

---

## Install & Use

### 1. Run on Apify (Scheduled Alerts / Lead & Monitor Pipelines)

Open [Only-New Digest & Webhook Alerts on Apify](https://apify.com/pandadad0214/only-new-digest-alerts) and pass any combination of `datasetIds`, `dataUrls`, or `inlineItems`:

```json
{
  "datasetIds": ["abc123DatasetId"],
  "dataUrls": ["https://example.com/new-leads.csv"],
  "stateStoreName": "only-new-digest-state",
  "stateKey": "phoenix-solar-leads",
  "idFields": ["url"],
  "digestTitle": "New Phoenix Solar Leads",
  "summaryFields": ["company", "url", "email", "city"],
  "maxDigestItems": 50,
  "webhookUrl": "https://hooks.slack.com/services/T000/B000/XXXX",
  "notifyWhenEmpty": false,
  "dryRun": false,
  "resetState": false
}
```

Track multiple independent feeds in the same named store by changing `stateKey` (for example, `"phoenix-leads"`, `"gov-tenders"`, `"competitor-prices"`).

### 2. For AI agents & MCP (Claude, Cursor, Copilot)

Add the Apify MCP server (`https://mcp.apify.com`) with `pandadad0214/only-new-digest-alerts`, or pass `inlineItems` directly in a single tool call:

```json
{
  "inlineItems": [
    { "id": "101", "company": "Acme Solar", "url": "https://acmesolar.com", "email": "sales@acmesolar.com" },
    { "id": "102", "company": "Desert Robotics", "url": "https://desertrobotics.io", "email": "hello@desertrobotics.io" }
  ],
  "stateKey": "agent-watchlist",
  "idFields": ["id"],
  "digestTitle": "Watchlist Delta"
}
```

Run it again later with new + existing rows — only genuinely new rows are returned in the dataset and `DIGEST.md`.

### 3. Local CLI (No Apify Account Needed)

Install directly from the [v1.0.0 GitHub Release](https://github.com/pandadad0214/only-new-digest-alerts/releases/tag/v1.0.0):

```bash
pip install https://github.com/pandadad0214/only-new-digest-alerts/releases/download/v1.0.0/only_new_digest_alerts-1.0.0-py3-none-any.whl

only-new-digest leads.csv --state .seen.json --id-fields email --digest-out DIGEST.md -o new-leads.json
```

---

## Features

- **Persistent seen-key state:** Stores seen keys in a named Apify Key-Value Store (`stateStoreName`) partitioned by `stateKey`, so one store cleanly tracks many scheduled feeds.
- **Flexible identity matching:** Deduplicate on one or more dot-path fields (`["url"]`, `["id"]`, `["company.domain"]`) or leave `idFields` empty for deterministic canonical SHA-256 hashing of the full row.
- **Clean Markdown digest (`DIGEST.md`):** Auto-picks `title` / `name` / `company` / `url` / `email` (or uses your `summaryFields`), links URLs inline, and caps output at `maxDigestItems`.
- **Smart webhook alerts:** Auto-detects **Slack** (Block Kit), **Discord** (Rich Embeds), or **generic JSON** webhooks. Skips sending when 0 new items are found unless `notifyWhenEmpty: true`. SSRF-protected against private/internal addresses.
- **Safe testing controls:** Use `dryRun: true` to preview what's new without mutating state, or `resetState: true` to clear a feed's history and start fresh.

---

## Outputs

| Output | Location | Description |
| --- | --- | --- |
| **Only-new items** | Default Dataset | Only genuinely new rows discovered in this run |
| **Markdown digest** | Key-Value Store `DIGEST.md` | Ready-to-read Markdown summary of the new items |
| **Run summary** | Key-Value Store `SUMMARY` | `totalChecked`, `newItemsCount`, `previouslySeenCount`, `totalSeenKeysStored`, `webhookSent`, `webhookStatus`, `dryRun`, and agent-friendly `takeaway` |

---

## Task examples

Set a maximum charge for each run before starting a larger job.

### Create a weekly digest of only new items

```json
{
  "inlineItems": [
    {
      "id": "grant-101",
      "title": "Example grant",
      "url": "https://example.com/grant-101"
    }
  ],
  "stateKey": "weekly-grants",
  "idFields": [
    "id"
  ],
  "maxDigestItems": 20,
  "dryRun": true
}
```

## Pricing (Pay-Per-Event on Apify)

| Event | Free | Bronze | Silver | Gold+ |
| --- | --- | --- | --- | --- |
| `apify-actor-start` (free first 5s) | $0.00005 | $0.00005 | $0.00005 | $0.00005 |
| `new-item-emitted` (per new row emitted) | $0.0002 ($0.20 / 1k) | $0.00018 | $0.00016 | $0.00014 |

Duplicate and unchanged runs emit 0 items and incur **$0** in `new-item-emitted` charges.

---

## For Developers

```bash
git clone https://github.com/pandadad0214/only-new-digest-alerts.git
cd only-new-digest-alerts
python3 -m unittest discover -s tests -v
```

MIT License — built by [Panda Federation](https://pandafederation.com).

## Rate limits and error handling

- Feed/source fetches and webhook deliveries automatically retry transient `429`, `500`, `502`, `503`, and `504` responses, honoring `Retry-After` headers before applying jittered exponential backoff.

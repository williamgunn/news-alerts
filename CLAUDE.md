# News Alerts

AI news monitoring pipeline built on GDELT, BigQuery, Exa, and Gemini.

## Architecture

```
GDELT (gdelt-bq.gdeltv2.gkg_partitioned)
  |
  +-- function/main.py        Spike detection (Cloud Function, 15-min Pub/Sub trigger)
  |     Queries GDELT for keyword volume, compares to 7-day rolling baseline,
  |     fetches full text via Exa, summarizes with Gemini, alerts via Slack.
  |
  +-- scripts/daily_report.py  Daily digest
  |     Full-day GDELT query with entity/theme/tone extraction, Tranco rank
  |     filtering, Exa text backfill for Tier 1 articles, Gemini narrative.
  |
  +-- scripts/battle_card.py   Competitive intelligence
  |     Uses news_analytics.py to compare OpenAI / Anthropic / Google / xAI
  |     across share-of-voice, sentiment, themes, and top stories.
  |
  +-- scripts/news_analytics.py  Shared battle card query + helpers
        Entity matching with context disambiguation for ambiguous terms,
        Tranco domain ranking, story-reach top story selection, theme extraction.
```

## Key Design Decisions

### URL filtering (blocked_domains.py)
Single canonical blocklist used by all three pipelines. Entries can be full
domains or URL path prefixes (e.g. `forbes.com/councils`). The helper
`build_blocked_url_filter_sql()` generates a SQL AND clause for BigQuery.

### Entity context disambiguation (news_analytics.py)
Ambiguous terms (gemma, veo, grok, claude, etc.) require a strict AI context
co-occurrence check to avoid false positives from celebrity gossip, astrology,
etc. The context regex intentionally excludes loose words like "tech", "app",
"software" — only specific AI terms qualify.

### Top story selection (news_analytics.py)
Stories are ranked by **cross-source reach** (COUNT DISTINCT domains), not by
single-article authority. Titles are normalized (lowercase, strip punctuation,
first 8 words) to cluster syndicated copies. The highest-Tranco-ranked URL is
then surfaced for the winning story cluster.

### Theme extraction (news_analytics.py)
V2Themes entries are formatted as `THEME_CODE,char_offset`. The code UNNESTs
all theme entries, strips offsets, and picks the most frequent theme per entity
via ROW_NUMBER (not APPROX_TOP_COUNT, which silently returns NULL on nested
SPLIT expressions).

## GCP
- Project: `news-alerts-486922`
- Region: `us-central1`
- Dataset: `news_alerts`
- Tables: `keyword_history_15min`, `article_log`, `tranco_top1m`

## Running locally
```bash
source venv/bin/activate          # Python 3.13 venv
python scripts/battle_card.py --days 7
python scripts/daily_report.py --date 2026-02-12
```

## Deployment
Cloud Function Gen2 with Pub/Sub trigger. See terraform/ for infra.
The function directory is self-contained (function/main.py + requirements.txt)
but imports blocked_domains.py from the project root via sys.path.

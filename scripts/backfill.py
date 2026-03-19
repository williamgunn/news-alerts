"""Backfill article_log for historical dates.

Queries GDELT day-by-day and inserts into article_log, mimicking the
Cloud Function's ingestion logic but covering a date range rather than
a live 15-minute window.

Usage:
    # Backfill new AI safety keywords for the past 7 days
    python scripts/backfill.py --keywords "ai safety,ai regulation,ai governance" --days 7

    # Backfill a specific date range
    python scripts/backfill.py --keywords "ai safety" --start 2026-02-16 --end 2026-02-22

    # Dry run (count matches, no inserts)
    python scripts/backfill.py --keywords "ai safety" --days 7 --dry-run
"""

from __future__ import annotations

import argparse
import datetime
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from blocked_domains import build_blocked_url_filter_sql, build_blocked_title_filter_sql
from scripts.news_analytics import CURATED_DOMAIN_RANKS

from google.cloud import bigquery, secretmanager
from exa_py import Exa

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "news-alerts-486922")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")
ARTICLE_LOG_TABLE = "article_log"
TRANCO_TABLE = "tranco_top1m"

# Per-keyword GDELT search regexes. Each should be more targeted than the
# broad AI_KEYWORD_REGEX so that article_log entries are genuinely relevant
# to the keyword they're tagged with.
KEYWORD_REGEX: dict[str, str] = {
    "artificial intelligence": (
        r"\b(artificial intelligence|genai|agi|openai|anthropic|deepmind|mistral|"
        r"chatgpt|gpt-4|gpt-5|gemini|claude|llama|copilot|llm|large language model|"
        r"generative ai|frontier model|ai safety|ai risk|ai policy)\b"
    ),
    "ai safety": (
        r"\b(ai safety|aisafety|artificial intelligence safety|"
        r"ai risk|existential risk|ai alignment|ai x-risk)\b"
    ),
    "ai regulation": (
        r"\b(ai regulation|ai regulator|regulate ai|regulating ai|"
        r"artificial intelligence regulation|ai act|ai legislation|ai law|ai bill)\b"
    ),
    "ai governance": (
        r"\b(ai governance|artificial intelligence governance|"
        r"ai policy|ai oversight|ai accountability)\b"
    ),
}

AI_THEME_REGEX = r"(COMPUTER_ARTIFICIAL_INTELLIGENCE|TECH_ARTIFICIAL_INTELLIGENCE)"

GDELT_DAY_QUERY = """
WITH gdelt_raw AS (
  SELECT
    DATE,
    COALESCE(
      REGEXP_EXTRACT(Extras, r'<PAGE_TITLE>(.*?)</PAGE_TITLE>'),
      DocumentIdentifier
    ) AS title,
    DocumentIdentifier AS url,
    TranslationInfo,
    REGEXP_REPLACE(NET.HOST(DocumentIdentifier), r'^www\\.', '') AS domain,
    V2Tone,
    V2Persons,
    V2Organizations,
    V2Themes,
    V2Locations
  FROM `gdelt-bq.gdeltv2.gkg_partitioned`
  WHERE _PARTITIONTIME = TIMESTAMP('{partition_date}')
    AND (
      REGEXP_CONTAINS(REGEXP_EXTRACT(Extras, r'<PAGE_TITLE>(.*?)</PAGE_TITLE>'), r'(?i){keyword_regex}')
      OR REGEXP_CONTAINS(DocumentIdentifier, r'(?i){keyword_regex}')
      OR REGEXP_CONTAINS(V2Themes, r'{theme_regex}')
    )
    {domain_filter}
    {title_filter}
),
with_rank AS (
  SELECT g.*,
    COALESCE(t1.rank, t2.rank) AS tranco_rank
  FROM gdelt_raw g
  LEFT JOIN `{project}.{dataset}.{tranco_table}` t1
    ON t1.domain = g.domain
  LEFT JOIN `{project}.{dataset}.{tranco_table}` t2
    ON t2.domain = REGEXP_EXTRACT(g.domain, r'[^.]+\\.[^.]+$')
    AND t1.rank IS NULL
)
SELECT * FROM with_rank
WHERE tranco_rank IS NOT NULL AND tranco_rank <= 1000
ORDER BY DATE DESC
"""

EXISTING_URLS_QUERY = """
SELECT DISTINCT url
FROM `{project}.{dataset}.{table}`
WHERE keyword = @keyword
  AND DATE(discovered_at) = @day
"""


def _get_secret(client: secretmanager.SecretManagerServiceClient, secret_id: str) -> str:
    name = f"projects/{PROJECT_ID}/secrets/{secret_id}/versions/latest"
    return client.access_secret_version(request={"name": name}).payload.data.decode("UTF-8")


def _get_existing_urls(bq: bigquery.Client, keyword: str, day: datetime.date) -> set[str]:
    sql = EXISTING_URLS_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID, table=ARTICLE_LOG_TABLE
    )
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("keyword", "STRING", keyword),
        bigquery.ScalarQueryParameter("day", "DATE", day),
    ])
    return {row.url for row in bq.query(sql, job_config=job_config).result()}


def _fetch_exa_texts(exa: Exa, articles: list[dict]) -> dict[str, str]:
    urls = [a["url"] for a in articles]
    texts: dict[str, str] = {}
    for i in range(0, len(urls), 50):
        chunk = urls[i:i + 50]
        try:
            for r in exa.get_contents(chunk, text=True).results:
                if r.text:
                    texts[r.url] = r.text
        except Exception as exc:
            print(f"  Exa error (non-fatal): {exc}")
    return texts


def backfill_keyword_day(
    bq: bigquery.Client,
    exa: Exa,
    keyword: str,
    day: datetime.date,
    dry_run: bool,
) -> int:
    """Ingest one keyword/day combination. Returns number of rows inserted."""
    keyword_regex = KEYWORD_REGEX.get(keyword)
    if not keyword_regex:
        # Fall back to a simple word-boundary match for unknown keywords
        escaped = re.escape(keyword)
        keyword_regex = rf"\b({escaped})\b"

    domain_filter = build_blocked_url_filter_sql()
    title_filter = build_blocked_title_filter_sql([])
    curated_domains = set(CURATED_DOMAIN_RANKS.keys())

    sql = GDELT_DAY_QUERY.format(
        partition_date=day.isoformat(),
        keyword_regex=keyword_regex,
        theme_regex=AI_THEME_REGEX,
        domain_filter=domain_filter,
        title_filter=title_filter,
        project=PROJECT_ID,
        dataset=DATASET_ID,
        tranco_table=TRANCO_TABLE,
    )

    articles = []
    for row in bq.query(sql).result():
        if row.domain not in curated_domains:
            continue
        date_str = str(row.DATE)
        published_at = datetime.datetime.strptime(date_str, "%Y%m%d%H%M%S").replace(
            tzinfo=datetime.timezone.utc
        )
        articles.append({
            "published_at": published_at.isoformat(),
            "title": row.title,
            "url": row.url,
            "domain": row.domain,
            "srclc": None,
            "v2_tone": row.V2Tone,
            "v2_persons": row.V2Persons,
            "v2_organizations": row.V2Organizations,
            "v2_themes": row.V2Themes,
            "v2_locations": row.V2Locations,
        })

    if not articles:
        print(f"  [{keyword}] {day}: no GDELT matches")
        return 0

    existing = _get_existing_urls(bq, keyword, day)
    new_articles = [a for a in articles if a["url"] not in existing]

    print(f"  [{keyword}] {day}: {len(articles)} GDELT matches, "
          f"{len(existing)} already logged, {len(new_articles)} new")

    if not new_articles or dry_run:
        return len(new_articles)

    exa_texts = _fetch_exa_texts(exa, new_articles)
    print(f"  [{keyword}] {day}: Exa text for {len(exa_texts)}/{len(new_articles)} articles")

    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    table_ref = f"{PROJECT_ID}.{DATASET_ID}.{ARTICLE_LOG_TABLE}"

    seen: dict[str, dict] = {}
    for a in new_articles:
        if a["url"] not in seen:
            seen[a["url"]] = a

    rows = [
        {
            "discovered_at": now_iso,
            "keyword": keyword,
            "published_at": a["published_at"],
            "title": a.get("title"),
            "url": a["url"],
            "domain": a.get("domain"),
            "source": "backfill",
            "srclc": None,
            "exa_text": exa_texts.get(a["url"]),
            "v2_tone": a.get("v2_tone"),
            "v2_persons": a.get("v2_persons"),
            "v2_organizations": a.get("v2_organizations"),
            "v2_themes": a.get("v2_themes"),
            "v2_locations": a.get("v2_locations"),
        }
        for a in seen.values()
    ]

    errors = bq.insert_rows_json(table_ref, rows)
    if errors:
        print(f"  [{keyword}] {day}: insert errors: {errors}")
        return 0

    return len(rows)


def main():
    parser = argparse.ArgumentParser(description="Backfill article_log from GDELT")
    parser.add_argument(
        "--keywords",
        required=True,
        help="Comma-separated keywords to backfill (e.g. 'ai safety,ai regulation')",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=7,
        help="Number of past days to backfill (default: 7); ignored if --start/--end given",
    )
    parser.add_argument("--start", type=str, help="Start date YYYY-MM-DD (inclusive)")
    parser.add_argument("--end", type=str, help="End date YYYY-MM-DD (inclusive, default: yesterday)")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Count matches without inserting anything",
    )
    args = parser.parse_args()

    today = datetime.datetime.now(datetime.timezone.utc).date()

    if args.start:
        start_date = datetime.date.fromisoformat(args.start)
        end_date = datetime.date.fromisoformat(args.end) if args.end else today - datetime.timedelta(days=1)
    else:
        end_date = today - datetime.timedelta(days=1)
        start_date = end_date - datetime.timedelta(days=args.days - 1)

    keywords = [k.strip() for k in args.keywords.split(",") if k.strip()]
    days = [start_date + datetime.timedelta(days=i) for i in range((end_date - start_date).days + 1)]

    print(f"Backfilling {len(keywords)} keyword(s) over {len(days)} day(s): "
          f"{start_date} → {end_date}")
    if args.dry_run:
        print("DRY RUN — no inserts will be made")

    bq = bigquery.Client(project=PROJECT_ID)
    secrets = secretmanager.SecretManagerServiceClient()
    exa = Exa(_get_secret(secrets, "exa_api_key"))

    total = 0
    for keyword in keywords:
        print(f"\nKeyword: '{keyword}'")
        for day in sorted(days, reverse=True):
            n = backfill_keyword_day(bq, exa, keyword, day, dry_run=args.dry_run)
            total += n

    action = "would insert" if args.dry_run else "inserted"
    print(f"\nDone. Total rows {action}: {total}")


if __name__ == "__main__":
    main()

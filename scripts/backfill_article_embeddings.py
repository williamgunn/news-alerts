"""Backfill embeddings for article_log URLs into article_embeddings.

By default embeds (a) every URL ever rated by anyone, and (b) every URL
discovered in the last --lookback-hours hours that passes the daily-digest
quality filter (Tranco rank, BLOCKED_URLS, non-null title). Both groups are
deduped against article_embeddings so the script is idempotent and safe to
rerun.

Usage:
    python scripts/backfill_article_embeddings.py --dry-run
    python scripts/backfill_article_embeddings.py
    python scripts/backfill_article_embeddings.py --lookback-hours 168
"""

from __future__ import annotations

import argparse
import datetime
import os
import sys
from pathlib import Path

from google.cloud import bigquery

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "news-alerts-486922")
os.environ.setdefault("GCP_PROJECT_ID", PROJECT_ID)

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from blocked_domains import BLOCKED_URLS  # noqa: E402
from scripts.article_classifier import (  # noqa: E402
    EMBED_MODEL_ID,
    embed_texts,
)

DATASET = "news_alerts"
TRANCO_RANK_CUTOFF = 100_000


def fetch_unembedded(
    bq: bigquery.Client, lookback_hours: int, model_id: str
) -> list[dict]:
    """URLs that need an embedding: anything in article_log that's either
    been rated by any user OR is a digest-eligible candidate from the last
    `lookback_hours`, minus rows already present in article_embeddings for
    the active model.
    """
    blocked_clauses = " AND ".join(
        f"a.url NOT LIKE '%{d}%'" for d in BLOCKED_URLS
    ) or "TRUE"

    sql = f"""
        WITH rated_urls AS (
          SELECT DISTINCT i.url
          FROM `{PROJECT_ID}.{DATASET}.story_impressions` i
          JOIN `{PROJECT_ID}.{DATASET}.ratings` r
            USING (user_id, story_id, digest_id)
        ),
        candidate_urls AS (
          SELECT DISTINCT a.url
          FROM `{PROJECT_ID}.{DATASET}.article_log` a
          LEFT JOIN `{PROJECT_ID}.{DATASET}.tranco_top1m` t
            ON a.domain = t.domain
          WHERE a.discovered_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @hours HOUR)
            AND a.title IS NOT NULL
            AND t.rank IS NOT NULL
            AND t.rank <= @tranco
            AND {blocked_clauses}
        ),
        target AS (
          SELECT url FROM rated_urls
          UNION DISTINCT
          SELECT url FROM candidate_urls
        )
        SELECT
          t.url AS url,
          ANY_VALUE(a.title) AS title
        FROM target t
        JOIN `{PROJECT_ID}.{DATASET}.article_log` a USING (url)
        LEFT JOIN `{PROJECT_ID}.{DATASET}.article_embeddings` e
          ON e.url = t.url AND e.model = @model_id
        WHERE e.url IS NULL AND a.title IS NOT NULL
        GROUP BY t.url
    """
    params = [
        bigquery.ScalarQueryParameter("hours", "INT64", lookback_hours),
        bigquery.ScalarQueryParameter("tranco", "INT64", TRANCO_RANK_CUTOFF),
        bigquery.ScalarQueryParameter("model_id", "STRING", model_id),
    ]
    rows = bq.query(
        sql, job_config=bigquery.QueryJobConfig(query_parameters=params)
    ).result()
    return [{"url": r["url"], "title": r["title"]} for r in rows]


def insert_embeddings(bq: bigquery.Client, rows: list[dict]) -> None:
    if not rows:
        return
    table = f"{PROJECT_ID}.{DATASET}.article_embeddings"
    errors = bq.insert_rows_json(table, rows)
    if errors:
        raise RuntimeError(f"article_embeddings insert errors: {errors}")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    p.add_argument("--lookback-hours", type=int, default=72,
                   help="Include candidates discovered in this many hours (default: 72)")
    p.add_argument("--batch-size", type=int, default=100,
                   help="Embed in batches of this many texts (default: 100)")
    p.add_argument("--dry-run", action="store_true",
                   help="Report counts but don't call the embedding API or write")
    args = p.parse_args()

    bq = bigquery.Client(project=PROJECT_ID)
    targets = fetch_unembedded(bq, args.lookback_hours, EMBED_MODEL_ID)
    print(f"To embed: {len(targets)} URLs (model={EMBED_MODEL_ID})")
    if args.dry_run or not targets:
        return 0

    embedded_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
    written = 0
    for i in range(0, len(targets), args.batch_size):
        chunk = targets[i:i + args.batch_size]
        titles = [t["title"] for t in chunk]
        vectors = embed_texts(titles)
        rows = [
            {
                "url": t["url"],
                "embedding": v,
                "model": EMBED_MODEL_ID,
                "embedded_at": embedded_at,
            }
            for t, v in zip(chunk, vectors, strict=True)
        ]
        insert_embeddings(bq, rows)
        written += len(rows)
        print(f"  embedded {written}/{len(targets)}")
    print(f"Done. Wrote {written} embeddings.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""One-shot backfill: populate topic_bucket on existing article_log rows.

Reads rows where topic_bucket IS NULL within a date window, runs the
shared Gemini classifier (title + exa_text), and writes results back
via a MERGE from a load-job staging table (avoids streaming-buffer DML
restrictions).

Usage:
    python scripts/backfill_topic_bucket.py --days 30
    python scripts/backfill_topic_bucket.py --days 30 --profile ai_news --dry-run
    python scripts/backfill_topic_bucket.py --days 7 --limit 50

Idempotent: filters on topic_bucket IS NULL, so re-running picks up
only rows that haven't been classified yet (or where the previous
classification returned None).
"""

from __future__ import annotations

import argparse
import os
import random
import sys
from collections import Counter, defaultdict
from pathlib import Path

from google.cloud import bigquery

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "news-alerts-486922")
DATASET = "news_alerts"
TABLE = "article_log"
STAGING_TABLE = "_backfill_topic_bucket_staging"

# BigQuery streaming inserts sit in a write buffer for ~30-90 min before
# flushing to managed storage. UPDATE/MERGE against rows still in the buffer
# fails with 400. The Cloud Function streams new rows every 15 min, so we
# exclude the most recent window from both the fetch and the MERGE. Anything
# skipped here either already has topic_bucket (newly-deployed writer) or
# becomes eligible on a later backfill run.
STREAMING_BUFFER_SAFETY_MIN = 120

# article_classifier reads GCP_PROJECT_ID at import time to build the Vertex AI
# client. Set it before the import so local runs don't fall back to whatever
# project gcloud ADC is currently pointed at.
os.environ.setdefault("GCP_PROJECT_ID", PROJECT_ID)

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from scripts.article_classifier import (  # noqa: E402
    CLASSIFY_CHUNK_SIZE,
    classify_articles,
    get_gemini_client,
)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    p.add_argument("--days", type=int, default=30,
                   help="Look back N days from now (default: 30)")
    p.add_argument("--profile", help="Restrict to a single profile")
    p.add_argument("--limit", type=int,
                   help="Cap rows fetched (useful for testing)")
    p.add_argument("--dry-run", action="store_true",
                   help="Classify but don't write back")
    p.add_argument("--samples", type=int, default=3,
                   help="Print N example (title -> bucket) pairs per bucket "
                        "for spot-checking (default: 3, 0 to disable)")
    return p.parse_args()


def fetch_unbucketed_rows(
    bq: bigquery.Client, days: int, profile: str | None, limit: int | None
) -> list[dict]:
    """Pull rows missing topic_bucket. Title + exa_text feed the classifier."""
    sql = f"""
        SELECT url, title, exa_text
        FROM `{PROJECT_ID}.{DATASET}.{TABLE}`
        WHERE topic_bucket IS NULL
          AND discovered_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @days DAY)
          AND discovered_at <  TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @buffer_min MINUTE)
    """
    params: list[bigquery.ScalarQueryParameter] = [
        bigquery.ScalarQueryParameter("days", "INT64", days),
        bigquery.ScalarQueryParameter(
            "buffer_min", "INT64", STREAMING_BUFFER_SAFETY_MIN
        ),
    ]
    if profile:
        sql += " AND profile = @profile"
        params.append(bigquery.ScalarQueryParameter("profile", "STRING", profile))
    # Same URL can appear under multiple profiles — dedup so we classify each once.
    sql = f"""
        SELECT url, ANY_VALUE(title) AS title, ANY_VALUE(exa_text) AS exa_text
        FROM ({sql})
        GROUP BY url
    """
    if limit:
        sql += f" LIMIT {int(limit)}"

    job_config = bigquery.QueryJobConfig(query_parameters=params)
    return [dict(r) for r in bq.query(sql, job_config=job_config).result()]


def merge_back(
    bq: bigquery.Client, classifications: dict[str, dict]
) -> int:
    """Stage results via a load job, then MERGE into article_log.

    Load jobs (vs. streaming inserts) skip the streaming buffer, so the
    subsequent MERGE DML works immediately. Skips entries where the
    classifier didn't return a bucket — leaves those rows NULL for retry.
    """
    rows = [
        {"url": url, "topic_bucket": data.get("topic_bucket")}
        for url, data in classifications.items()
        if data.get("topic_bucket") is not None
    ]
    if not rows:
        print("No non-null topic_bucket values to write back.")
        return 0

    staging_id = f"{PROJECT_ID}.{DATASET}.{STAGING_TABLE}"
    schema = [
        bigquery.SchemaField("url", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("topic_bucket", "STRING", mode="NULLABLE"),
    ]
    load_job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )
    print(f"Loading {len(rows)} rows into {staging_id} via load job...")
    load_job = bq.load_table_from_json(rows, staging_id, job_config=load_job_config)
    load_job.result()

    # Defense-in-depth: also exclude streaming-buffer rows in the MERGE join
    # condition, in case any row crossed into the buffer between fetch and merge.
    merge_sql = f"""
        MERGE `{PROJECT_ID}.{DATASET}.{TABLE}` AS target
        USING `{staging_id}` AS source
          ON target.url = source.url
         AND target.topic_bucket IS NULL
         AND target.discovered_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {STREAMING_BUFFER_SAFETY_MIN} MINUTE)
        WHEN MATCHED THEN
          UPDATE SET topic_bucket = source.topic_bucket
    """
    print("Running MERGE...")
    merge_job = bq.query(merge_sql)
    merge_job.result()
    rows_affected = merge_job.num_dml_affected_rows or 0
    print(f"MERGE updated {rows_affected} article_log rows.")

    bq.delete_table(staging_id, not_found_ok=True)
    return rows_affected


def main() -> int:
    args = parse_args()

    bq = bigquery.Client(project=PROJECT_ID)
    print(f"Fetching unbucketed rows (days={args.days}"
          + (f", profile={args.profile}" if args.profile else "")
          + (f", limit={args.limit}" if args.limit else "") + ")...")
    rows = fetch_unbucketed_rows(bq, args.days, args.profile, args.limit)
    print(f"Found {len(rows)} unique URLs to classify.")
    if not rows:
        return 0

    gemini = get_gemini_client()

    classifications: dict[str, dict] = {}
    total_chunks = (len(rows) + CLASSIFY_CHUNK_SIZE - 1) // CLASSIFY_CHUNK_SIZE
    for chunk_start in range(0, len(rows), CLASSIFY_CHUNK_SIZE):
        chunk = rows[chunk_start:chunk_start + CLASSIFY_CHUNK_SIZE]
        chunk_idx = chunk_start // CLASSIFY_CHUNK_SIZE + 1
        exa_texts = {
            r["url"]: r["exa_text"] for r in chunk if r.get("exa_text")
        }
        articles = [{"url": r["url"], "title": r.get("title")} for r in chunk]
        result = classify_articles(
            articles, exa_texts=exa_texts, gemini_client=gemini
        )
        classifications.update(result)
        print(f"  chunk {chunk_idx}/{total_chunks}: classified {len(result)}/{len(chunk)}")

    bucket_counts = Counter(
        c.get("topic_bucket") for c in classifications.values()
    )
    print("\nClassification distribution:")
    for bucket, count in bucket_counts.most_common():
        print(f"  {bucket or '(null)':<14} {count}")

    if args.samples > 0:
        url_to_title = {r["url"]: (r.get("title") or "") for r in rows}
        urls_by_bucket: dict[str | None, list[str]] = defaultdict(list)
        for url, c in classifications.items():
            urls_by_bucket[c.get("topic_bucket")].append(url)

        print(f"\nSample classifications (up to {args.samples} per bucket):")
        for bucket, _ in bucket_counts.most_common():
            urls = urls_by_bucket.get(bucket, [])
            sample = random.sample(urls, min(args.samples, len(urls)))
            label = bucket or "null"
            print(f"  [{label}]")
            for u in sample:
                title = url_to_title.get(u, "")
                short = title[:140] + ("..." if len(title) > 140 else "")
                print(f"    - {short}")

    if args.dry_run:
        print("\n--dry-run: skipping write-back.")
        return 0

    merge_back(bq, classifications)
    return 0


if __name__ == "__main__":
    sys.exit(main())

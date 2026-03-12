"""Backfill media_contacts tables from existing article_log entries.

For each profile, fetches all article_log rows that have exa_text, runs
Gemini byline extraction in batches, then upserts into
media_contacts_{profile}.

Usage:
    python scripts/backfill_media_contacts.py
    python scripts/backfill_media_contacts.py --profile ai_news
    python scripts/backfill_media_contacts.py --dry-run
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from google.cloud import bigquery
from google import genai
from google.genai import types

from scripts.news_analytics import GEMINI_FLASH_MODEL, GEMINI_LOCATION

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "news-alerts-486922")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")

ALL_PROFILES = ["ai_news", "ai_companies", "ai_safety"]

MEDIA_CONTACTS_MERGE = """
MERGE `{project}.{dataset}.media_contacts_{profile}` AS T
USING (SELECT @author_name AS author_name, @publication AS publication,
              @article_url AS article_url, @article_title AS article_title,
              @now_ts AS now_ts) AS S
ON T.author_name = S.author_name
   AND COALESCE(T.publication, '') = COALESCE(S.publication, '')
WHEN MATCHED THEN
  UPDATE SET
    last_seen_at  = S.now_ts,
    article_count = T.article_count + 1,
    article_url   = S.article_url,
    article_title = S.article_title
WHEN NOT MATCHED THEN
  INSERT (author_name, publication, article_url, article_title,
          first_seen_at, last_seen_at, article_count)
  VALUES (S.author_name, S.publication, S.article_url, S.article_title,
          S.now_ts, S.now_ts, 1)
"""


def load_articles(bq: bigquery.Client, profile: str) -> list[dict]:
    sql = f"""
    SELECT url, title, domain, exa_text, discovered_at
    FROM `{PROJECT_ID}.{DATASET_ID}.article_log`
    WHERE profile = @profile
      AND exa_text IS NOT NULL
    ORDER BY discovered_at ASC
    """
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("profile", "STRING", profile),
    ])
    rows = []
    for r in bq.query(sql, job_config=job_config).result():
        rows.append({
            "url": r.url,
            "title": r.title,
            "domain": r.domain,
            "exa_text": r.exa_text,
            "discovered_at": r.discovered_at,
        })
    return rows


def extract_bylines(articles: list[dict], gemini: genai.Client) -> dict[str, dict]:
    """Returns {url: {author_name, publication}} for articles with a named author."""
    result: dict[str, dict] = {}
    CHUNK_SIZE = 30

    for chunk_start in range(0, len(articles), CHUNK_SIZE):
        chunk = articles[chunk_start:chunk_start + CHUNK_SIZE]
        items = []
        for i, a in enumerate(chunk):
            snippet = ((a.get("title") or "") + " " + (a.get("exa_text") or ""))[:1200].strip()
            items.append(f"{i + 1}. TITLE: {a.get('title', '')}\nSOURCE: {a.get('domain', '')}\nTEXT:\n{snippet}")

        prompt = (
            "Extract byline information from each article.\n\n"
            "For each article return:\n"
            "- author_name: full name of the byline author, or null if not found\n"
            "- publication: the publication name (e.g. 'The Verge', 'Reuters'), or null\n\n"
            "Only extract named human authors. Ignore wire service bylines like 'AP', "
            "'Reuters', 'The Canadian Press', 'Staff', 'Editorial Team', etc.\n\n"
            "Return a JSON array, one object per article:\n"
            '[{"index": 1, "author_name": "Jane Smith", "publication": "The Verge"}, '
            '{"index": 2, "author_name": null, "publication": "Reuters"}, ...]\n\n'
            "Articles:\n\n" + "\n\n---\n\n".join(items)
        )

        try:
            response = gemini.models.generate_content(
                model=GEMINI_FLASH_MODEL,
                contents=prompt,
                config=types.GenerateContentConfig(
                    max_output_tokens=2048,
                    temperature=0.0,
                    response_mime_type="application/json",
                    thinking_config=types.ThinkingConfig(thinking_budget=0),
                ),
            )
            for item in json.loads(response.text):
                idx = item.get("index", 0) - 1
                if 0 <= idx < len(chunk):
                    author_name = item.get("author_name")
                    if author_name:
                        result[chunk[idx]["url"]] = {
                            "author_name": author_name,
                            "publication": item.get("publication"),
                        }
        except Exception as exc:
            print(f"  Byline extraction error at chunk {chunk_start}: {exc}")

        done = min(chunk_start + CHUNK_SIZE, len(articles))
        print(f"  Processed {done}/{len(articles)} articles, {len(result)} bylines so far")

    return result


def upsert_contacts(
    bq: bigquery.Client,
    profile: str,
    articles: list[dict],
    bylines: dict[str, dict],
    dry_run: bool,
) -> int:
    """Dedup by (author_name, publication) then MERGE into media_contacts_{profile}."""
    # Build map keyed by (author_name, publication), keeping the most recent article
    # (articles are ordered ASC so later entries overwrite earlier ones —
    # MERGE will update last_seen_at on each subsequent call anyway).
    seen: dict[tuple, dict] = {}
    for a in articles:
        b = bylines.get(a["url"])
        if not b or not b.get("author_name"):
            continue
        key = (b["author_name"], b.get("publication") or "")
        seen[key] = {"article": a, "byline": b}

    if not seen:
        print(f"  [{profile}] No named bylines found.")
        return 0

    print(f"  [{profile}] {len(seen)} unique journalist/publication pairs")

    if dry_run:
        for (name, pub), entry in list(seen.items())[:10]:
            print(f"    {name} — {pub} — {entry['article']['url'][:60]}")
        if len(seen) > 10:
            print(f"    ... and {len(seen) - 10} more")
        return len(seen)

    sql = MEDIA_CONTACTS_MERGE.format(project=PROJECT_ID, dataset=DATASET_ID, profile=profile)
    inserted = 0
    for (author_name, _), entry in seen.items():
        a = entry["article"]
        b = entry["byline"]
        # Use discovered_at from the article as the timestamp so the table
        # reflects when we actually saw the journalist, not when we ran the backfill.
        ts = a["discovered_at"].isoformat() if hasattr(a["discovered_at"], "isoformat") else str(a["discovered_at"])
        job_config = bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("author_name", "STRING", author_name),
            bigquery.ScalarQueryParameter("publication", "STRING", b.get("publication")),
            bigquery.ScalarQueryParameter("article_url", "STRING", a["url"]),
            bigquery.ScalarQueryParameter("article_title", "STRING", a.get("title")),
            bigquery.ScalarQueryParameter("now_ts", "TIMESTAMP", ts),
        ])
        try:
            bq.query(sql, job_config=job_config).result()
            inserted += 1
        except Exception as exc:
            print(f"  MERGE error for '{author_name}': {exc}")

    return inserted


def main():
    parser = argparse.ArgumentParser(description="Backfill media_contacts from article_log")
    parser.add_argument("--profile", default=None, help="Single profile to backfill (default: all)")
    parser.add_argument("--dry-run", action="store_true", help="Extract bylines but don't write to BigQuery")
    args = parser.parse_args()

    profiles = [args.profile] if args.profile else ALL_PROFILES

    bq = bigquery.Client(project=PROJECT_ID)
    gemini = genai.Client(vertexai=True, project=PROJECT_ID, location=GEMINI_LOCATION)

    total = 0
    for profile in profiles:
        print(f"\n=== {profile} ===")
        articles = load_articles(bq, profile)
        print(f"  {len(articles)} articles with exa_text")
        if not articles:
            continue

        bylines = extract_bylines(articles, gemini)
        print(f"  {len(bylines)} articles had a named byline")

        n = upsert_contacts(bq, profile, articles, bylines, dry_run=args.dry_run)
        print(f"  {'Would upsert' if args.dry_run else 'Upserted'} {n} journalist records")
        total += n

    print(f"\nDone. Total records {'found' if args.dry_run else 'upserted'}: {total}")


if __name__ == "__main__":
    main()

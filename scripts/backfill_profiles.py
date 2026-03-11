"""Backfill entity-classified rows in article_log from existing ai_news articles.

For each entity-based profile (ai_companies, ai_safety), this script:
  1. Loads ai_news articles from article_log for the given window
  2. Skips URLs already classified for that profile
  3. Runs Gemini entity classification using existing title + exa_text
  4. Inserts new rows for articles that match a profile entity

This populates spike-detection baselines without re-querying GDELT or Exa.

Usage:
    python scripts/backfill_profiles.py                   # all entity profiles, 7 days
    python scripts/backfill_profiles.py --days 14
    python scripts/backfill_profiles.py --profile ai_companies
    python scripts/backfill_profiles.py --dry-run
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import sys
import tomllib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from google.cloud import bigquery
from google import genai
from google.genai import types

from scripts.news_analytics import GEMINI_FLASH_MODEL, GEMINI_LOCATION

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "news-alerts-486922")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")
_PROJECT_ROOT = Path(__file__).resolve().parent.parent


def load_entity_profiles() -> dict[str, dict]:
    """Load all profiles that have entities defined."""
    profiles = {}
    for path in sorted((_PROJECT_ROOT / "profiles").glob("*.toml")):
        with open(path, "rb") as f:
            config = tomllib.load(f)
        entities = config.get("entities", {})
        if entities:
            profiles[path.stem] = {
                "entities": entities,
                "topic": config.get("topic"),
                "keywords_file": config.get("keywords_file", ""),
            }
    return profiles


def load_ai_news_articles(
    bq: bigquery.Client,
    days: int,
) -> list[dict]:
    """Fetch ai_news articles from article_log for the given window."""
    window_start = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=days)
    sql = f"""
    SELECT keyword, url, title, domain, exa_text, discovered_at,
           published_at, source, srclc, v2_tone,
           v2_persons, v2_organizations, v2_themes, v2_locations
    FROM `{PROJECT_ID}.{DATASET_ID}.article_log`
    WHERE profile = 'ai_news'
      AND discovered_at >= @window_start
    ORDER BY discovered_at DESC
    """
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("window_start", "TIMESTAMP", window_start),
    ])
    rows = []
    for r in bq.query(sql, job_config=job_config).result():
        rows.append({
            "keyword": r.keyword,
            "url": r.url,
            "title": r.title,
            "domain": r.domain,
            "exa_text": r.exa_text,
            "discovered_at": r.discovered_at.isoformat(),
            "published_at": r.published_at.isoformat() if r.published_at else None,
            "source": r.source,
            "srclc": r.srclc,
            "v2_tone": r.v2_tone,
            "v2_persons": r.v2_persons,
            "v2_organizations": r.v2_organizations,
            "v2_themes": r.v2_themes,
            "v2_locations": r.v2_locations,
        })
    return rows


def get_existing_urls(bq: bigquery.Client, profile_name: str, days: int) -> set[str]:
    """Return URLs already in article_log for this profile."""
    window_start = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=days)
    sql = f"""
    SELECT DISTINCT url
    FROM `{PROJECT_ID}.{DATASET_ID}.article_log`
    WHERE profile = @profile_name
      AND discovered_at >= @window_start
    """
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("profile_name", "STRING", profile_name),
        bigquery.ScalarQueryParameter("window_start", "TIMESTAMP", window_start),
    ])
    return {r.url for r in bq.query(sql, job_config=job_config).result()}


def classify_entities(
    articles: list[dict],
    entities: dict[str, list[str]],
    gemini_client,
) -> dict[str, dict]:
    """Run Gemini entity classification on a batch of articles.

    Returns {url: {"primarily_about": str|None, "entities_mentioned": [str]}}
    """
    if not articles:
        return {}

    entity_names = list(entities.keys())
    entity_descriptions = "\n".join(
        f"- {name} (also referred to as: {', '.join(terms)})"
        for name, terms in entities.items()
    )

    result: dict[str, dict] = {}
    CHUNK_SIZE = 30

    for chunk_start in range(0, len(articles), CHUNK_SIZE):
        chunk = articles[chunk_start:chunk_start + CHUNK_SIZE]
        items = []
        for i, a in enumerate(chunk):
            text = a.get("exa_text") or ""
            snippet = ((a.get("title") or "") + " " + text)[:800].strip()
            items.append(f"{i + 1}. {snippet}")

        prompt = (
            "You are classifying news articles for an AI monitoring system.\n\n"
            f"Entities to track:\n{entity_descriptions}\n\n"
            "For each article determine:\n"
            "1. primarily_about: the ONE entity this article is primarily about, "
            f"or null if not primarily about any of these entities. "
            f"Must be one of: {entity_names}\n"
            "2. entities_mentioned: list of entities mentioned (even briefly). "
            f"Each must be one of: {entity_names}\n\n"
            "Return a JSON array, one entry per article:\n"
            '[{"index": 1, "primarily_about": "OpenAI", "entities_mentioned": ["OpenAI", "Anthropic"]}, '
            '{"index": 2, "primarily_about": null, "entities_mentioned": []}, ...]\n\n'
            "Articles:\n" + "\n".join(items)
        )

        try:
            response = gemini_client.models.generate_content(
                model=GEMINI_FLASH_MODEL,
                contents=prompt,
                config=types.GenerateContentConfig(
                    max_output_tokens=4096,
                    temperature=0.0,
                    response_mime_type="application/json",
                    thinking_config=types.ThinkingConfig(thinking_budget=0),
                ),
            )
            for item in json.loads(response.text):
                idx = item.get("index", 0) - 1
                if 0 <= idx < len(chunk):
                    url = chunk[idx]["url"]
                    primarily_about = item.get("primarily_about")
                    if primarily_about not in entity_names:
                        primarily_about = None
                    entities_mentioned = [
                        e for e in item.get("entities_mentioned", []) if e in entity_names
                    ]
                    result[url] = {
                        "primarily_about": primarily_about,
                        "entities_mentioned": entities_mentioned,
                    }
        except Exception as exc:
            print(f"  Classification error for chunk starting at {chunk_start}: {exc}")

    return result


def backfill_profile(
    bq: bigquery.Client,
    gemini_client,
    profile_name: str,
    profile_config: dict,
    source_articles: list[dict],
    dry_run: bool,
) -> int:
    """Classify and insert missing rows for one entity profile. Returns insert count."""
    entities = profile_config["entities"]
    topic = profile_config["topic"]

    existing = get_existing_urls(bq, profile_name, days=365)  # generous window to avoid re-inserting
    candidates = [a for a in source_articles if a["url"] not in existing]

    print(f"\n[{profile_name}] {len(source_articles)} source articles, "
          f"{len(existing)} already classified, {len(candidates)} to classify")

    if not candidates:
        print(f"[{profile_name}] Nothing to do.")
        return 0

    classifications = classify_entities(candidates, entities, gemini_client)

    matches = [
        a for a in candidates
        if classifications.get(a["url"], {}).get("primarily_about") is not None
    ]

    entity_counts: dict[str, int] = {}
    for a in matches:
        e = classifications[a["url"]]["primarily_about"]
        entity_counts[e] = entity_counts.get(e, 0) + 1

    print(f"[{profile_name}] {len(matches)} articles matched an entity: {entity_counts}")

    if dry_run:
        print(f"[{profile_name}] DRY RUN — skipping insert")
        return len(matches)

    if not matches:
        return 0

    table_ref = f"{PROJECT_ID}.{DATASET_ID}.article_log"
    rows = []
    for a in matches:
        c = classifications[a["url"]]
        rows.append({
            "discovered_at": a["discovered_at"],
            "keyword": a["keyword"],
            "published_at": a["published_at"],
            "title": a["title"],
            "url": a["url"],
            "domain": a["domain"],
            "source": "backfill",
            "srclc": a["srclc"],
            "exa_text": a["exa_text"],
            "profile": profile_name,
            "primarily_about": c["primarily_about"],
            "entities_mentioned": c["entities_mentioned"],
            "topic": topic,
            "v2_tone": a["v2_tone"],
            "v2_persons": a["v2_persons"],
            "v2_organizations": a["v2_organizations"],
            "v2_themes": a["v2_themes"],
            "v2_locations": a["v2_locations"],
        })

    # Insert in chunks to stay within streaming insert limits
    inserted = 0
    for i in range(0, len(rows), 500):
        chunk = rows[i:i + 500]
        errors = bq.insert_rows_json(table_ref, chunk)
        if errors:
            print(f"  Insert errors: {errors}")
        else:
            inserted += len(chunk)

    print(f"[{profile_name}] Inserted {inserted} rows")
    return inserted


def main():
    parser = argparse.ArgumentParser(description="Backfill entity profiles from existing ai_news articles")
    parser.add_argument("--days", type=int, default=7, help="How many days back to backfill (default: 7)")
    parser.add_argument("--profile", type=str, default=None, help="Specific profile to backfill (default: all entity profiles)")
    parser.add_argument("--dry-run", action="store_true", help="Classify but don't insert")
    args = parser.parse_args()

    bq = bigquery.Client(project=PROJECT_ID)
    gemini_client = genai.Client(vertexai=True, project=PROJECT_ID, location=GEMINI_LOCATION)

    all_profiles = load_entity_profiles()
    if args.profile:
        if args.profile not in all_profiles:
            print(f"Profile '{args.profile}' not found or has no entities. Available: {list(all_profiles)}")
            sys.exit(1)
        profiles_to_run = {args.profile: all_profiles[args.profile]}
    else:
        profiles_to_run = all_profiles

    print(f"Loading ai_news articles from last {args.days} days...")
    source_articles = load_ai_news_articles(bq, args.days)
    print(f"Found {len(source_articles)} ai_news articles")

    total_inserted = 0
    for profile_name, profile_config in profiles_to_run.items():
        total_inserted += backfill_profile(
            bq, gemini_client, profile_name, profile_config,
            source_articles, dry_run=args.dry_run,
        )

    print(f"\nDone. Total rows inserted: {total_inserted}")


if __name__ == "__main__":
    main()

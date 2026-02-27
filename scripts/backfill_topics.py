"""One-off: classify articles from the past N days into topics.

Usage:
    python scripts/backfill_topics.py          # past 7 days
    python scripts/backfill_topics.py --days 14
    python scripts/backfill_topics.py --dry-run
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from google.cloud import bigquery
from google import genai
from google.genai import types

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "news-alerts-486922")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")
TABLE = "article_log"
REGION = "us-central1"

SPIKE_TOPICS = ["ai safety", "ai governance", "ai regulation", "ai policy"]
_TOPIC_DEFINITIONS = {
    "ai safety": (
        "AI alignment, existential risk from AI, AI x-risk, making AI systems safe or aligned "
        "with human values, AI catastrophic risk, AI safety research"
    ),
    "ai governance": (
        "AI oversight frameworks, AI accountability, AI ethics policy, AI auditing, "
        "international AI governance bodies, responsible AI frameworks"
    ),
    "ai regulation": (
        "AI laws, AI legislation, AI acts (e.g. EU AI Act, AI Safety Institute), "
        "regulatory compliance for AI systems, government AI rulemaking"
    ),
    "ai policy": (
        "Government AI strategies, national AI plans, AI executive orders, "
        "public sector AI investment, AI geopolitics, AI diplomacy"
    ),
}

BATCH_SIZE = 20  # articles per Gemini call


def classify_batch(
    client: genai.Client,
    articles: list[dict],
    exa_texts: dict[str, str],
) -> dict[str, list[str]]:
    """Classify a batch of articles into topics. Returns {url: [topic, ...]}."""
    if not articles:
        return {}

    topic_defs = "\n".join(
        f"- {t}: {desc}" for t, desc in _TOPIC_DEFINITIONS.items()
    )
    items = []
    for i, a in enumerate(articles):
        text = exa_texts.get(a["url"], "")
        snippet = ((a.get("title") or "") + " " + text)[:600].strip()
        items.append(f"{i + 1}. {snippet}")

    prompt = (
        "Classify each news article snippet into zero or more of these topics.\n\n"
        f"Topics:\n{topic_defs}\n\n"
        "Return a JSON array, one entry per article:\n"
        '[{"index": 1, "topics": ["ai safety"]}, {"index": 2, "topics": []}, ...]\n\n'
        "Articles:\n" + "\n".join(items)
    )

    try:
        response = client.models.generate_content(
            model="gemini-2.5-pro",
            contents=prompt,
            config=types.GenerateContentConfig(
                max_output_tokens=4096,
                temperature=0.0,
                response_mime_type="application/json",
            ),
        )
        classifications = json.loads(response.text)
        result: dict[str, list[str]] = {}
        for item in classifications:
            idx = item.get("index", 0) - 1
            if 0 <= idx < len(articles):
                url = articles[idx]["url"]
                result[url] = [t for t in item.get("topics", []) if t in SPIKE_TOPICS]
        return result
    except Exception as exc:
        print(f"  Classification error: {exc}")
        return {}


def update_topics_chunk(
    bq: bigquery.Client,
    topics_by_url: dict[str, list[str]],
) -> int:
    """Update topics for a chunk of articles via a single MERGE statement."""
    if not topics_by_url:
        return 0

    rows = []
    for url, topics in topics_by_url.items():
        escaped = url.replace("\\", "\\\\").replace("'", "\\'")
        topics_sql = ", ".join(f"'{t}'" for t in topics)
        rows.append(f"STRUCT('{escaped}' AS url, [{topics_sql}] AS topics)")

    # Exclude rows still in the streaming buffer (BigQuery disallows DML on them).
    # Rows older than 3 hours are guaranteed to have flushed.
    sql = f"""
    MERGE `{PROJECT_ID}.{DATASET_ID}.{TABLE}` AS t
    USING (SELECT url, topics FROM UNNEST([{", ".join(rows)}])) AS s
    ON t.url = s.url
      AND t.discovered_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 HOUR)
    WHEN MATCHED THEN UPDATE SET topics = s.topics
    """
    bq.query(sql).result()
    return len(rows)


def main():
    parser = argparse.ArgumentParser(description="Backfill topics for article_log")
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    bq = bigquery.Client(project=PROJECT_ID)
    gemini = genai.Client(vertexai=True, project=PROJECT_ID, location=REGION)

    sql = f"""
    SELECT url, ANY_VALUE(title) AS title, ANY_VALUE(exa_text) AS exa_text
    FROM `{PROJECT_ID}.{DATASET_ID}.{TABLE}`
    WHERE discovered_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {args.days} DAY)
      AND ARRAY_LENGTH(topics) = 0
    GROUP BY url
    ORDER BY url
    """
    rows = list(bq.query(sql).result())
    print(f"Found {len(rows)} unclassified articles from the past {args.days} days")

    if not rows:
        print("Nothing to do.")
        return

    if args.dry_run:
        print("DRY RUN — will classify but not update BigQuery")

    # Classify in batches
    all_topics: dict[str, list[str]] = {}
    total_batches = (len(rows) + BATCH_SIZE - 1) // BATCH_SIZE
    for i in range(0, len(rows), BATCH_SIZE):
        batch_rows = rows[i : i + BATCH_SIZE]
        articles = [{"url": r.url, "title": r.title} for r in batch_rows]
        exa_texts = {r.url: r.exa_text or "" for r in batch_rows}

        result = classify_batch(gemini, articles, exa_texts)
        all_topics.update(result)

        n_classified = sum(1 for t in result.values() if t)
        print(
            f"  Batch {i // BATCH_SIZE + 1}/{total_batches}: "
            f"{n_classified}/{len(batch_rows)} articles got topics"
        )

    counts: dict[str, int] = {}
    for topics in all_topics.values():
        for t in topics:
            counts[t] = counts.get(t, 0) + 1
    print(f"\nTopic counts across all articles: {counts}")

    to_update = {url: topics for url, topics in all_topics.items() if topics}
    print(f"Articles with at least one topic: {len(to_update)}")

    if args.dry_run:
        print("DRY RUN — skipping BigQuery update")
        return

    urls = list(to_update.keys())
    total_updated = 0
    chunk_size = 200
    for i in range(0, len(urls), chunk_size):
        chunk = {u: to_update[u] for u in urls[i : i + chunk_size]}
        n = update_topics_chunk(bq, chunk)
        total_updated += n
        print(f"  Merged chunk {i // chunk_size + 1}: {n} distinct URLs updated")

    print(f"\nDone. Updated {total_updated} distinct URLs (all keyword rows updated).")


if __name__ == "__main__":
    main()

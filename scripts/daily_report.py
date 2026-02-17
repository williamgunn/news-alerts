"""Daily AI News Report Generator.

Queries GDELT GKG for rich structured data (entities, themes, locations, tone),
joins with Tranco rankings for quality filtering, pulls Exa full text from
article_log, and optionally generates a Gemini narrative summary.

Usage:
    python scripts/daily_report.py                       # today, defaults
    python scripts/daily_report.py --date 2026-02-10     # specific date
    python scripts/daily_report.py --skip-gemini         # structured only
    python scripts/daily_report.py --output report.txt   # save to file
"""

from __future__ import annotations

import argparse
import csv
import datetime
import html
import sys
from collections import Counter
from pathlib import Path
from urllib.parse import urlparse

# Allow importing shared config from project root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from blocked_domains import BLOCKED_DOMAINS, build_domain_filter_sql
from scripts import news_analytics
from scripts.news_analytics import batch_translate_titles
from scripts.slack_notify import post_slack_blocks
from scripts.battle_card import COMPETITOR_CONFIG

from exa_py import Exa
from google.cloud import bigquery, secretmanager
from google import genai
from google.genai import types

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
PROJECT_ID = "news-alerts-486922"
REGION = "us-central1"
DATASET_ID = "news_alerts"

# Curated domain rankings for top-article selection (lower = better).
_DOMAIN_RANKS_FILE = Path(__file__).resolve().parent.parent / "deduplicated_domains.csv"
CURATED_DOMAIN_RANKS: dict[str, int] = {}
if _DOMAIN_RANKS_FILE.exists():
    with open(_DOMAIN_RANKS_FILE) as f:
        for row in csv.DictReader(f):
            CURATED_DOMAIN_RANKS[row["domain"]] = int(row["rank"])

# BLOCKED_DOMAINS imported from blocked_domains.py

# ---------------------------------------------------------------------------
# SQL Templates
# ---------------------------------------------------------------------------

GDELT_DAILY_QUERY = """
WITH gdelt_raw AS (
  SELECT
    DATE,
    COALESCE(
      REGEXP_EXTRACT(Extras, r'<PAGE_TITLE>(.*?)</PAGE_TITLE>'),
      DocumentIdentifier
    ) AS title,
    DocumentIdentifier AS url,
    SourceCommonName AS source_name,
    V2Persons,
    V2Organizations,
    V2Locations,
    V2Themes,
    V2Tone,
    REGEXP_REPLACE(NET.HOST(DocumentIdentifier), r'^www\\.', '') AS domain
  FROM `gdelt-bq.gdeltv2.gkg_partitioned`
  WHERE _PARTITIONTIME = TIMESTAMP('{partition_date}')
    AND DATE >= {window_start_int}
    AND DATE < {window_end_int}
    AND (
      REGEXP_CONTAINS(REGEXP_EXTRACT(Extras, r'<PAGE_TITLE>(.*?)</PAGE_TITLE>'), r'(?i){keyword_regex}')
      OR REGEXP_CONTAINS(DocumentIdentifier, r'(?i){keyword_regex}')
      OR REGEXP_CONTAINS(V2Themes, r'{theme_regex}')
    )
    {domain_filter}
),
with_rank AS (
  SELECT
    g.*,
    COALESCE(t1.rank, t2.rank) AS tranco_rank
  FROM gdelt_raw g
  LEFT JOIN `{project}.{dataset}.tranco_top1m` t1
    ON t1.domain = g.domain
  LEFT JOIN `{project}.{dataset}.tranco_top1m` t2
    ON t2.domain = REGEXP_EXTRACT(g.domain, r'[^.]+\\.[^.]+$')
    AND t1.rank IS NULL
),
ranked AS (
  SELECT *
  FROM with_rank
  WHERE tranco_rank IS NOT NULL AND tranco_rank <= 1000
),
-- Deduplicate syndicated copies: cluster by normalized title,
-- prefer the URL from the original publisher over aggregators.
with_title_key AS (
  SELECT *,
    ARRAY_TO_STRING(
      ARRAY(
        SELECT SUBSTR(x, 1, 5) AS x FROM UNNEST(
          SPLIT(REGEXP_REPLACE(LOWER(title), r'[^a-z0-9 ]', ''), ' ')
        ) AS x
        WHERE x NOT IN ('the','a','an','and','or','of','to','in','on','with','by','is','at','it','for','from','new','what','you','need','know','here','are','was','were','has','have','had','be','been','this','that','these','those')
          AND LENGTH(x) > 1
        ORDER BY x LIMIT 6
      ),
      ' '
    ) AS title_key
  FROM ranked
),
deduped AS (
  SELECT *,
    ROW_NUMBER() OVER (
      PARTITION BY title_key
      ORDER BY
        -- 1) Prefer URL whose domain matches the source attribution
        CASE WHEN domain = REGEXP_REPLACE(source_name, r'^www\\.', '') THEN 0 ELSE 1 END ASC,
        -- 2) Deprioritize known aggregators
        CASE WHEN REGEXP_CONTAINS(domain, r'(^|\\.)(msn\\.com|yahoo\\.com|aol\\.com|news\\.google\\.com|netscape\\.com)$') THEN 1 ELSE 0 END ASC,
        -- 3) Prefer highest-ranked domain
        tranco_rank ASC
    ) AS dedup_rn
  FROM with_title_key
  WHERE title_key != ''
)
SELECT * EXCEPT(title_key, dedup_rn) FROM deduped
WHERE dedup_rn = 1
ORDER BY DATE DESC
"""

EXA_TEXT_QUERY = """
SELECT url, exa_text
FROM `{project}.{dataset}.article_log`
WHERE keyword = @keyword
  AND discovered_at >= TIMESTAMP('{day_start}')
  AND discovered_at < TIMESTAMP('{day_end}')
  AND exa_text IS NOT NULL
"""

# ---------------------------------------------------------------------------
# Gemini prompt
# ---------------------------------------------------------------------------

DAILY_REPORT_SYSTEM = """\
You are an expert senior news editor producing a daily intelligence briefing. \
Your audience is a professional who tracks AI news. Write a 3-5 sentence \
narrative summary of the day's AI news coverage.

Guidelines:
1. Lead with the single most significant story or development of the day.
2. Mention 2-3 additional noteworthy stories in decreasing order of importance.
3. Reference specific entities (companies, people, governments) when relevant.
4. Note any emerging trends or shifts in sentiment if apparent.
5. Be concise, factual, and avoid hedging language like "it appears" or "seemingly".
6. Do NOT use bullet points or lists — write flowing prose paragraphs.
7. IGNORE all stock-picking, investment advice, and "best stocks to buy" articles \
entirely — they are noise, not news. Focus on actual events, announcements, \
policy changes, and technological developments."""

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def get_secret(secret_id: str) -> str:
    """Fetch the latest version of a secret from Secret Manager."""
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{PROJECT_ID}/secrets/{secret_id}/versions/latest"
    response = client.access_secret_version(request={"name": name})
    return response.payload.data.decode("UTF-8")


def backfill_tier1_texts(
    articles: list[dict],
    exa_texts: dict,
    bq_client: bigquery.Client,
    keyword: str,
) -> None:
    """
    Identify Tier 1 articles (rank <= 1000) missing full text,
    fetch them from Exa, and persist to BigQuery.
    Updates exa_texts in-place.
    """
    # Identify missing Tier 1 articles
    missing_urls = []
    for a in articles:
        if (
            a.get("tranco_rank") is not None
            and a["tranco_rank"] <= 1000
            and a["url"] not in exa_texts
        ):
            missing_urls.append(a["url"])

    if not missing_urls:
        return

    print(f"  Backfilling text for {len(missing_urls)} Tier 1 articles...", file=sys.stderr)

    # Fetch from Exa
    try:
        exa_api_key = get_secret("exa_api_key")
        exa = Exa(exa_api_key)
        # Exa batch limit is often 100, chunk if necessary
        chunk_size = 50 
        new_texts = {}
        
        for i in range(0, len(missing_urls), chunk_size):
            chunk = missing_urls[i : i + chunk_size]
            try:
                response = exa.get_contents(chunk, text=True)
                for res in response.results:
                    if res.text:
                        new_texts[res.url] = res.text
            except Exception as e:
                print(f"    Exa batch error: {e}", file=sys.stderr)

    except Exception as e:
        print(f"  Failed to init Exa or fetch texts: {e}", file=sys.stderr)
        return

    if not new_texts:
        return

    # Update in-memory dict
    exa_texts.update(new_texts)

    # Persist to BigQuery (article_log)
    table_ref = f"{PROJECT_ID}.{DATASET_ID}.article_log"
    rows_to_insert = []
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()

    # We need to find the original article metadata for the log
    article_map = {a["url"]: a for a in articles}

    for url, text in new_texts.items():
        meta = article_map.get(url)
        if not meta:
            continue
            
        # Convert GDELT date integer (YYYYMMDDHHMMSS) to ISO format
        # or just use current time as discovered_at
        rows_to_insert.append({
            "discovered_at": now_iso,
            "keyword": keyword,
            "published_at": now_iso, # Approximation if not parsing GDELT date perfectly
            "title": meta["title"],
            "url": url,
            "source": "backfill_daily_report",
            "exa_text": text,
        })

    if rows_to_insert:
        errors = bq_client.insert_rows_json(table_ref, rows_to_insert)
        if errors:
            print(f"  BQ Insert Errors: {errors}", file=sys.stderr)
        else:
            print(f"  Persisted {len(rows_to_insert)} articles to BigQuery.", file=sys.stderr)


# ---------------------------------------------------------------------------
# V2 field parsers
# ---------------------------------------------------------------------------


def parse_v2_entities(raw: str | None) -> list[str]:
    """Parse V2Persons or V2Organizations.
    Format: NAME,CHAR_OFFSET;NAME2,CHAR_OFFSET2;..."""
    if not raw:
        return []
    entities = []
    for entry in raw.split(";"):
        entry = entry.strip()
        if not entry:
            continue
        parts = entry.rsplit(",", 1)
        if parts and parts[0].strip():
            entities.append(parts[0].strip())
    return entities


def parse_v2_locations(raw: str | None) -> list[str]:
    """Parse V2Locations.
    Format: TYPE#FULLNAME#CC#ADM1#ADM2#LAT#LON#FEATUREID#OFFSET;..."""
    if not raw:
        return []
    locations = []
    for entry in raw.split(";"):
        entry = entry.strip()
        if not entry:
            continue
        parts = entry.split("#")
        if len(parts) >= 2 and parts[1].strip():
            locations.append(parts[1].strip())
    return locations


def parse_v2_themes(raw: str | None) -> list[str]:
    """Parse V2Themes. Format: THEME,OFFSET;THEME2,OFFSET2;..."""
    if not raw:
        return []
    themes = []
    for entry in raw.split(";"):
        entry = entry.strip()
        if not entry:
            continue
        parts = entry.rsplit(",", 1)
        if parts:
            code = parts[0].strip()
            # Filter out very short/noisy codes
            if len(code) > 5:
                themes.append(code)
    return themes


def parse_v2_tone(raw: str | None) -> float | None:
    """Parse V2Tone. Format: tone,pos,neg,polarity,arf,sg_rf,wordcount
    Returns the overall tone score (first component)."""
    if not raw:
        return None
    try:
        return float(raw.split(",")[0])
    except (ValueError, IndexError):
        return None


# ---------------------------------------------------------------------------
# Data fetching
# ---------------------------------------------------------------------------


def fetch_daily_data(
    bq_client: bigquery.Client,
    keyword: str,
    report_date: datetime.date,
    gemini_client: genai.Client | None = None,
) -> dict:
    """Fetch GDELT articles and Exa texts for a keyword on a given date."""
    day_start = datetime.datetime.combine(
        report_date, datetime.time.min, tzinfo=datetime.timezone.utc
    )
    day_end = day_start + datetime.timedelta(days=1)
    partition_date = report_date.strftime("%Y-%m-%d")
    window_start_int = int(day_start.strftime("%Y%m%d%H%M%S"))
    window_end_int = int(day_end.strftime("%Y%m%d%H%M%S"))

    # Build blocked domain filter
    domain_filter = build_domain_filter_sql()

    # Keyword expansion
    keyword_lower = keyword.lower()
    if keyword_lower == "artificial intelligence":
        # Broaden search for AI synonyms, topical areas, and core labs
        # Removed: siri, google deepmind, meta ai
        # Added: llm, large language model, generative ai, frontier model, ai safety, ai risk, ai policy
        keyword_regex = r"\b(artificial intelligence|genai|agi|openai|anthropic|deepmind|mistral|chatgpt|gpt-4|gpt-5|gemini|claude|llama|copilot|llm|large language model|generative ai|frontier model|ai safety|ai risk|ai policy)\b"
        theme_regex = r"(COMPUTER_ARTIFICIAL_INTELLIGENCE|TECH_ARTIFICIAL_INTELLIGENCE)"
    else:
        # Default behavior: exact word match (safe regex)
        import re
        safe_kw = re.escape(keyword_lower)
        keyword_regex = f"\b{safe_kw}\b"
        # For custom keywords, themes are harder to guess, so we match V2Themes loosely
        theme_regex = safe_kw.upper().replace(" ", "_")

    # GDELT query with Tranco filter
    gdelt_sql = GDELT_DAILY_QUERY.format(
        partition_date=partition_date,
        window_start_int=window_start_int,
        window_end_int=window_end_int,
        keyword_regex=keyword_regex,
        theme_regex=theme_regex,
        domain_filter=domain_filter,
        project=PROJECT_ID,
        dataset=DATASET_ID,
    )
    articles = []
    print(f"  Running GDELT query for {partition_date}...", file=sys.stderr)
    query_job = bq_client.query(gdelt_sql)
    print(f"  Job ID: {query_job.job_id}", file=sys.stderr)
    
    for row in query_job.result():
        title = html.unescape(row.title) if row.title else None

        articles.append({
            "date_int": row.DATE,
            "title": title,
            "url": row.url,
            "source_name": row.source_name,
            "domain": row.domain,
            "tranco_rank": row.tranco_rank,
            "v2_persons": row.V2Persons,
            "v2_organizations": row.V2Organizations,
            "v2_locations": row.V2Locations,
            "v2_themes": row.V2Themes,
            "v2_tone": row.V2Tone,
        })

    # Batch-translate non-English titles (rank <= 5000) in one Gemini call
    if gemini_client and articles:
        translate_indices = [
            i for i, a in enumerate(articles)
            if a["title"] and a["tranco_rank"] is not None and a["tranco_rank"] <= 5000
        ]
        if translate_indices:
            titles_to_check = [articles[i]["title"] for i in translate_indices]
            print(f"  Translating {len(titles_to_check)} titles...", file=sys.stderr)
            translated = batch_translate_titles(gemini_client, titles_to_check)
            for j, idx in enumerate(translate_indices):
                articles[idx]["title"] = translated[j]

    # Exa texts from article_log
    exa_sql = EXA_TEXT_QUERY.format(
        project=PROJECT_ID,
        dataset=DATASET_ID,
        day_start=day_start.isoformat(),
        day_end=day_end.isoformat(),
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("keyword", "STRING", keyword)
        ]
    )
    exa_texts = {}
    for row in bq_client.query(exa_sql, job_config=job_config).result():
        exa_texts[row.url] = row.exa_text

    return {"articles": articles, "exa_texts": exa_texts}


# ---------------------------------------------------------------------------
# Aggregation
# ---------------------------------------------------------------------------


def aggregate_data(articles: list[dict]) -> dict:
    """Aggregate parsed GDELT data into structured summaries."""
    all_persons = Counter()
    all_orgs = Counter()
    all_themes = Counter()
    all_locations = Counter()
    all_sources = Counter()
    tones = []

    for article in articles:
        all_persons.update(parse_v2_entities(article["v2_persons"]))
        all_orgs.update(parse_v2_entities(article["v2_organizations"]))
        all_themes.update(parse_v2_themes(article["v2_themes"]))
        all_locations.update(parse_v2_locations(article["v2_locations"]))
        if article.get("domain"):
            all_sources[article["domain"]] += 1

        tone = parse_v2_tone(article["v2_tone"])
        if tone is not None:
            article["tone_score"] = tone
            tones.append(tone)

    avg_tone = sum(tones) / len(tones) if tones else 0.0
    articles_with_tone = [a for a in articles if "tone_score" in a]
    most_positive = (
        max(articles_with_tone, key=lambda a: a["tone_score"])
        if articles_with_tone
        else None
    )
    most_negative = (
        min(articles_with_tone, key=lambda a: a["tone_score"])
        if articles_with_tone
        else None
    )

    return {
        "top_persons": all_persons.most_common(10),
        "top_orgs": all_orgs.most_common(10),
        "top_themes": all_themes.most_common(10),
        "top_locations": all_locations.most_common(10),
        "top_sources": all_sources.most_common(10),
        "avg_tone": avg_tone,
        "most_positive": most_positive,
        "most_negative": most_negative,
        "total_articles": len(articles),
    }


# ---------------------------------------------------------------------------
# Gemini narrative
# ---------------------------------------------------------------------------


def generate_daily_narrative(
    client: genai.Client,
    keyword: str,
    aggregates: dict,
    exa_texts: dict,
    articles: list[dict],
) -> str:
    """Generate a 3-5 sentence narrative summary with Gemini."""
    context = f'KEYWORD: "{keyword}"\n'
    context += f"TOTAL ARTICLES: {aggregates['total_articles']}\n"
    context += f"AVERAGE TONE: {aggregates['avg_tone']:.1f}\n\n"

    context += "TOP ENTITIES:\n"
    if aggregates["top_persons"]:
        context += "  Persons: " + ", ".join(
            f"{name} ({c})" for name, c in aggregates["top_persons"][:5]
        ) + "\n"
    if aggregates["top_orgs"]:
        context += "  Organizations: " + ", ".join(
            f"{name} ({c})" for name, c in aggregates["top_orgs"][:5]
        ) + "\n"
    if aggregates["top_locations"]:
        context += "  Locations: " + ", ".join(
            f"{name} ({c})" for name, c in aggregates["top_locations"][:5]
        ) + "\n"
    context += "\n"

    # Full article texts (top by Tranco rank, up to 15)
    context += "FULL ARTICLE TEXTS:\n"
    ranked = sorted(articles, key=lambda a: a.get("tranco_rank", 999999))
    texts_included = 0
    for article in ranked:
        text = exa_texts.get(article["url"])
        if text and texts_included < 15:
            truncated = text[:2000] + "..." if len(text) > 2000 else text
            context += f"\n--- ARTICLE ---\n"
            context += f"TITLE: {article['title']}\n"
            context += f"SOURCE: {article['domain']}\n"
            context += f"TEXT:\n{truncated}\n"
            texts_included += 1

    if texts_included == 0:
        return "(No full-text articles available. Summary skipped to ensure accuracy.)"

    context += "\nWrite a 3-5 sentence narrative summary of today's AI news based ONLY on the provided texts."

    try:
        response = client.models.generate_content(
            model="gemini-2.5-pro",
            contents=[DAILY_REPORT_SYSTEM, context],
            config=types.GenerateContentConfig(
                max_output_tokens=2048,
                temperature=0.3,
            ),
        )
        return response.text.strip()
    except Exception as exc:
        return f"Error generating narrative: {exc}"


# ---------------------------------------------------------------------------
# Report formatting
# ---------------------------------------------------------------------------


def format_report(
    report_date: datetime.date,
    keyword: str,
    aggregates: dict,
    narrative: str,
    articles: list[dict],
) -> str:
    """Format the final report as a human-readable string."""
    lines = []
    lines.append(f"=== DAILY AI NEWS REPORT -- {report_date.isoformat()} ===")
    lines.append(
        f"Keyword: {keyword} | Articles: {aggregates['total_articles']}"
    )
    lines.append("")

    # Narrative
    lines.append("NARRATIVE SUMMARY")
    lines.append(narrative)
    lines.append("")

    # Top entities
    lines.append("TOP ENTITIES")
    if aggregates["top_persons"]:
        lines.append(
            "  Persons: "
            + ", ".join(
                f"{name} ({c})" for name, c in aggregates["top_persons"]
            )
        )
    if aggregates["top_orgs"]:
        lines.append(
            "  Organizations: "
            + ", ".join(
                f"{name} ({c})" for name, c in aggregates["top_orgs"]
            )
        )
    lines.append("")

    # Top themes
    lines.append("TOP THEMES")
    if aggregates["top_themes"]:
        for code, count in aggregates["top_themes"]:
            lines.append(f"  {code} ({count})")
    lines.append("")

    # Top locations
    lines.append("TOP LOCATIONS")
    if aggregates["top_locations"]:
        lines.append(
            "  "
            + ", ".join(
                f"{name} ({c})" for name, c in aggregates["top_locations"]
            )
        )
    lines.append("")

    # Tone
    lines.append("TONE")
    avg = aggregates["avg_tone"]
    if avg > 1:
        label = "positive"
    elif avg < -1:
        label = "negative"
    elif avg < 0:
        label = "slightly negative"
    else:
        label = "slightly positive"
    lines.append(f"  Average: {avg:.1f} ({label})")
    if aggregates["most_positive"]:
        mp = aggregates["most_positive"]
        lines.append(
            f"  Most positive: {mp['title']} (+{mp['tone_score']:.1f})"
        )
    if aggregates["most_negative"]:
        mn = aggregates["most_negative"]
        lines.append(
            f"  Most negative: {mn['title']} ({mn['tone_score']:.1f})"
        )
    lines.append("")

    # Top sources
    lines.append("TOP SOURCES (by article count)")
    if aggregates["top_sources"]:
        lines.append(
            "  "
            + ", ".join(
                f"{name} ({c})" for name, c in aggregates["top_sources"]
            )
        )
    lines.append("")

    # Top articles (by curated domain rank, falling back to Tranco)
    lines.append("TOP ARTICLES")
    curated = [a for a in articles if a.get("domain") in CURATED_DOMAIN_RANKS]
    ranked = sorted(curated, key=lambda a: CURATED_DOMAIN_RANKS.get(a["domain"], 999))
    for i, article in enumerate(ranked[:10], 1):
        tone_str = (
            f"{article['tone_score']:+.1f}"
            if "tone_score" in article
            else "N/A"
        )
        lines.append(
            f"  {i}. {article['title']} -- {article['domain']} "
            f"-- tone: {tone_str}"
        )
        lines.append(f"     {article['url']}")
    lines.append("")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------


def main():
    parser = argparse.ArgumentParser(
        description="Generate a daily AI news report"
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Report date in YYYY-MM-DD (default: today UTC)",
    )
    parser.add_argument(
        "--keywords",
        type=str,
        default="artificial intelligence",
        help="Comma-separated keywords (default: 'artificial intelligence')",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help="Output file path (default: stdout)",
    )
    parser.add_argument(
        "--skip-gemini",
        action="store_true",
        help="Skip Gemini narrative generation",
    )
    args = parser.parse_args()

    if args.date:
        report_date = datetime.date.fromisoformat(args.date)
    else:
        report_date = datetime.datetime.now(datetime.timezone.utc).date()

    keywords = [k.strip() for k in args.keywords.split(",") if k.strip()]

    # Init clients
    bq_client = bigquery.Client(project=PROJECT_ID)
    gemini_client = None
    if not args.skip_gemini:
        gemini_client = genai.Client(vertexai=True, project=PROJECT_ID, location=REGION)

    full_report = ""
    for keyword in keywords:
        print(f"Processing keyword: {keyword}...", file=sys.stderr)

        data = fetch_daily_data(bq_client, keyword, report_date, gemini_client)
        articles = data["articles"]
        exa_texts = data["exa_texts"]

        if not articles:
            print(
                f"  No articles found for '{keyword}' on {report_date}",
                file=sys.stderr,
            )
            continue

        print(
            f"  Found {len(articles)} articles "
            f"({len(exa_texts)} with full text)",
            file=sys.stderr,
        )

        # Backfill missing Tier 1 texts
        backfill_tier1_texts(articles, exa_texts, bq_client, keyword)

        aggregates = aggregate_data(articles)

        if args.skip_gemini:
            narrative = "(Gemini narrative skipped)"
        else:
            print("  Generating Gemini narrative...", file=sys.stderr)
            narrative = generate_daily_narrative(
                gemini_client, keyword, aggregates, exa_texts, articles
            )

        report = format_report(
            report_date, keyword, aggregates, narrative, articles
        )
        full_report += report + "\n"

        # Entity metrics (share of voice, tier 1 counts)
        print("  Fetching entity metrics...", file=sys.stderr)
        entity_df = news_analytics.get_entity_metrics(bq_client, COMPETITOR_CONFIG, days=1)
        if not entity_df.empty:
            entity_df = news_analytics.calculate_share_of_voice(entity_df)

        # Send Slack notification
        print("  Sending Slack notification...", file=sys.stderr)
        send_daily_report_slack(
            report_date, keyword, aggregates, narrative, articles, entity_df
        )

    if args.output:
        with open(args.output, "w") as f:
            f.write(full_report)
        print(f"Report saved to {args.output}", file=sys.stderr)
    else:
        print(full_report)


def send_daily_report_slack(
    report_date: datetime.date,
    keyword: str,
    aggregates: dict,
    narrative: str,
    articles: list[dict],
    entity_df=None,
) -> None:
    """Post a rich daily report to Slack."""
    # Tone label
    avg = aggregates["avg_tone"]
    if avg > 1:
        tone_label = f"+{avg:.1f} (positive)"
    elif avg < -1:
        tone_label = f"{avg:.1f} (negative)"
    else:
        tone_label = f"{avg:.1f} (neutral)"

    blocks = [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": f":newspaper: Daily AI News — {report_date.isoformat()}",
            },
        },
        {
            "type": "section",
            "text": {"type": "mrkdwn", "text": narrative},
        },
        {
            "type": "section",
            "fields": [
                {"type": "mrkdwn", "text": f"*Articles:* {aggregates['total_articles']}"},
                {"type": "mrkdwn", "text": f"*Avg Tone:* {tone_label}"},
            ],
        },
    ]

    # Entity share-of-voice breakdown (from battle card query)
    if entity_df is not None and not entity_df.empty:
        blocks.append({"type": "divider"})
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": ":bar_chart: *Share of Voice*"},
        })
        for _, row in entity_df.iterrows():
            entity = row["entity"]
            count = row.get("article_count", 0)
            tier1 = row.get("tier1_count", 0)
            sov = row.get("share_of_voice", 0)
            tone = row.get("avg_tone", 0)
            blocks.append({
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*{entity}*\n{count} articles ({tier1} Tier 1)"},
                    {"type": "mrkdwn", "text": f"*SoV:* {sov:.1f}%  |  *Tone:* {tone:+.1f}"},
                ],
            })

    # Top people
    if aggregates["top_persons"]:
        names = ", ".join(f"{name} ({c})" for name, c in aggregates["top_persons"][:5])
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": f":bust_in_silhouette: *Top People:* {names}"},
        })

    # Top articles (curated domains only, ranked by curated rank)
    curated = [a for a in articles if a.get("domain") in CURATED_DOMAIN_RANKS]
    top5 = sorted(curated, key=lambda a: CURATED_DOMAIN_RANKS.get(a["domain"], 999))[:5]
    if top5:
        links = "\n".join(
            f"• <{a['url']}|{a['title']}> — {a.get('domain', '')}"
            for a in top5 if a.get("title")
        )
        blocks.append({"type": "divider"})
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": f"*Top Stories*\n{links}"},
        })

    blocks.append({
        "type": "context",
        "elements": [{"type": "mrkdwn", "text": "Powered by News Alert Bot"}],
    })

    post_slack_blocks(blocks)


if __name__ == "__main__":
    main()

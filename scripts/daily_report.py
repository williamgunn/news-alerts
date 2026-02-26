"""Daily AI News Report Generator.

Reads pre-ingested articles from article_log (populated every 15 min by the
Cloud Function), ranks by curated domain list, generates a Gemini narrative,
and posts to Slack.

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
import os
import sys
import tomllib
from collections import Counter
from pathlib import Path

# Allow importing shared config from project root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from scripts import news_analytics
from scripts.news_analytics import CURATED_DOMAIN_RANKS
from scripts.slack_notify import post_slack_blocks

from google.cloud import bigquery
from google import genai
from google.genai import types

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "news-alerts-486922")
REGION = os.environ.get("GCP_REGION", "us-central1")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")

# ---------------------------------------------------------------------------
# Profile helpers
# ---------------------------------------------------------------------------

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
PROFILES_DIR = _PROJECT_ROOT / "profiles"


def load_profile(name: str) -> tuple[list[str], dict]:
    """Load a report profile by name.

    Returns:
        keywords: list of keyword strings to query from article_log
        entity_config: dict mapping display name -> list of search terms,
                       ready to pass to news_analytics.get_entity_metrics()
    """
    path = PROFILES_DIR / f"{name}.toml"
    if not path.exists():
        available = [p.stem for p in PROFILES_DIR.glob("*.toml")]
        raise FileNotFoundError(
            f"Profile '{name}' not found. Available profiles: {', '.join(sorted(available))}"
        )
    with open(path, "rb") as f:
        config = tomllib.load(f)

    keywords_file = _PROJECT_ROOT / config["keywords_file"]
    if not keywords_file.exists():
        raise FileNotFoundError(f"keywords_file '{keywords_file}' referenced in profile '{name}' not found.")
    keywords = [
        line.strip()
        for line in keywords_file.read_text().splitlines()
        if line.strip() and not line.startswith("#")
    ]
    if not keywords:
        raise ValueError(f"keywords_file '{keywords_file}' is empty.")

    entity_config: dict[str, list[str]] = config.get("entities", {})

    return keywords, entity_config


# ---------------------------------------------------------------------------
# SQL
# ---------------------------------------------------------------------------

ARTICLE_LOG_QUERY = """
SELECT
  title, url, domain, srclc, exa_text,
  v2_tone, v2_persons, v2_organizations, v2_themes, v2_locations,
  discovered_at
FROM `{project}.{dataset}.article_log`
WHERE keyword = @keyword
  AND discovered_at >= @day_start
  AND discovered_at < @day_end
ORDER BY discovered_at DESC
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
            if len(code) > 5:
                themes.append(code)
    return themes


def parse_v2_tone(raw: str | None) -> float | None:
    """Parse V2Tone. Returns the overall tone score (first component)."""
    if not raw:
        return None
    try:
        return float(raw.split(",")[0])
    except (ValueError, IndexError):
        return None


# ---------------------------------------------------------------------------
# Data fetching
# ---------------------------------------------------------------------------

def load_articles_from_log(
    bq_client: bigquery.Client,
    keyword: str,
    report_date: datetime.date,
) -> list[dict]:
    """Load articles for a given date from article_log."""
    day_start = datetime.datetime.combine(
        report_date, datetime.time.min, tzinfo=datetime.timezone.utc
    )
    day_end = day_start + datetime.timedelta(days=1)

    sql = ARTICLE_LOG_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("keyword", "STRING", keyword),
            bigquery.ScalarQueryParameter("day_start", "TIMESTAMP", day_start),
            bigquery.ScalarQueryParameter("day_end", "TIMESTAMP", day_end),
        ]
    )

    print(f"  Loading articles from article_log for {report_date}...", file=sys.stderr)
    articles = []
    for row in bq_client.query(sql, job_config=job_config).result():
        title = html.unescape(row.title) if row.title else None
        articles.append({
            "title": title,
            "url": row.url,
            "domain": row.domain,
            "srclc": row.srclc,
            "exa_text": row.exa_text,
            "v2_tone": row.v2_tone,
            "v2_persons": row.v2_persons,
            "v2_organizations": row.v2_organizations,
            "v2_themes": row.v2_themes,
            "v2_locations": row.v2_locations,
        })

    return articles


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
        all_persons.update(parse_v2_entities(article.get("v2_persons")))
        all_orgs.update(parse_v2_entities(article.get("v2_organizations")))
        all_themes.update(parse_v2_themes(article.get("v2_themes")))
        all_locations.update(parse_v2_locations(article.get("v2_locations")))
        if article.get("domain"):
            all_sources[article["domain"]] += 1

        tone = parse_v2_tone(article.get("v2_tone"))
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
    articles: list[dict],
) -> str:
    """Generate a 3-5 sentence narrative summary with Gemini.
    Articles should be pre-sorted by curated domain rank."""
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

    # Full article texts (top 15 by curated rank, with exa_text)
    context += "FULL ARTICLE TEXTS:\n"
    texts_included = 0
    for article in articles:
        if texts_included >= 15:
            break
        text = article.get("exa_text")
        if text:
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
                max_output_tokens=16384,
                temperature=0.3,
            ),
        )
        # Warn if the model hit the token limit (thinking tokens count against budget)
        candidate = response.candidates[0] if response.candidates else None
        if candidate and str(candidate.finish_reason) in ("MAX_TOKENS", "FinishReason.MAX_TOKENS"):
            print(
                "WARNING: Gemini hit max_output_tokens — narrative may be truncated. "
                f"Usage: {response.usage_metadata}",
                file=sys.stderr,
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
    """Format the daily report as a Signal-pasteable message.
    Articles should be pre-sorted by curated domain rank."""
    lines = []

    lines.append(f"📰 *Daily AI News — {report_date.isoformat()}*")
    lines.append(f"{keyword}  |  {aggregates['total_articles']} articles")
    lines.append("")

    lines.append(narrative)
    lines.append("")

    # Top stories
    top = [a for a in articles[:7] if a.get("title") and a.get("url")]
    if top:
        lines.append("*Top Stories*")
        for i, a in enumerate(top, 1):
            lines.append(f"{i}. {a['title']} — {a.get('domain', '')}")
            lines.append(f"   {a['url']}")
        lines.append("")

    # People & orgs
    if aggregates["top_persons"]:
        names = ", ".join(f"{n} ({c})" for n, c in aggregates["top_persons"][:5])
        lines.append(f"*People:* {names}")
    if aggregates["top_orgs"]:
        orgs = ", ".join(f"{n} ({c})" for n, c in aggregates["top_orgs"][:5])
        lines.append(f"*Organizations:* {orgs}")

    # Tone
    avg = aggregates["avg_tone"]
    if avg > 1:
        tone_label = "positive"
    elif avg < -1:
        tone_label = "negative"
    elif avg < 0:
        tone_label = "slightly negative"
    else:
        tone_label = "slightly positive"
    lines.append(f"*Tone:* {avg:+.1f} ({tone_label})")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Slack notification
# ---------------------------------------------------------------------------

def send_daily_report_slack(
    report_date: datetime.date,
    keyword: str,
    aggregates: dict,
    narrative: str,
    articles: list[dict],
    entity_df=None,
) -> None:
    """Post a rich daily report to Slack.
    Articles should be pre-sorted by curated domain rank."""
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

    # Entity share-of-voice breakdown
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

    # Top articles
    top5 = [a for a in articles[:5] if a.get("title")]
    if top5:
        links = "\n".join(
            f"• <{a['url']}|{a['title']}> — {a.get('domain', '')}"
            for a in top5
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


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _rank_articles(articles: list[dict]) -> list[dict]:
    """Sort articles by curated domain rank. Articles from non-curated
    domains go to the end."""
    return sorted(
        articles,
        key=lambda a: CURATED_DOMAIN_RANKS.get(a.get("domain", ""), 9999),
    )


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Generate a daily AI news report"
    )
    parser.add_argument(
        "--profile",
        type=str,
        default="competitors",
        help="Report profile name (default: 'competitors'). Loads keywords and "
             "entity config from profiles/<name>.toml.",
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Report date in YYYY-MM-DD (default: today UTC)",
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

    keywords, entity_config = load_profile(args.profile)
    print(f"Profile: {args.profile} | Keywords: {keywords}", file=sys.stderr)

    bq_client = bigquery.Client(project=PROJECT_ID)
    gemini_client = None
    if not args.skip_gemini:
        gemini_client = genai.Client(vertexai=True, project=PROJECT_ID, location=REGION)

    # Collect and deduplicate articles across all keywords
    seen_urls: set[str] = set()
    all_articles: list[dict] = []
    for keyword in keywords:
        print(f"  Loading articles for '{keyword}'...", file=sys.stderr)
        for a in load_articles_from_log(bq_client, keyword, report_date):
            if a["url"] not in seen_urls:
                seen_urls.add(a["url"])
                all_articles.append(a)

    if not all_articles:
        print(f"No articles found for profile '{args.profile}' on {report_date}", file=sys.stderr)
        return

    with_text = sum(1 for a in all_articles if a.get("exa_text"))
    print(
        f"Found {len(all_articles)} unique articles ({with_text} with full text)",
        file=sys.stderr,
    )

    ranked_articles = _rank_articles(all_articles)
    aggregates = aggregate_data(all_articles)

    if args.skip_gemini:
        narrative = "(Gemini narrative skipped)"
    else:
        print("  Generating Gemini narrative...", file=sys.stderr)
        narrative = generate_daily_narrative(
            gemini_client, args.profile, aggregates, ranked_articles
        )

    report = format_report(report_date, args.profile, aggregates, narrative, ranked_articles)

    # Entity metrics (share of voice, tier 1 counts) using profile entity config
    print("  Fetching entity metrics...", file=sys.stderr)
    entity_df = news_analytics.get_entity_metrics(bq_client, entity_config, days=1)
    if not entity_df.empty:
        entity_df = news_analytics.calculate_share_of_voice(entity_df)

    # Send one Slack notification for the whole profile
    print("  Sending Slack notification...", file=sys.stderr)
    send_daily_report_slack(
        report_date, args.profile, aggregates, narrative, ranked_articles, entity_df
    )

    if args.output:
        with open(args.output, "w") as f:
            f.write(report)
        print(f"Report saved to {args.output}", file=sys.stderr)
    else:
        print(report)


def run_cloud_report():
    """Entry point for Cloud Function invocation (no CLI args).
    Reports on today's articles for the competitors profile."""
    report_date = datetime.datetime.now(datetime.timezone.utc).date()
    profile_name = "competitors"

    bq_client = bigquery.Client(project=PROJECT_ID)
    gemini_client = genai.Client(vertexai=True, project=PROJECT_ID, location=REGION)

    keywords, entity_config = load_profile(profile_name)

    # Collect and deduplicate articles across all keywords
    seen_urls: set[str] = set()
    all_articles: list[dict] = []
    for keyword in keywords:
        for a in load_articles_from_log(bq_client, keyword, report_date):
            if a["url"] not in seen_urls:
                seen_urls.add(a["url"])
                all_articles.append(a)

    if not all_articles:
        print(f"No articles found for profile '{profile_name}' on {report_date}")
        return

    ranked_articles = _rank_articles(all_articles)
    aggregates = aggregate_data(all_articles)

    print(f"Generating daily report: {len(all_articles)} unique articles, "
          f"{sum(1 for a in all_articles if a.get('exa_text'))} with text")

    narrative = generate_daily_narrative(
        gemini_client, profile_name, aggregates, ranked_articles
    )

    entity_df = news_analytics.get_entity_metrics(bq_client, entity_config, days=1)
    if not entity_df.empty:
        entity_df = news_analytics.calculate_share_of_voice(entity_df)

    send_daily_report_slack(
        report_date, profile_name, aggregates, narrative, ranked_articles, entity_df
    )
    print("Daily report sent to Slack.")


if __name__ == "__main__":
    main()

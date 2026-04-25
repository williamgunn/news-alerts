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
from scripts.news_analytics import CURATED_DOMAIN_RANKS, GEMINI_PRO_MODEL, GEMINI_FLASH_MODEL, GEMINI_LOCATION
from scripts.postmark import send_email as postmark_send_email
from scripts.slack_notify import get_webhook_url, post_slack_blocks

from google.cloud import bigquery
from google import genai
from google.genai import types

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
REGION = os.environ.get("GCP_REGION", "us-central1")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")

# ---------------------------------------------------------------------------
# Profile helpers
# ---------------------------------------------------------------------------

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
PROFILES_DIR = _PROJECT_ROOT / "profiles"


def load_profile(name: str) -> tuple[list[str], dict, list[str], str | None, list[str]]:
    """Load a report profile by name.

    Returns:
        keywords: list of keyword strings (from keywords_file)
        entity_config: dict mapping display name -> list of search terms
        email_recipients: list of email addresses
        slack_report_webhook_secret: secret name for Slack webhook
        supplemental_feeds: list of RSS/Atom feed URLs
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

    # Email recipients: prefer Secret Manager (email_recipients_secret field)
    # so addresses never land in git.  Fall back to the inline list for
    # backwards compat / local testing.
    email_recipients: list[str] = config.get("email_recipients", [])
    email_secret_name = config.get("email_recipients_secret")
    if email_secret_name and not email_recipients:
        try:
            from scripts.slack_notify import get_webhook_url  # reuse SM helper
            raw = get_webhook_url(email_secret_name)
            email_recipients = [addr.strip() for addr in raw.split(",") if addr.strip()]
        except Exception as exc:
            print(f"WARNING: could not resolve email_recipients_secret '{email_secret_name}': {exc}")

    slack_report_webhook_secret: str | None = config.get("slack_report_webhook_secret", "slack_webhook_url")
    supplemental_feeds: list[str] = config.get("supplemental_feeds", [])

    return keywords, entity_config, email_recipients, slack_report_webhook_secret, supplemental_feeds


# ---------------------------------------------------------------------------
# SQL
# ---------------------------------------------------------------------------

ARTICLE_LOG_QUERY = """
SELECT
  title, url, domain, srclc, exa_text,
  v2_tone, v2_persons, v2_organizations, v2_themes, v2_locations,
  discovered_at
FROM `{project}.{dataset}.article_log`
WHERE profile = @profile_name
  AND discovered_at >= @day_start
  AND discovered_at < @day_end
  AND source != 'rss_feed'
  {entity_filter_clause}
ORDER BY discovered_at DESC
"""

DAILY_STATS_QUERY = """
SELECT
  DATE(discovered_at) AS day,
  COUNT(DISTINCT url) AS article_count,
  AVG(SAFE_CAST(SPLIT(v2_tone, ',')[OFFSET(0)] AS FLOAT64)) AS avg_tone
FROM `{project}.{dataset}.article_log`
WHERE profile = @profile_name
  AND discovered_at >= @week_start
  AND discovered_at < @day_end
  AND source != 'rss_feed'
  {entity_filter_clause}
GROUP BY day
ORDER BY day
"""

# ---------------------------------------------------------------------------
# Gemini prompt
# ---------------------------------------------------------------------------

DAILY_REPORT_SYSTEM = """\
### Role
You are an expert senior news editor producing a daily intelligence briefing.

### Task
Write a 3-5 sentence narrative summary of the day's AI news coverage for your \
audience: a professional who tracks AI news.

### Instructions
1. Lead with the single most significant story or development of the day.
2. Mention 2-3 additional noteworthy stories in decreasing order of importance.
3. Reference specific entities (companies, people, governments) when relevant.
4. Note any emerging trends or shifts in sentiment if apparent.

### Constraints
1. The summary must be a single, flowing prose paragraph of 3-5 sentences.
2. Be concise, factual, and avoid hedging language like "it appears", \
"reportedly", or "seemingly".
3. Do NOT use bullet points or lists.
4. IGNORE all stock-picking, investment advice, and "best stocks to buy" articles \
entirely. Focus only on actual events, announcements, policy changes, and \
technological developments.
5. IGNORE articles that aren't actually about AI even if they mention an AI-related \
word (e.g. a celebrity tribute that mentions Jean-Claude Van Damme is not AI news).

### Example

EXAMPLE INPUT:
KEYWORD: "ai_news"
TOTAL ARTICLES: 80
AVERAGE TONE: -1.2

TOP ENTITIES:
  Persons: Sam Altman (8), Mustafa Suleyman (5), Fidji Simo (4)
  Organizations: OpenAI (32), Microsoft (24), Anthropic (18), White House (9)

FULL ARTICLE TEXTS:

--- ARTICLE ---
TITLE: Trump admin unveils national AI policy framework to limit state power
SOURCE: cnbc.com
TEXT: The White House proposed a sweeping framework establishing uniform federal \
AI guardrails and preempting state-level regulations.

--- ARTICLE ---
TITLE: OpenAI is planning a desktop 'superapp'
SOURCE: theverge.com
TEXT: OpenAI is developing a desktop application that merges ChatGPT, the Codex \
coding tool, and the Atlas browser into a single interface, led by Fidji Simo.

--- ARTICLE ---
TITLE: Microsoft rolls back some of its Copilot AI bloat on Windows
SOURCE: techcrunch.com
TEXT: Microsoft is removing Copilot entry points from several Windows 11 \
applications after user pushback against AI bloat.

--- ARTICLE ---
TITLE: Anthropic: Who's most optimistic about AI — and who isn't
SOURCE: cnbc.com
TEXT: A global Anthropic survey of 81,000 users found significant optimism in \
emerging markets contrasting with acute job displacement fears among Western \
professionals.

--- ARTICLE ---
TITLE: Chuck Norris dead at 86; Stallone and Van Damme lead celebrity tributes
SOURCE: foxnews.com
TEXT: Action film legends paid tribute following the death of Chuck Norris.

EXAMPLE OUTPUT:
The Trump administration has introduced a national AI policy framework aimed at \
establishing uniform federal guardrails and preempting a patchwork of state-level \
regulations. To streamline its own ecosystem, OpenAI is developing a desktop \
"superapp" that merges ChatGPT, the Codex coding tool, and the Atlas browser into \
a single interface under the leadership of Fidji Simo. This move toward \
consolidation is mirrored by a strategic retreat at Microsoft, which is removing \
Copilot entry points from several Windows 11 applications to address growing user \
pushback against "AI bloat." Meanwhile, a global survey of 81,000 users by \
Anthropic highlights a deepening sentiment divide, as significant optimism \
regarding economic gains in emerging markets contrasts with acute job displacement \
fears among Western professionals."""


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
    profile_name: str,
    report_date: datetime.date,
    entity_filter: bool = False,
) -> list[dict]:
    """Load articles for a given date from article_log.

    profile_name: filters by the profile column.
    entity_filter: if True, adds AND primarily_about IS NOT NULL to exclude
                   articles not classified as primarily about a tracked entity.
    """
    day_start = datetime.datetime.combine(
        report_date, datetime.time.min, tzinfo=datetime.timezone.utc
    )
    day_end = day_start + datetime.timedelta(days=1)

    entity_filter_clause = "AND primarily_about IS NOT NULL" if entity_filter else ""
    sql = ARTICLE_LOG_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID,
        entity_filter_clause=entity_filter_clause,
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("profile_name", "STRING", profile_name),
            bigquery.ScalarQueryParameter("day_start", "TIMESTAMP", day_start),
            bigquery.ScalarQueryParameter("day_end", "TIMESTAMP", day_end),
        ]
    )

    print(f"  Loading articles from article_log for {report_date} [{profile_name}]...", file=sys.stderr)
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
            "discovered_at": row.discovered_at,
        })

    return articles


def load_feed_articles_from_log(
    bq_client: bigquery.Client,
    profile_name: str,
    report_date: datetime.date,
) -> list[dict]:
    """Load RSS feed articles ingested today for this profile."""
    day_start = datetime.datetime.combine(report_date, datetime.time.min, tzinfo=datetime.timezone.utc)
    day_end = day_start + datetime.timedelta(days=1)
    sql = """
    SELECT title, url, domain, exa_text, published_at
    FROM `{project}.{dataset}.article_log`
    WHERE profile = @profile_name
      AND source = 'rss_feed'
      AND discovered_at >= @day_start
      AND discovered_at < @day_end
    ORDER BY published_at DESC
    """.format(project=PROJECT_ID, dataset=DATASET_ID)
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("profile_name", "STRING", profile_name),
        bigquery.ScalarQueryParameter("day_start", "TIMESTAMP", day_start),
        bigquery.ScalarQueryParameter("day_end", "TIMESTAMP", day_end),
    ])
    return [
        {"title": r.title, "url": r.url, "domain": r.domain,
         "exa_text": r.exa_text, "published_at": r.published_at}
        for r in bq_client.query(sql, job_config=job_config).result()
    ]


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
            model=GEMINI_FLASH_MODEL,
            contents=context,
            config=types.GenerateContentConfig(
                system_instruction=DAILY_REPORT_SYSTEM,
                max_output_tokens=16384,
                temperature=0.3,
                thinking_config=types.ThinkingConfig(thinking_budget=8192),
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
    newsletter_articles: list[dict] = (),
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

    if newsletter_articles:
        lines.append("")
        lines.append("*From the newsletters*")
        for a in newsletter_articles[:10]:
            lines.append(f"• {a['title']} — {a.get('domain', '')}")
            lines.append(f"  {a['url']}")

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
    webhook_url: str,
    entity_df=None,
    volume_spark: str = "",
    tone_spark: str = "",
    volume_pct_change: float | None = None,
    tone_pct_change: float | None = None,
    newsletter_articles: list[dict] = (),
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

    if volume_spark or tone_spark:
        spark_lines = []
        if volume_spark:
            pct = f"  {_format_pct_change(volume_pct_change, html=False)}" if volume_pct_change is not None else ""
            spark_lines.append(f"*Volume* `{volume_spark}`{pct}")
        if tone_spark:
            pct = f"  {_format_pct_change(tone_pct_change, html=False)}" if tone_pct_change is not None else ""
            spark_lines.append(f"*Sentiment* `{tone_spark}`{pct}")
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": "\n".join(spark_lines)},
        })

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

    if newsletter_articles:
        links = "\n".join(
            f"• <{a['url']}|{a['title']}> — {a.get('domain', '')}"
            for a in newsletter_articles[:10] if a.get("title")
        )
        blocks.append({"type": "divider"})
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": f"*From the newsletters*\n{links}"},
        })

    blocks.append({
        "type": "context",
        "elements": [{"type": "mrkdwn", "text": "Powered by News Alert Bot"}],
    })

    post_slack_blocks(blocks, webhook_url)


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


def sparkline(values: list[float], *, min_val: float | None = None) -> str:
    """Return an 8-level block-character sparkline for a list of numbers.
    min_val pins the baseline (e.g. 0 for counts so empty hours show ▁)."""
    bars = "▁▂▃▄▅▆▇█"
    if not values:
        return ""
    lo = min_val if min_val is not None else min(values)
    hi = max(values)
    if hi == lo:
        return "▄" * len(values)
    return "".join(bars[round((v - lo) / (hi - lo) * 7)] for v in values)


def compute_sparklines(
    bq_client: bigquery.Client,
    profile_name: str,
    report_date: datetime.date,
    entity_filter: bool = False,
) -> tuple[str, str, float | None, float | None]:
    """Compute 7-day daily volume and sentiment sparklines plus day-over-day
    percent changes.
    Returns (volume_sparkline, tone_sparkline, volume_pct_change, tone_pct_change).
    Pct changes are None when yesterday had no data.
    """
    day_end = datetime.datetime.combine(
        report_date + datetime.timedelta(days=1), datetime.time.min,
        tzinfo=datetime.timezone.utc,
    )
    week_start = day_end - datetime.timedelta(days=7)
    entity_filter_clause = "AND primarily_about IS NOT NULL" if entity_filter else ""
    sql = DAILY_STATS_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID,
        entity_filter_clause=entity_filter_clause,
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("profile_name", "STRING", profile_name),
            bigquery.ScalarQueryParameter("week_start", "TIMESTAMP", week_start),
            bigquery.ScalarQueryParameter("day_end", "TIMESTAMP", day_end),
        ]
    )
    daily_counts: dict[datetime.date, int] = {}
    daily_tones: dict[datetime.date, float] = {}
    for row in bq_client.query(sql, job_config=job_config).result():
        daily_counts[row.day] = row.article_count
        if row.avg_tone is not None:
            daily_tones[row.day] = row.avg_tone

    days = [(report_date - datetime.timedelta(days=6 - i)) for i in range(7)]
    volume_spark = sparkline([daily_counts.get(d, 0) for d in days], min_val=0)
    tone_spark = sparkline([daily_tones.get(d, 0.0) for d in days])

    yesterday = report_date - datetime.timedelta(days=1)

    today_count = daily_counts.get(report_date, 0)
    yesterday_count = daily_counts.get(yesterday, 0)
    volume_pct_change = (
        (today_count - yesterday_count) / yesterday_count * 100
        if yesterday_count > 0 else None
    )

    today_tone = daily_tones.get(report_date)
    yesterday_tone = daily_tones.get(yesterday)
    tone_pct_change = (
        (today_tone - yesterday_tone) / abs(yesterday_tone) * 100
        if yesterday_tone is not None and yesterday_tone != 0 else None
    )

    return volume_spark, tone_spark, volume_pct_change, tone_pct_change


def _format_pct_change(pct: float | None, *, html: bool) -> str:
    """Format a percent change with a directional arrow, coloured for the medium."""
    if pct is None:
        return ""
    sign = "+" if pct >= 0 else ""
    label = f"{sign}{pct:.0f}%"
    if html:
        color = "#2e7d32" if pct >= 0 else "#c62828"
        arrow = "▲" if pct >= 0 else "▼"
        return f'<span style="color:{color}">{arrow} {label}</span>'
    else:
        arrow = "🟢 ↑" if pct >= 0 else "🔴 ↓"
        return f"{arrow} {label}"


# ---------------------------------------------------------------------------
# Core report runner (shared by CLI and Cloud Function)
# ---------------------------------------------------------------------------

def _format_daily_report_html(
    report_date: datetime.date,
    profile_name: str,
    aggregates: dict,
    narrative: str,
    articles: list[dict],
    entity_df=None,
    volume_spark: str = "",
    tone_spark: str = "",
    volume_pct_change: float | None = None,
    tone_pct_change: float | None = None,
    newsletter_articles: list[dict] = (),
) -> str:
    """Build an HTML email body for the daily report."""
    avg = aggregates["avg_tone"]
    tone_label = (
        f"+{avg:.1f} (positive)" if avg > 1
        else f"{avg:.1f} (negative)" if avg < -1
        else f"{avg:.1f} (neutral)"
    )

    top_articles = [a for a in articles[:7] if a.get("title") and a.get("url")]
    article_rows = "\n".join(
        f'<li><a href="{a["url"]}">{a["title"]}</a> &mdash; {a.get("domain", "")}</li>'
        for a in top_articles
    )

    entity_rows = ""
    if entity_df is not None and not entity_df.empty:
        rows = []
        for _, row in entity_df.iterrows():
            sov = row.get("share_of_voice", 0)
            tone = row.get("avg_tone", 0)
            rows.append(
                f'<tr><td>{row["entity"]}</td>'
                f'<td>{row.get("article_count", 0)}</td>'
                f'<td>{sov:.1f}%</td>'
                f'<td>{tone:+.1f}</td></tr>'
            )
        entity_rows = (
            "<h3>Share of Voice</h3>"
            '<table border="1" cellpadding="4" cellspacing="0" style="border-collapse:collapse">'
            "<tr><th>Entity</th><th>Articles</th><th>SoV</th><th>Tone</th></tr>"
            + "\n".join(rows)
            + "</table>"
        )

    persons = ", ".join(f"{n} ({c})" for n, c in aggregates["top_persons"][:5])
    orgs = ", ".join(f"{n} ({c})" for n, c in aggregates["top_orgs"][:5])

    spark_html = ""
    if volume_spark or tone_spark:
        spark_rows = []
        if volume_spark:
            pct = f" &nbsp;{_format_pct_change(volume_pct_change, html=True)}" if volume_pct_change is not None else ""
            spark_rows.append(f"<strong>Volume:</strong> <code>{volume_spark}</code>{pct}")
        if tone_spark:
            pct = f" &nbsp;{_format_pct_change(tone_pct_change, html=True)}" if tone_pct_change is not None else ""
            spark_rows.append(f"<strong>Sentiment:</strong> <code>{tone_spark}</code>{pct}")
        spark_html = "<p>" + " &nbsp;&nbsp; ".join(spark_rows) + "</p>"

    newsletter_html = ""
    if newsletter_articles:
        items = "\n".join(
            f'<li><a href="{a["url"]}">{a["title"]}</a> &mdash; {a.get("domain","")}</li>'
            for a in newsletter_articles[:10] if a.get("title")
        )
        newsletter_html = f"<h3>From the newsletters</h3><ul>{items}</ul>"

    return f"""\
<h2>&#x1F4F0; Daily AI News &mdash; {report_date.isoformat()} [{profile_name}]</h2>
<p><strong>Articles:</strong> {aggregates['total_articles']} &nbsp;&nbsp; <strong>Avg Tone:</strong> {tone_label}</p>
{spark_html}<p>{narrative}</p>
<h3>Top Stories</h3>
<ol>{article_rows}</ol>
{entity_rows}
{"<p><strong>People:</strong> " + persons + "</p>" if persons else ""}
{"<p><strong>Organizations:</strong> " + orgs + "</p>" if orgs else ""}
{newsletter_html}
"""


def run_report_for_profile(
    profile_name: str,
    report_date: datetime.date,
    bq_client: bigquery.Client,
    gemini_client: genai.Client | None,
) -> str:
    """Run the full daily report pipeline for one profile.

    Steps: load profile → fetch & dedup articles → aggregate →
           generate narrative → fetch entity metrics → send Slack.

    Returns the formatted report string (for CLI output / file writing).
    """
    keywords, entity_config, email_recipients, slack_report_webhook_secret, supplemental_feeds = load_profile(profile_name)
    print(f"[{profile_name}] keywords: {keywords}")
    has_entities = bool(entity_config)

    # Fetch articles for this profile (entity_filter=True for entity profiles)
    all_articles = load_articles_from_log(bq_client, profile_name, report_date, entity_filter=has_entities)

    # Ingest supplemental RSS feeds for today
    if supplemental_feeds and gemini_client:
        from scripts.feed_ingest import ingest_profile_feeds
        feed_topic = entity_config and "AI companies" or profile_name
        since = datetime.datetime.combine(report_date, datetime.time.min, tzinfo=datetime.timezone.utc)
        feed_articles = ingest_profile_feeds(
            supplemental_feeds, profile_name, profile_name,
            bq_client, gemini_client, since,
        )
        print(f"[{profile_name}] {len(feed_articles)} feed articles ingested")

    newsletter_articles = load_feed_articles_from_log(bq_client, profile_name, report_date)

    if not all_articles:
        print(f"[{profile_name}] No articles found for {report_date}")
        return ""

    with_text = sum(1 for a in all_articles if a.get("exa_text"))
    print(f"[{profile_name}] {len(all_articles)} articles ({with_text} with full text)")

    ranked_articles = _rank_articles(all_articles)
    aggregates = aggregate_data(all_articles)
    volume_spark, tone_spark, volume_pct_change, tone_pct_change = compute_sparklines(
        bq_client, profile_name, report_date, entity_filter=has_entities
    )

    if gemini_client is None:
        narrative = "(Gemini narrative skipped)"
    else:
        print(f"[{profile_name}] Generating narrative...")
        narrative = generate_daily_narrative(
            gemini_client, profile_name, aggregates, ranked_articles
        )

    # Top Stories source: Google News for profiles in PROFILE_GNEWS_QUERIES
    # (ai_news, ai_companies); GDELT curated-rank fallback for others and on
    # fetch failure. Narrative above still runs on the GDELT articles because
    # Gemini needs exa_text, which GNews wrapper URLs don't provide.
    from scripts.news_rss_compare import fetch_top_stories_for_profile
    gnews_top = fetch_top_stories_for_profile(profile_name, entity_config)
    if gnews_top:
        print(f"[{profile_name}] Top Stories: {len(gnews_top)} from Google News")
        top_stories = gnews_top
    else:
        top_stories = ranked_articles

    print(f"[{profile_name}] Fetching entity metrics...")
    entity_df = news_analytics.get_entity_metrics(bq_client, entity_config, days=1)
    if not entity_df.empty:
        entity_df = news_analytics.calculate_share_of_voice(entity_df)

    if slack_report_webhook_secret:
        print(f"[{profile_name}] Sending Slack notification...")
        webhook_url = get_webhook_url(slack_report_webhook_secret)
        send_daily_report_slack(
            report_date, profile_name, aggregates, narrative, top_stories,
            webhook_url=webhook_url,
            entity_df=entity_df,
            volume_spark=volume_spark, tone_spark=tone_spark,
            volume_pct_change=volume_pct_change, tone_pct_change=tone_pct_change,
            newsletter_articles=newsletter_articles,
        )
    else:
        print(f"[{profile_name}] No report webhook configured — skipping Slack notification")

    if email_recipients:
        print(f"[{profile_name}] Sending email to {len(email_recipients)} recipient(s)...")
        text_report = format_report(report_date, profile_name, aggregates, narrative, top_stories,
                                    newsletter_articles=newsletter_articles)
        html_body = _format_daily_report_html(
            report_date, profile_name, aggregates, narrative, top_stories, entity_df,
            volume_spark=volume_spark, tone_spark=tone_spark,
            volume_pct_change=volume_pct_change, tone_pct_change=tone_pct_change,
            newsletter_articles=newsletter_articles,
        )
        postmark_send_email(
            recipients=email_recipients,
            subject=f"Daily AI News — {report_date.isoformat()} [{profile_name}]",
            html_body=html_body,
            text_body=text_report,
        )

    return format_report(report_date, profile_name, aggregates, narrative, top_stories,
                         newsletter_articles=newsletter_articles)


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
        default="ai_news",
        help="Report profile name (default: 'ai_news'). Loads config from profiles/<name>.toml.",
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

    report_date = (
        datetime.date.fromisoformat(args.date)
        if args.date
        else datetime.datetime.now(datetime.timezone.utc).date()
    )

    bq_client = bigquery.Client(project=PROJECT_ID)
    gemini_client = (
        None if args.skip_gemini
        else genai.Client(vertexai=True, project=PROJECT_ID, location=GEMINI_LOCATION)
    )

    report = run_report_for_profile(args.profile, report_date, bq_client, gemini_client)

    if not report:
        return

    if args.output:
        with open(args.output, "w") as f:
            f.write(report)
        print(f"Report saved to {args.output}", file=sys.stderr)
    else:
        print(report)


if __name__ == "__main__":
    main()

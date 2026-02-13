"""News Alerts Cloud Function — detects GDELT news volume spikes,
fetches full article text via Exa.ai, summarizes with Gemini, and
alerts via Slack."""

import datetime
import json
import os
from urllib.parse import urlparse

import functions_framework
import numpy as np
import requests
from exa_py import Exa
from google.cloud import bigquery, secretmanager
from google import genai
from google.genai import types

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
REGION = os.environ.get("GCP_REGION", "us-central1")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")
TABLE_ID = os.environ.get("HISTORY_TABLE_ID", "keyword_history_15min")
KEYWORDS = [k.strip() for k in os.environ.get("TARGET_KEYWORDS", "").split(",") if k.strip()]
THRESHOLD = float(os.environ.get("Z_SCORE_THRESHOLD", "3.5"))
MIN_VOLUME = 15  # minimum article count to consider a spike real
DETECTION_WINDOW_MINUTES = 120  # look back 2 hours for spike detection

# Domains that produce stock-picking / finance-spam noise
BLOCKED_DOMAINS = [
    "fool.com",
    "finance.yahoo.com",
    "tickerreport.com",
    "themarketsdaily.com",
    "dailypolitical.com",
    "finanznachrichten.de",
    "investorplace.com",
    "insidermonkey.com",
    "247wallst.com",
    "stocknews.com",
    "marketbeat.com",
    "zacks.com",
    "gurufocus.com",
]

# ---------------------------------------------------------------------------
# Clients (initialized once per cold start)
# ---------------------------------------------------------------------------
bq_client = bigquery.Client(project=PROJECT_ID)
secrets_client = secretmanager.SecretManagerServiceClient()

# Lazy-init Gemini client
_gemini_client = None

def _get_gemini_client():
    global _gemini_client
    if _gemini_client is None:
        _gemini_client = genai.Client(vertexai=True, project=PROJECT_ID, location=REGION)
    return _gemini_client


def _get_secret(secret_id: str) -> str:
    """Fetch the latest version of a secret from Secret Manager."""
    name = f"projects/{PROJECT_ID}/secrets/{secret_id}/versions/latest"
    response = secrets_client.access_secret_version(request={"name": name})
    return response.payload.data.decode("UTF-8")


# Lazy-init Exa client (needs secret at runtime)
_exa_client = None


def _get_exa() -> Exa:
    global _exa_client
    if _exa_client is None:
        _exa_client = Exa(_get_secret("exa_api_key"))
    return _exa_client


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

@functions_framework.cloud_event
def main(cloud_event):
    """Triggered by Pub/Sub every 15 minutes (Cloud Functions 2nd Gen
    receives a CloudEvent)."""
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    window_start = now_utc - datetime.timedelta(minutes=DETECTION_WINDOW_MINUTES)

    for keyword in KEYWORDS:
        process_keyword(keyword, window_start, now_utc)


# ---------------------------------------------------------------------------
# Detection (GDELT + BigQuery)
# ---------------------------------------------------------------------------

GDELT_QUERY = """
SELECT
  DATE,
  COALESCE(
    REGEXP_EXTRACT(Extras, r'<PAGE_TITLE>(.*?)</PAGE_TITLE>'),
    DocumentIdentifier
  ) AS title,
  DocumentIdentifier AS url,
  TranslationInfo
FROM `gdelt-bq.gdeltv2.gkg_partitioned`
WHERE _PARTITIONTIME = TIMESTAMP('{partition_date}')
  AND DATE >= {window_start_int}
  AND DATE < {window_end_int}
  AND LOWER(Extras) LIKE '%{keyword_lower}%'
  {domain_filter}
ORDER BY DATE DESC
"""

ARTICLE_LOG_TABLE = "article_log"
TRANCO_TABLE = "tranco_top1m"

# Weight tiers based on Tranco rank
WEIGHT_TIERS = [
    (1_000, 10),       # top 1K: major outlets
    (10_000, 5),       # top 10K: well-known
    (100_000, 2),      # top 100K: niche but legitimate
    (1_000_000, 1),    # top 1M: long tail
]
WEIGHT_UNKNOWN = 0.5   # not in Tranco at all

DOMAIN_RANKS_QUERY = """
SELECT domain, rank
FROM `{project}.{dataset}.{table}`
WHERE domain IN UNNEST(@domains)
"""

EXISTING_URLS_QUERY = """
SELECT DISTINCT url
FROM `{project}.{dataset}.{table}`
WHERE keyword = @keyword
  AND discovered_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 DAY)
"""

BASELINE_QUERY = """
SELECT
  AVG(article_count) AS mean_count,
  STDDEV(article_count) AS stddev_count
FROM `{project}.{dataset}.{table}`
WHERE keyword = @keyword
  AND event_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
"""


def process_keyword(
    keyword: str,
    window_start: datetime.datetime,
    window_end: datetime.datetime,
):
    """Query GDELT for current volume, compare to 7-day baseline, and
    trigger analysis if a spike is detected."""

    # --- Current volume from GDELT ---
    partition_date = window_start.strftime("%Y-%m-%d")
    window_start_int = int(window_start.strftime("%Y%m%d%H%M%S"))
    window_end_int = int(window_end.strftime("%Y%m%d%H%M%S"))

    if BLOCKED_DOMAINS:
        conditions = " AND ".join(
            f"DocumentIdentifier NOT LIKE '%{d}%'" for d in BLOCKED_DOMAINS
        )
        domain_filter = f"AND {conditions}"
    else:
        domain_filter = ""

    gdelt_sql = GDELT_QUERY.format(
        partition_date=partition_date,
        window_start_int=window_start_int,
        window_end_int=window_end_int,
        keyword_lower=keyword.lower().replace("'", "\\'"),
        domain_filter=domain_filter,
    )
    all_articles = []
    for row in bq_client.query(gdelt_sql).result():
        date_str = str(row.DATE)
        published_at = datetime.datetime.strptime(date_str, "%Y%m%d%H%M%S").replace(
            tzinfo=datetime.timezone.utc
        )
        all_articles.append({
            "published_at": published_at.isoformat(),
            "title": row.title,
            "url": row.url,
        })
    
    if not all_articles:
        _save_to_baseline(keyword, window_start, 0.0)
        return

    # --- Rank Lookup & Tier 1 Filtering ---
    # We only process/log Tier 1 sources (top 1k) to keep Exa costs under control.
    articles_with_ranks = _get_article_ranks(all_articles)
    tier1_articles = [a for a in articles_with_ranks if a.get("rank") is not None and a["rank"] <= 1000]
    
    print(f"[{keyword}] GDELT found {len(all_articles)} total, {len(tier1_articles)} are Tier 1")

    # Fetch full text via Exa for new Tier 1 articles, then log
    if tier1_articles:
        existing_urls = _get_existing_urls(keyword)
        new_articles = [a for a in tier1_articles if a["url"] not in existing_urls]
        exa_texts = _fetch_exa_texts(new_articles) if new_articles else {}
        _save_articles(keyword, tier1_articles, source="gdelt", exa_texts=exa_texts)

    # --- Weighted volume (using only Tier 1) ---
    weighted_vol = sum(_rank_to_weight(a.get("rank")) for a in tier1_articles)

    # --- Historical baseline ---
    baseline_sql = BASELINE_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID, table=TABLE_ID
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("keyword", "STRING", keyword)
        ]
    )
    mean_count, stddev_count = 0.0, 0.0
    for row in bq_client.query(baseline_sql, job_config=job_config).result():
        mean_count = row.mean_count or 0.0
        stddev_count = row.stddev_count or 0.0

    # --- Z-score ---
    if stddev_count > 0:
        z_score = (weighted_vol - mean_count) / stddev_count
    else:
        z_score = 0.0 if weighted_vol <= mean_count else float("inf")

    print(
        f"[{keyword}] weighted={weighted_vol:.1f} mean={mean_count:.1f} std={stddev_count:.1f} z={z_score:.2f}"
    )

    # --- Decision ---
    if z_score > THRESHOLD and weighted_vol > MIN_VOLUME:
        print(f">>> SPIKE DETECTED for '{keyword}' <<<")
        # Reuse exa_texts if we have them, otherwise fetch
        if not exa_texts and tier1_articles:
             print(f"Fetching full text for analysis...")
             exa_texts = _fetch_exa_texts(tier1_articles)
        
        summary = analyze_spike(keyword, tier1_articles, exa_texts)
        if summary:
            send_alert(keyword, weighted_vol, z_score, summary, tier1_articles)

    # --- Save weighted count to baseline table ---
    _save_to_baseline(keyword, window_start, weighted_vol)


def analyze_spike(
    keyword: str, articles: list[dict], exa_texts: dict
) -> str | None:
    """Summarize the spike using Gemini and the provided full text."""
    # Filter for articles that actually have text
    valid_articles = [a for a in articles if exa_texts.get(a["url"])]
    if not valid_articles:
        print("No full text available for analysis.")
        return None

    # Prepare results list for Gemini (mocking Exa Result object structure if needed,
    # or just passing dicts)
    # The existing generate_summary_with_gemini expects objects with .text and .titleattributes
    # Let's adapt it to use the dicts we have.
    
    class Article:
        def __init__(self, title, url, text):
            self.title = title
            self.url = url
            self.text = text

    results_objects = [
        Article(a["title"], a["url"], exa_texts[a["url"]]) 
        for a in valid_articles
    ]
    
    return generate_summary_with_gemini(keyword, results_objects)


def send_alert(
    keyword: str,
    volume: float,
    z_score: float,
    summary: str,
    articles: list[dict],
):
    """Post a formatted alert to Slack."""
    # Limit sources in alert to top 5
    top_sources = articles[:5]
    sources_data = [{"title": a["title"], "url": a["url"]} for a in top_sources]
    send_slack_alert(keyword, int(volume), z_score, summary, sources_data)
    """Look up Tranco ranks for article domains and attach them to article objects."""
    domain_map = {}  # cleaned_domain -> [article_indices]
    for i, a in enumerate(articles):
        try:
            host = urlparse(a["url"]).hostname or ""
        except Exception:
            host = ""
        cleaned = host.removeprefix("www.")
        domain_map.setdefault(cleaned, []).append(i)

    domains = list(domain_map.keys())
    if not domains:
        return articles

    all_candidates = set(domains)
    for d in domains:
        parts = d.split(".")
        if len(parts) > 2:
            all_candidates.add(".".join(parts[-2:]))

    sql = DOMAIN_RANKS_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID, table=TRANCO_TABLE
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ArrayQueryParameter("domains", "STRING", list(all_candidates))
        ]
    )
    rank_lookup = {}
    for row in bq_client.query(sql, job_config=job_config).result():
        rank_lookup[row.domain] = row.rank

    # Attach ranks to articles
    for domain, indices in domain_map.items():
        rank = rank_lookup.get(domain)
        if rank is None:
            parts = domain.split(".")
            if len(parts) > 2:
                rank = rank_lookup.get(".".join(parts[-2:]))
        for idx in indices:
            articles[idx]["rank"] = rank
    
    return articles


def _rank_to_weight(rank: int | None) -> float:
    """Convert a Tranco rank to a weight. Lower rank = higher weight."""
    if rank is None:
        return WEIGHT_UNKNOWN
    for threshold, weight in WEIGHT_TIERS:
        if rank <= threshold:
            return weight
    return WEIGHT_UNKNOWN


def _save_to_baseline(
    keyword: str, window_start: datetime.datetime, count: float
):
    """Insert the current window count into the baseline BigQuery table."""
    table_ref = f"{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}"
    rows = [
        {
            "event_timestamp": window_start.isoformat(),
            "keyword": keyword,
            "article_count": count,
        }
    ]
    errors = bq_client.insert_rows_json(table_ref, rows)
    if errors:
        print(f"BigQuery insert errors: {errors}")


def _get_existing_urls(keyword: str) -> set[str]:
    """Return URLs already logged for this keyword in the last 3 days."""
    sql = EXISTING_URLS_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID, table=ARTICLE_LOG_TABLE
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("keyword", "STRING", keyword)
        ]
    )
    return {row.url for row in bq_client.query(sql, job_config=job_config).result()}


def _fetch_exa_texts(articles: list[dict]) -> dict[str, str]:
    """Fetch full article text from Exa for the given articles."""
    urls = [a["url"] for a in articles]
    if not urls:
        return {}
    try:
        response = _get_exa().get_contents(urls, text=True)
        texts = {r.url: r.text for r in response.results if r.text}
        print(f"Exa: fetched text for {len(texts)}/{len(urls)} articles")
        return texts
    except Exception as exc:
        print(f"Exa API error (non-fatal): {exc}")
        return {}


def _save_articles(
    keyword: str,
    articles: list[dict],
    source: str = "gdelt",
    exa_texts: dict | None = None,
):
    """Insert articles into the article_log table."""
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    table_ref = f"{PROJECT_ID}.{DATASET_ID}.{ARTICLE_LOG_TABLE}"
    exa_texts = exa_texts or {}

    seen = {}
    for a in articles:
        if a["url"] not in seen:
            seen[a["url"]] = a

    existing_urls = _get_existing_urls(keyword)
    unique = [a for a in seen.values() if a["url"] not in existing_urls]

    if not unique:
        print(f"No new articles to log ({source}) for '{keyword}' (all duplicates)")
        return

    rows = [
        {
            "discovered_at": now_iso,
            "keyword": keyword,
            "published_at": a["published_at"],
            "title": a.get("title"),
            "url": a["url"],
            "source": source,
            "exa_text": exa_texts.get(a["url"]),
        }
        for a in unique
    ]
    errors = bq_client.insert_rows_json(table_ref, rows)
    if errors:
        print(f"Article log insert errors: {errors}")
    else:
        print(f"Logged {len(rows)} articles ({source}) for '{keyword}'")


# ---------------------------------------------------------------------------
# Analysis (Exa + Gemini) & Alerting (Slack)
# ---------------------------------------------------------------------------


def analyze_spike(
    keyword: str, articles: list[dict], exa_texts: dict
) -> str | None:
    """Summarize the spike using Gemini and the provided full text."""
    # Filter for articles that actually have text
    valid_articles = [a for a in articles if exa_texts.get(a["url"])]
    if not valid_articles:
        print("No full text available for analysis.")
        return None

    # Helper class to mimic Exa result object structure for existing gemini function
    class Article:
        def __init__(self, title, url, text):
            self.title = title
            self.url = url
            self.text = text

    results_objects = [
        Article(a["title"], a["url"], exa_texts[a["url"]]) 
        for a in valid_articles
    ]
    
    return generate_summary_with_gemini(keyword, results_objects)


def send_alert(
    keyword: str,
    volume: float,
    z_score: float,
    summary: str,
    articles: list[dict],
):
    """Post a formatted alert to Slack."""
    # Limit sources in alert to top 5
    top_sources = articles[:5]
    sources_data = [{"title": a["title"], "url": a["url"]} for a in top_sources]
    send_slack_alert(keyword, int(volume), z_score, summary, sources_data)


# ---------------------------------------------------------------------------
# Gemini summarization
# ---------------------------------------------------------------------------

SYSTEM_INSTRUCTION = """You are an expert senior news editor. A specific keyword \
has just seen a statistical spike in news coverage. Your job is to read the provided \
full-text articles published during this spike window and synthesize a single, \
accurate, declarative sentence explaining WHY this is trending.

Guidelines:
1. Start your sentence with "News is trending because..."
2. Focus on the specific actions, announcements, or events driving the coverage.
3. Avoid vague attribution like "various outlets report".
4. Synthesize facts across multiple articles if they are reporting the same event.
5. If the articles are mere opinion pieces or lack a clear news event driver, state \
that the trend appears driven by commentary rather than a specific new event."""


def generate_summary_with_gemini(keyword: str, results_list) -> str:
    """Build a context block from Exa results and call Gemini for a
    one-sentence summary."""
    context_block = ""
    for i, res in enumerate(results_list):
        text = (res.text[:3000] + "...") if res.text else "No text available"
        context_block += (
            f"--- ARTICLE {i + 1} ---\n"
            f"TITLE: {res.title}\n"
            f"SOURCE: {res.url}\n"
            f"TEXT:\n{text}\n\n"
        )

    user_prompt = (
        f'KEYWORD DRIVING TREND: "{keyword}"\n\n'
        f"AVAILABLE ARTICLES (Full Text):\n{context_block}\n"
        "Explain the trend in one sentence based on the text above."
    )

    try:
        safety_settings = [
            types.SafetySetting(
                category=types.HarmCategory.HARM_CATEGORY_HATE_SPEECH,
                threshold=types.HarmBlockThreshold.BLOCK_MEDIUM_AND_ABOVE,
            ),
            types.SafetySetting(
                category=types.HarmCategory.HARM_CATEGORY_DANGEROUS_CONTENT,
                threshold=types.HarmBlockThreshold.BLOCK_MEDIUM_AND_ABOVE,
            ),
        ]

        client = _get_gemini_client()
        response = client.models.generate_content(
            model="gemini-2.5-pro",
            contents=[SYSTEM_INSTRUCTION, user_prompt],
            config=types.GenerateContentConfig(
                max_output_tokens=1024, 
                temperature=0.2,
                safety_settings=safety_settings,
            ),
        )
        return response.text.strip()
    except Exception as exc:
        print(f"Vertex AI error: {exc}")
        return f"Error generating summary for {keyword}."


# ---------------------------------------------------------------------------
# Slack alert
# ---------------------------------------------------------------------------


def send_slack_alert(
    keyword: str,
    volume: int,
    z_score: float,
    summary: str,
    sources: list[dict],
):
    """Post a formatted alert to Slack via Incoming Webhook."""
    slack_url = _get_secret("slack_webhook_url")

    source_links = "\n".join(
        f"• <{s['url']}|{s['title']}>" for s in sources
    )

    payload = {
        "blocks": [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": f":rotating_light: Spike Detected: {keyword}",
                },
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*Volume:* {volume} articles"},
                    {"type": "mrkdwn", "text": f"*Z-Score:* {z_score:.2f}"},
                ],
            },
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": f"*Summary:*\n{summary}"},
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*Sources:*\n{source_links}",
                },
            },
        ]
    }

    resp = requests.post(slack_url, json=payload, timeout=10)
    if resp.status_code != 200:
        print(f"Slack error {resp.status_code}: {resp.text}")
    else:
        print(f"Slack alert sent for '{keyword}'")

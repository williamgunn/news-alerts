"""News Alerts Cloud Function — detects GDELT news volume spikes,
fetches full article text via Exa.ai, summarizes with Gemini, and
alerts via Slack."""

import datetime
import json
import os

import functions_framework
import numpy as np
import requests
from exa_py import Exa
from google.cloud import bigquery, secretmanager
import vertexai
from vertexai.generative_models import GenerativeModel, SafetySetting

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
REGION = os.environ.get("GCP_REGION", "us-central1")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")
TABLE_ID = os.environ.get("HISTORY_TABLE_ID", "keyword_history_15min")
KEYWORDS = [k.strip() for k in os.environ.get("TARGET_KEYWORDS", "").split(",") if k.strip()]
THRESHOLD = float(os.environ.get("Z_SCORE_THRESHOLD", "3.5"))
MIN_VOLUME = 20  # minimum article count to consider a spike real

# ---------------------------------------------------------------------------
# Clients (initialized once per cold start)
# ---------------------------------------------------------------------------
bq_client = bigquery.Client(project=PROJECT_ID)
secrets_client = secretmanager.SecretManagerServiceClient()

vertexai.init(project=PROJECT_ID, location=REGION)
gemini_model = GenerativeModel("gemini-1.5-pro")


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
    window_start = now_utc - datetime.timedelta(minutes=15)
    exa_start_iso = window_start.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    for keyword in KEYWORDS:
        process_keyword(keyword, window_start, now_utc, exa_start_iso)


# ---------------------------------------------------------------------------
# Detection (GDELT + BigQuery)
# ---------------------------------------------------------------------------

GDELT_QUERY = """
SELECT COUNT(*) AS article_count
FROM `gdelt-bq.gdeltv2.gkg_partitioned`
WHERE _PARTITIONTIME = TIMESTAMP('{partition_date}')
  AND DATE >= {window_start_int}
  AND DATE < {window_end_int}
  AND LOWER(Extras) LIKE '%{keyword_lower}%'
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
    exa_start_iso: str,
):
    """Query GDELT for current volume, compare to 7-day baseline, and
    trigger analysis if a spike is detected."""

    # --- Current volume from GDELT ---
    # Partition prune on today's date, then filter by the GKG DATE integer
    # (YYYYMMDDHHMMSS) for the 15-min window
    partition_date = window_start.strftime("%Y-%m-%d")
    window_start_int = int(window_start.strftime("%Y%m%d%H%M%S"))
    window_end_int = int(window_end.strftime("%Y%m%d%H%M%S"))

    gdelt_sql = GDELT_QUERY.format(
        partition_date=partition_date,
        window_start_int=window_start_int,
        window_end_int=window_end_int,
        keyword_lower=keyword.lower().replace("'", "\\'"),
    )
    current_vol = 0
    for row in bq_client.query(gdelt_sql).result():
        current_vol = row.article_count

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
        z_score = (current_vol - mean_count) / stddev_count
    else:
        z_score = 0.0 if current_vol <= mean_count else float("inf")

    print(
        f"[{keyword}] vol={current_vol} mean={mean_count:.1f} "
        f"std={stddev_count:.1f} z={z_score:.2f}"
    )

    # --- Decision ---
    if z_score > THRESHOLD and current_vol > MIN_VOLUME:
        print(f">>> SPIKE DETECTED for '{keyword}' <<<")
        analyze_and_alert(keyword, current_vol, z_score, exa_start_iso)

    # --- Save current count to baseline table ---
    _save_to_baseline(keyword, window_start, current_vol)


def _save_to_baseline(
    keyword: str, window_start: datetime.datetime, count: int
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


# ---------------------------------------------------------------------------
# Analysis (Exa + Gemini) & Alerting (Slack)
# ---------------------------------------------------------------------------


def analyze_and_alert(
    keyword: str, volume: int, z_score: float, start_time_iso: str
):
    """Fetch full-text articles via Exa, summarize with Gemini, send Slack
    alert."""
    print(f"Fetching articles from Exa since {start_time_iso}")

    try:
        search_response = _get_exa().search_and_contents(
            query=f'news about "{keyword}"',
            num_results=5,
            use_autoprompt=True,
            start_published_date=start_time_iso,
            text=True,
            category="news",
        )
        results = search_response.results
        if not results:
            print("Exa returned no results for this window.")
            return
    except Exception as exc:
        print(f"Exa API error: {exc}")
        return

    summary = generate_summary_with_gemini(keyword, results)
    sources = [{"title": r.title, "url": r.url} for r in results]
    send_slack_alert(keyword, volume, z_score, summary, sources)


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
            SafetySetting(
                category=SafetySetting.HarmCategory.HARM_CATEGORY_HATE_SPEECH,
                threshold=SafetySetting.HarmBlockThreshold.BLOCK_MEDIUM_AND_ABOVE,
            ),
            SafetySetting(
                category=SafetySetting.HarmCategory.HARM_CATEGORY_DANGEROUS_CONTENT,
                threshold=SafetySetting.HarmBlockThreshold.BLOCK_MEDIUM_AND_ABOVE,
            ),
        ]

        response = gemini_model.generate_content(
            [SYSTEM_INSTRUCTION, user_prompt],
            generation_config={"max_output_tokens": 150, "temperature": 0.2},
            safety_settings=safety_settings,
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

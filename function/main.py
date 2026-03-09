"""News Alerts Cloud Function — unified article ingestion, spike detection,
and daily report pipeline.

Every 15 min: ingest curated GDELT articles → Exa text → article_log, then
check for volume spikes.
Daily at 5 PM PT: generate narrative report from article_log and post to Slack.
"""

import base64
import concurrent.futures
import datetime
import json
import os
import re
import tomllib
from pathlib import Path

import sys

import functions_framework
import requests
from exa_py import Exa
from google.cloud import bigquery, secretmanager
from google import genai
from google.genai import types

# Allow importing shared config — works both in local dev (parent.parent = project
# root) and Cloud Functions (parent = /workspace, where staging copies live).
_here = Path(__file__).resolve().parent
sys.path.insert(0, str(_here))
sys.path.insert(0, str(_here.parent))
from blocked_domains import build_blocked_url_filter_sql
from scripts.news_analytics import (
    batch_translate_titles,
    CURATED_DOMAIN_RANKS,
    GEMINI_PRO_MODEL,
    GEMINI_FLASH_MODEL,
    GEMINI_LOCATION,
)
from scripts.postmark import send_email as postmark_send_email

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
REGION = os.environ.get("GCP_REGION", "us-central1")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")
def _load_keywords() -> list[str]:
    """Load the union of all keywords from every profile's keywords file.

    Profiles and keywords files are bundled alongside main.py in the deployed
    zip (profiles/ and keywords/ directories). Falls back to the TARGET_KEYWORDS
    environment variable if the profiles directory is absent (e.g. local runs
    without the full project layout).
    """
    profiles_dir = _here / "profiles"
    if not profiles_dir.exists():
        return [k.strip() for k in os.environ.get("TARGET_KEYWORDS", "").split(",") if k.strip()]

    keywords: set[str] = set()
    for profile_path in sorted(profiles_dir.glob("*.toml")):
        with open(profile_path, "rb") as f:
            config = tomllib.load(f)
        kw_file = _here / config.get("keywords_file", "")
        if kw_file.exists():
            for line in kw_file.read_text().splitlines():
                line = line.strip()
                if line and not line.startswith("#"):
                    keywords.add(line)

    return sorted(keywords) if keywords else [
        k.strip() for k in os.environ.get("TARGET_KEYWORDS", "").split(",") if k.strip()
    ]

def _load_spike_recipients() -> dict[str, list[str]]:
    """Build keyword/topic → email recipients mapping from all profiles.

    Each profile can declare email_recipients (list of addresses) and
    spike_topics (topics that should trigger email for that profile).
    Keywords from the profile's keywords_file are also mapped.
    """
    profiles_dir = _here / "profiles"
    if not profiles_dir.exists():
        return {}

    mapping: dict[str, list[str]] = {}
    for profile_path in sorted(profiles_dir.glob("*.toml")):
        with open(profile_path, "rb") as f:
            config = tomllib.load(f)
        recipients = config.get("email_recipients", [])
        if not recipients:
            continue
        kw_file = _here / config.get("keywords_file", "")
        if kw_file.exists():
            for line in kw_file.read_text().splitlines():
                kw = line.strip()
                if kw and not kw.startswith("#"):
                    for r in recipients:
                        if r not in mapping.setdefault(kw, []):
                            mapping[kw].append(r)
        for topic in config.get("spike_topics", []):
            for r in recipients:
                if r not in mapping.setdefault(topic, []):
                    mapping[topic].append(r)
    return mapping


KEYWORDS = _load_keywords()
SPIKE_RECIPIENTS = _load_spike_recipients()
SPIKE_Z_THRESHOLD = 4.0
SPIKE_MIN_VOLUME = 5
SPIKE_COOLDOWN_HOURS = 3

ARTICLE_LOG_TABLE = "article_log"
SPIKE_LOG_TABLE = "spike_log"
TRANCO_TABLE = "tranco_top1m"

# Keyword regex for AI news (shared between ingestion and daily report)
AI_KEYWORD_REGEX = (
    r"\b(artificial intelligence|genai|agi|openai|anthropic|deepmind|mistral|"
    r"chatgpt|gpt-4|gpt-5|gemini|claude|llama|copilot|llm|large language model|"
    r"generative ai|frontier model|ai safety|ai risk|ai policy)\b"
)
AI_THEME_REGEX = r"(COMPUTER_ARTIFICIAL_INTELLIGENCE|TECH_ARTIFICIAL_INTELLIGENCE)"

# Topics for Gemini-based article classification (used for spike detection).
# Spike detection queries match on EITHER the legacy keyword tag OR these topics.
SPIKE_TOPICS = ["ai safety", "ai policy"]
_TOPIC_DEFINITIONS = {
    "ai safety": (
        "AI alignment, existential risk from AI, AI x-risk, making AI systems safe or aligned "
        "with human values, AI catastrophic risk, AI safety research, model safety decisions"
    ),
    "ai policy": (
        "AI laws, legislation, regulation, governance frameworks, oversight, accountability, "
        "ethics policy, government AI strategies, national AI plans, AI executive orders, "
        "international AI governance, regulatory compliance, AI geopolitics"
    ),
}

# Eastern timezone for baseline calculations
ET = datetime.timezone(datetime.timedelta(hours=-5))

# ---------------------------------------------------------------------------
# Clients (initialized once per cold start)
# ---------------------------------------------------------------------------
bq_client = bigquery.Client(project=PROJECT_ID)
secrets_client = secretmanager.SecretManagerServiceClient()

_gemini_client = None
def _get_gemini_client():
    global _gemini_client
    if _gemini_client is None:
        _gemini_client = genai.Client(vertexai=True, project=PROJECT_ID, location=GEMINI_LOCATION)
    return _gemini_client

def _get_secret(secret_id: str) -> str:
    name = f"projects/{PROJECT_ID}/secrets/{secret_id}/versions/latest"
    response = secrets_client.access_secret_version(request={"name": name})
    return response.payload.data.decode("UTF-8")

_exa_client = None
def _get_exa() -> Exa:
    global _exa_client
    if _exa_client is None:
        # Prefer env var (mounted as Cloud Run secret) to avoid Secret Manager
        # gRPC calls from background threads, which hang indefinitely.
        api_key = os.environ.get("EXA_API_KEY") or _get_secret("exa_api_key")
        _exa_client = Exa(api_key)
    return _exa_client


# ---------------------------------------------------------------------------
# SQL Templates
# ---------------------------------------------------------------------------

GDELT_INGEST_QUERY = """
WITH gdelt_raw AS (
  SELECT
    DATE,
    COALESCE(
      REGEXP_EXTRACT(Extras, r'<PAGE_TITLE>(.*?)</PAGE_TITLE>'),
      DocumentIdentifier
    ) AS title,
    DocumentIdentifier AS url,
    TranslationInfo,
    REGEXP_REPLACE(NET.HOST(DocumentIdentifier), r'^www\\.', '') AS domain,
    V2Tone,
    V2Persons,
    V2Organizations,
    V2Themes,
    V2Locations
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
  SELECT g.*,
    COALESCE(t1.rank, t2.rank) AS tranco_rank
  FROM gdelt_raw g
  LEFT JOIN `{project}.{dataset}.{tranco_table}` t1
    ON t1.domain = g.domain
  LEFT JOIN `{project}.{dataset}.{tranco_table}` t2
    ON t2.domain = REGEXP_EXTRACT(g.domain, r'[^.]+\\\\.[^.]+$')
    AND t1.rank IS NULL
)
SELECT * FROM with_rank
WHERE tranco_rank IS NOT NULL AND tranco_rank <= 5000
ORDER BY DATE DESC
"""

EXISTING_URLS_QUERY = """
SELECT DISTINCT url
FROM `{project}.{dataset}.{table}`
WHERE keyword = @keyword
  AND discovered_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 DAY)
"""

# Spike baseline: count articles per hour on weekdays only, from the
# previous weekday 6 AM ET to today 6 AM ET.
# Matches on EITHER the legacy keyword tag OR the Gemini-classified topics column,
# and deduplicates by URL to avoid double-counting during keyword→topic transition.
SPIKE_BASELINE_QUERY = """
WITH hourly AS (
  SELECT
    TIMESTAMP_TRUNC(discovered_at, HOUR) AS hour_ts,
    COUNT(DISTINCT url) AS article_count
  FROM `{project}.{dataset}.{table}`
  WHERE (keyword = @keyword OR @keyword IN UNNEST(topics))
    AND discovered_at >= @baseline_start
    AND discovered_at < @baseline_end
  GROUP BY hour_ts
)
SELECT
  AVG(article_count) AS mean_count,
  STDDEV(article_count) AS stddev_count
FROM hourly
"""

SPIKE_CURRENT_QUERY = """
SELECT COUNT(DISTINCT url) AS article_count
FROM `{project}.{dataset}.{table}`
WHERE (keyword = @keyword OR @keyword IN UNNEST(topics))
  AND discovered_at >= @hour_start
  AND discovered_at < @hour_end
"""

SPIKE_ARTICLES_QUERY = """
SELECT title, url, exa_text, domain
FROM `{project}.{dataset}.{table}`
WHERE (keyword = @keyword OR @keyword IN UNNEST(topics))
  AND discovered_at >= @hour_start
  AND discovered_at < @hour_end
  AND exa_text IS NOT NULL
ORDER BY discovered_at DESC
LIMIT 10
"""

SPIKE_HOURLY_QUERY = """
SELECT
  TIMESTAMP_TRUNC(discovered_at, HOUR) AS hour_ts,
  COUNT(DISTINCT url) AS article_count
FROM `{project}.{dataset}.{table}`
WHERE (keyword = @keyword OR @keyword IN UNNEST(topics))
  AND discovered_at >= @window_start
  AND discovered_at < @window_end
GROUP BY hour_ts
"""

SPIKE_TONE_DAILY_QUERY = """
SELECT
  DATE(discovered_at) AS day,
  AVG(SAFE_CAST(SPLIT(v2_tone, ',')[OFFSET(0)] AS FLOAT64)) AS avg_tone
FROM `{project}.{dataset}.{table}`
WHERE (keyword = @keyword OR @keyword IN UNNEST(topics))
  AND discovered_at >= @week_start
  AND discovered_at < @day_end
GROUP BY day
ORDER BY day
"""

SPIKE_COOLDOWN_QUERY = """
SELECT fired_at
FROM `{project}.{dataset}.{table}`
WHERE keyword = @keyword
  AND fired_at >= @cooldown_start
LIMIT 1
"""


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

@functions_framework.cloud_event
def main(cloud_event):
    """Dispatch based on Pub/Sub message content."""
    # Parse mode from Pub/Sub message
    mode = "ingest"
    try:
        data = cloud_event.data
        msg_data = base64.b64decode(data["message"]["data"]).decode("utf-8")
        payload = json.loads(msg_data)
        mode = payload.get("mode", "ingest")
    except Exception:
        pass

    if mode == "daily_report":
        _run_daily_report()
    else:
        # Ingest once per broad keyword (typically just "artificial intelligence")
        for keyword in KEYWORDS:
            ingest_articles(keyword)

        # Spike detection: broad keyword checks + topic-specific checks.
        # Topics are independent of ingestion keywords — they come from
        # Gemini classification stored in the topics column.
        for check in sorted(set(KEYWORDS) | set(SPIKE_TOPICS)):
            check_spike(check)


# ---------------------------------------------------------------------------
# Article Ingestion
# ---------------------------------------------------------------------------

def _parse_srclc(translation_info: str | None) -> str | None:
    """Extract source language code from GDELT TranslationInfo.
    Returns None for English articles."""
    if not translation_info:
        return None
    m = re.match(r"srclc:(\w+)", translation_info)
    return m.group(1) if m else None


def ingest_articles(keyword: str):
    """Query GDELT for the last 15 min, filter to curated domains,
    translate titles, fetch Exa text, and store in article_log."""
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    window_start = now_utc - datetime.timedelta(minutes=15)

    partition_date = window_start.strftime("%Y-%m-%d")
    window_start_int = int(window_start.strftime("%Y%m%d%H%M%S"))
    window_end_int = int(now_utc.strftime("%Y%m%d%H%M%S"))

    domain_filter = build_blocked_url_filter_sql()

    gdelt_sql = GDELT_INGEST_QUERY.format(
        partition_date=partition_date,
        window_start_int=window_start_int,
        window_end_int=window_end_int,
        keyword_regex=AI_KEYWORD_REGEX,
        theme_regex=AI_THEME_REGEX,
        domain_filter=domain_filter,
        project=PROJECT_ID,
        dataset=DATASET_ID,
        tranco_table=TRANCO_TABLE,
    )

    all_articles = []
    for row in bq_client.query(gdelt_sql).result():
        date_str = str(row.DATE)
        published_at = datetime.datetime.strptime(date_str, "%Y%m%d%H%M%S").replace(
            tzinfo=datetime.timezone.utc
        )
        srclc = _parse_srclc(row.TranslationInfo)

        all_articles.append({
            "published_at": published_at.isoformat(),
            "title": row.title,
            "url": row.url,
            "domain": row.domain,
            "srclc": srclc,
            "v2_tone": row.V2Tone,
            "v2_persons": row.V2Persons,
            "v2_organizations": row.V2Organizations,
            "v2_themes": row.V2Themes,
            "v2_locations": row.V2Locations,
        })

    if not all_articles:
        print(f"[{keyword}] No curated-domain articles in last 15 min")
        return

    # Dedup against existing article_log
    existing_urls = _get_existing_urls(keyword)
    new_articles = [a for a in all_articles if a["url"] not in existing_urls]

    if not new_articles:
        print(f"[{keyword}] {len(all_articles)} articles found, all already logged")
        return

    print(f"[{keyword}] {len(new_articles)} new curated articles to ingest")

    # Translate non-English titles (with timeout to avoid hanging)
    non_english = [a for a in new_articles if a["srclc"] is not None and a.get("title")]
    if non_english:
        gemini_client = _get_gemini_client()
        raw_titles = [a["title"] for a in non_english]
        _translate_exec = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            _translate_future = _translate_exec.submit(batch_translate_titles, gemini_client, raw_titles)
            translated = _translate_future.result(timeout=60)
            for a, t in zip(non_english, translated):
                a["title"] = t
        except concurrent.futures.TimeoutError:
            print("Translation timeout after 60s (non-fatal), keeping original titles")
        except Exception as exc:
            print(f"Translation error (non-fatal): {exc}")
        finally:
            _translate_exec.shutdown(wait=False)

    # Fetch full text from Exa
    exa_texts = _fetch_exa_texts(new_articles)

    # Classify articles into specific topics (ai safety, ai governance, etc.)
    topics_by_url: dict[str, list[str]] = {}
    _topic_exec = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        _topic_future = _topic_exec.submit(
            _classify_topics, new_articles, exa_texts, _get_gemini_client()
        )
        topics_by_url = _topic_future.result(timeout=90)
        counts: dict[str, int] = {}
        for topics in topics_by_url.values():
            for t in topics:
                counts[t] = counts.get(t, 0) + 1
        print(f"[{keyword}] Topics classified: {counts or 'none'}")
    except concurrent.futures.TimeoutError:
        print(f"[{keyword}] Topic classification timed out (non-fatal)")
    except Exception as exc:
        print(f"[{keyword}] Topic classification error (non-fatal): {exc}")
    finally:
        _topic_exec.shutdown(wait=False)

    # Store to article_log
    _save_articles(keyword, new_articles, exa_texts, topics_by_url)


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
    """Fetch full article text from Exa in 50-URL batches.

    Each batch runs in a thread so we can apply a hard timeout — exa_py uses
    requests.post with no timeout and will block forever if the API hangs.
    """
    urls = [a["url"] for a in articles]
    if not urls:
        return {}

    texts = {}
    chunk_size = 50
    for i in range(0, len(urls), chunk_size):
        chunk = urls[i:i + chunk_size]
        batch_num = i // chunk_size + 1

        def _exa_call(c, b=batch_num):
            print(f"Exa batch {b}: step 1 — fetching API key from Secret Manager")
            client = _get_exa()
            print(f"Exa batch {b}: step 2 — client ready, calling get_contents for {len(c)} URLs")
            result = client.get_contents(c, text=True)
            print(f"Exa batch {b}: step 3 — get_contents returned {len(result.results)} results")
            return result

        executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            future = executor.submit(_exa_call, chunk)
            response = future.result(timeout=60)
            for r in response.results:
                if r.text:
                    texts[r.url] = r.text
        except concurrent.futures.TimeoutError:
            print(f"Exa batch {batch_num}: TIMEOUT after 60s — last step logged above")
        except Exception as exc:
            print(f"Exa batch {batch_num}: ERROR — {exc}")
        finally:
            executor.shutdown(wait=False)

    print(f"Exa: fetched text for {len(texts)}/{len(urls)} articles")
    return texts


def _classify_topics(
    articles: list[dict],
    exa_texts: dict[str, str],
    gemini_client,
) -> dict[str, list[str]]:
    """Classify articles into specific topics using Gemini.

    Returns {url: [topic, ...]} — empty list means no specific topic matched.
    Runs in a background thread so the caller can apply a timeout.
    """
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
        classifications = json.loads(response.text)
        result: dict[str, list[str]] = {}
        for item in classifications:
            idx = item.get("index", 0) - 1
            if 0 <= idx < len(articles):
                url = articles[idx]["url"]
                result[url] = [t for t in item.get("topics", []) if t in SPIKE_TOPICS]
        return result
    except Exception as exc:
        print(f"Topic classification error (non-fatal): {exc}")
        return {}


def _save_articles(
    keyword: str,
    articles: list[dict],
    exa_texts: dict[str, str],
    topics_by_url: dict[str, list[str]] | None = None,
):
    """Insert articles into article_log."""
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    table_ref = f"{PROJECT_ID}.{DATASET_ID}.{ARTICLE_LOG_TABLE}"

    # Dedup within batch
    seen = {}
    for a in articles:
        if a["url"] not in seen:
            seen[a["url"]] = a
    unique = list(seen.values())

    rows = [
        {
            "discovered_at": now_iso,
            "keyword": keyword,
            "published_at": a["published_at"],
            "title": a.get("title"),
            "url": a["url"],
            "domain": a.get("domain"),
            "source": "ingest",
            "srclc": a.get("srclc"),
            "exa_text": exa_texts.get(a["url"]),
            "topics": (topics_by_url or {}).get(a["url"], []),
            "v2_tone": a.get("v2_tone"),
            "v2_persons": a.get("v2_persons"),
            "v2_organizations": a.get("v2_organizations"),
            "v2_themes": a.get("v2_themes"),
            "v2_locations": a.get("v2_locations"),
        }
        for a in unique
    ]
    errors = bq_client.insert_rows_json(table_ref, rows)
    if errors:
        print(f"Article log insert errors: {errors}")
    else:
        print(f"Logged {len(rows)} articles for '{keyword}'")


# ---------------------------------------------------------------------------
# Spike Detection
# ---------------------------------------------------------------------------

def _get_baseline_window(now_utc: datetime.datetime):
    """Return (baseline_start, baseline_end) for spike detection.
    Baseline = 6 AM ET previous weekday to 6 AM ET today.
    Skips weekends. For Monday, uses Friday."""
    now_et = now_utc.astimezone(ET)
    today_6am = now_et.replace(hour=6, minute=0, second=0, microsecond=0)
    if now_et < today_6am:
        today_6am -= datetime.timedelta(days=1)

    # Find previous weekday (Mon=0 .. Sun=6)
    prev = today_6am - datetime.timedelta(days=1)
    while prev.weekday() >= 5:  # Saturday=5, Sunday=6
        prev = prev - datetime.timedelta(days=1)

    baseline_start = prev.replace(hour=6, minute=0, second=0, microsecond=0)
    baseline_end = today_6am
    return baseline_start.astimezone(datetime.timezone.utc), baseline_end.astimezone(datetime.timezone.utc)


def _is_in_cooldown(keyword: str) -> bool:
    """Return True if a spike alert for this keyword fired within the cooldown window."""
    cooldown_start = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=SPIKE_COOLDOWN_HOURS)
    sql = SPIKE_COOLDOWN_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID, table=SPIKE_LOG_TABLE
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("keyword", "STRING", keyword),
            bigquery.ScalarQueryParameter("cooldown_start", "TIMESTAMP", cooldown_start),
        ]
    )
    for _ in bq_client.query(sql, job_config=job_config).result():
        return True
    return False


def _log_spike(keyword: str):
    """Record that a spike alert fired for this keyword."""
    table_ref = f"{PROJECT_ID}.{DATASET_ID}.{SPIKE_LOG_TABLE}"
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    errors = bq_client.insert_rows_json(table_ref, [{"keyword": keyword, "fired_at": now_iso}])
    if errors:
        print(f"spike_log insert error: {errors}")


def check_spike(keyword: str):
    """Check if there's a volume spike in the past hour compared to
    the weekday baseline."""
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    hour_end = now_utc
    hour_start = now_utc - datetime.timedelta(hours=1)

    # Current hour count
    sql = SPIKE_CURRENT_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID, table=ARTICLE_LOG_TABLE
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("keyword", "STRING", keyword),
            bigquery.ScalarQueryParameter("hour_start", "TIMESTAMP", hour_start),
            bigquery.ScalarQueryParameter("hour_end", "TIMESTAMP", hour_end),
        ]
    )
    current_count = 0
    for row in bq_client.query(sql, job_config=job_config).result():
        current_count = row.article_count

    # Baseline from previous weekday
    baseline_start, baseline_end = _get_baseline_window(now_utc)
    baseline_sql = SPIKE_BASELINE_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID, table=ARTICLE_LOG_TABLE
    )
    baseline_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("keyword", "STRING", keyword),
            bigquery.ScalarQueryParameter("baseline_start", "TIMESTAMP", baseline_start),
            bigquery.ScalarQueryParameter("baseline_end", "TIMESTAMP", baseline_end),
        ]
    )
    mean_count, stddev_count = 0.0, 0.0
    for row in bq_client.query(baseline_sql, job_config=baseline_config).result():
        mean_count = row.mean_count or 0.0
        stddev_count = row.stddev_count or 0.0

    # Z-score
    if stddev_count > 0:
        z_score = (current_count - mean_count) / stddev_count
    else:
        z_score = 0.0 if current_count <= mean_count else float("inf")

    print(
        f"[{keyword}] spike check: count={current_count} mean={mean_count:.1f} "
        f"std={stddev_count:.1f} z={z_score:.2f}"
    )

    if z_score > SPIKE_Z_THRESHOLD and current_count > SPIKE_MIN_VOLUME:
        if _is_in_cooldown(keyword):
            print(f"[{keyword}] spike suppressed — cooldown active ({SPIKE_COOLDOWN_HOURS}h)")
            return
        print(f">>> SPIKE DETECTED for '{keyword}' <<<")
        _log_spike(keyword)
        recipients = SPIKE_RECIPIENTS.get(keyword, [])
        _handle_spike(keyword, current_count, z_score, hour_start, hour_end, recipients)


def _sparkline(values: list[int]) -> str:
    """Return an 8-level block-character sparkline for a list of counts.
    The highest value always maps to █ so the spike is always visually obvious."""
    bars = "▁▂▃▄▅▆▇█"
    max_val = max(values) if values else 0
    if max_val == 0:
        return "▁" * len(values)
    return "".join(bars[round(v / max_val * 7)] for v in values)


def _handle_spike(
    keyword: str,
    volume: int,
    z_score: float,
    hour_start: datetime.datetime,
    hour_end: datetime.datetime,
    recipients: list[str] | None = None,
):
    """Read recent articles from article_log, summarize with Gemini,
    and send Slack alert."""
    sql = SPIKE_ARTICLES_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID, table=ARTICLE_LOG_TABLE
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("keyword", "STRING", keyword),
            bigquery.ScalarQueryParameter("hour_start", "TIMESTAMP", hour_start),
            bigquery.ScalarQueryParameter("hour_end", "TIMESTAMP", hour_end),
        ]
    )
    articles = []
    for row in bq_client.query(sql, job_config=job_config).result():
        articles.append({
            "title": row.title,
            "url": row.url,
            "exa_text": row.exa_text,
            "domain": row.domain,
        })

    if not articles:
        print("No articles with text available for spike summary.")
        return

    # Build Gemini summary
    context_block = ""
    for i, a in enumerate(articles):
        text = (a["exa_text"][:3000] + "...") if len(a["exa_text"]) > 3000 else a["exa_text"]
        context_block += (
            f"--- ARTICLE {i + 1} ---\n"
            f"TITLE: {a['title']}\n"
            f"SOURCE: {a['domain']}\n"
            f"TEXT:\n{text}\n\n"
        )

    user_prompt = (
        f'KEYWORD DRIVING TREND: "{keyword}"\n\n'
        f"AVAILABLE ARTICLES (Full Text):\n{context_block}\n"
        "Explain the trend in one sentence based on the text above."
    )

    system_instruction = (
        "You are an expert senior news editor. A specific keyword has just seen a "
        "statistical spike in news coverage. Your job is to read the provided "
        "full-text articles published during this spike window and synthesize a single, "
        "accurate, declarative sentence explaining WHY this is trending.\n\n"
        "Guidelines:\n"
        "1. Start your sentence with 'News is trending because...'\n"
        "2. Focus on the specific actions, announcements, or events driving the coverage.\n"
        "3. Avoid vague attribution like 'various outlets report'.\n"
        "4. Synthesize facts across multiple articles if they are reporting the same event.\n"
        "5. If the articles are mere opinion pieces or lack a clear news event driver, state "
        "that the trend appears driven by commentary rather than a specific new event."
    )

    try:
        client = _get_gemini_client()
        response = client.models.generate_content(
            model=GEMINI_PRO_MODEL,
            contents=user_prompt,
            config=types.GenerateContentConfig(
                system_instruction=system_instruction,
                max_output_tokens=8192,
                temperature=0.2,
                thinking_config=types.ThinkingConfig(thinking_budget=2048),
            ),
        )
        candidate = response.candidates[0] if response.candidates else None
        if candidate and str(candidate.finish_reason) in ("MAX_TOKENS", "FinishReason.MAX_TOKENS"):
            print(
                f"WARNING: Gemini hit max_output_tokens for spike summary — may be truncated. "
                f"Usage: {response.usage_metadata}"
            )
        summary = response.text.strip()
    except Exception as exc:
        print(f"Gemini error: {exc}")
        summary = f"Error generating summary for {keyword}."

    # Build sparklines from last 12 hourly counts and tone
    spark = ""
    tone_spark = ""
    current_tone = 0.0
    tone_arrow = ""
    try:
        spark_start = hour_end - datetime.timedelta(hours=12)
        spark_sql = SPIKE_HOURLY_QUERY.format(
            project=PROJECT_ID, dataset=DATASET_ID, table=ARTICLE_LOG_TABLE
        )
        spark_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("keyword", "STRING", keyword),
                bigquery.ScalarQueryParameter("window_start", "TIMESTAMP", spark_start),
                bigquery.ScalarQueryParameter("window_end", "TIMESTAMP", hour_end),
            ]
        )
        hourly_vol = {
            row.hour_ts.astimezone(datetime.timezone.utc).replace(minute=0, second=0, microsecond=0): row.article_count
            for row in bq_client.query(spark_sql, job_config=spark_config).result()
        }
        slots = [
            (hour_end - datetime.timedelta(hours=i)).replace(minute=0, second=0, microsecond=0)
            for i in range(11, -1, -1)
        ]
        spark = _sparkline([hourly_vol.get(slot, 0) for slot in slots])

        # 7-day daily tone sparkline (separate query — hourly is too noisy)
        today = hour_end.date()
        week_start = datetime.datetime.combine(
            today - datetime.timedelta(days=6), datetime.time.min, tzinfo=datetime.timezone.utc
        )
        day_end_ts = datetime.datetime.combine(
            today + datetime.timedelta(days=1), datetime.time.min, tzinfo=datetime.timezone.utc
        )
        tone_sql = SPIKE_TONE_DAILY_QUERY.format(
            project=PROJECT_ID, dataset=DATASET_ID, table=ARTICLE_LOG_TABLE
        )
        tone_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("keyword", "STRING", keyword),
                bigquery.ScalarQueryParameter("week_start", "TIMESTAMP", week_start),
                bigquery.ScalarQueryParameter("day_end", "TIMESTAMP", day_end_ts),
            ]
        )
        daily_tone = {
            row.day: row.avg_tone
            for row in bq_client.query(tone_sql, job_config=tone_config).result()
            if row.avg_tone is not None
        }
        days = [(today - datetime.timedelta(days=6 - i)) for i in range(7)]
        tone_vals = [daily_tone.get(d) for d in days]
        filled = [v for v in tone_vals if v is not None]
        if filled:
            bars = "▁▂▃▄▅▆▇█"
            lo, hi = min(filled), max(filled)
            tone_spark = "".join(
                bars[round((v - lo) / (hi - lo) * 7)] if v is not None else "▁"
                for v in tone_vals
            ) if hi != lo else "▄" * len(days)
            current_tone = daily_tone.get(today, filled[-1])
            yesterday_tone = daily_tone.get(today - datetime.timedelta(days=1))
            if yesterday_tone is not None:
                tone_arrow = "↑" if current_tone > yesterday_tone else "↓"
            else:
                tone_arrow = ""
    except Exception as exc:
        print(f"Sparkline fetch error (non-fatal): {exc}")

    # Send Slack alert
    source_links = "\n".join(
        f"• <{a['url']}|{a['title']}>" for a in articles
    )
    vol_line = f"*Volume:* {volume}   {spark}   *Z-Score:* {z_score:.2f}" if spark else f"*Volume:* {volume} articles   *Z-Score:* {z_score:.2f}"
    tone_line = f"*Sentiment (7d):* `{tone_spark}` {tone_arrow}  {current_tone:+.1f}" if tone_spark else ""
    slack_url = _get_secret("slack_webhook_url")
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
                "text": {"type": "mrkdwn", "text": "\n".join(filter(None, [vol_line, tone_line]))},
            },
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": f"*Summary:*\n{summary}"},
            },
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": f"*Sources:*\n{source_links}"},
            },
        ]
    }
    resp = requests.post(slack_url, json=payload, timeout=10)
    if resp.status_code != 200:
        print(f"Slack error {resp.status_code}: {resp.text}")
    else:
        print(f"Slack alert sent for '{keyword}'")

    # Signal-pasteable version
    source_lines = "\n".join(
        f"• {a['title']} — {a['domain']}\n  {a['url']}" for a in articles
    )
    signal_msg = (
        f"🚨 *Spike Detected: {keyword}*\n\n"
        f"{vol_line}\n\n"
        f"{summary}\n\n"
        f"📰 *Sources:*\n{source_lines}"
    )
    print(f"--- Signal message ---\n{signal_msg}\n--- end ---")

    # Email via Postmark
    if recipients:
        source_items = "\n".join(
            f"<li><a href='{a['url']}'>{a['title']}</a> &mdash; {a['domain']}</li>"
            for a in articles
        )
        html_body = f"""\
<h2>&#x1F6A8; Spike Detected: {keyword}</h2>
<p><strong>Volume:</strong> {volume} articles &nbsp;&nbsp; <strong>Z-Score:</strong> {z_score:.2f}</p>
{"<p><strong>Volume trend:</strong> <code>" + spark + "</code> &nbsp;&nbsp; <strong>Sentiment (7d):</strong> <code>" + tone_spark + "</code> " + tone_arrow + " " + f"{current_tone:+.1f}" + "</p>" if spark or tone_spark else ""}
<p><strong>Summary:</strong><br>{summary}</p>
<h3>Sources</h3>
<ul>
{source_items}
</ul>
"""
        postmark_send_email(
            recipients=recipients,
            subject=f"Spike Detected: {keyword}",
            html_body=html_body,
            text_body=signal_msg,
        )


# ---------------------------------------------------------------------------
# Daily Report Dispatch
# ---------------------------------------------------------------------------

def _run_daily_report():
    """Run the daily report for every profile."""
    from scripts.daily_report import run_report_for_profile
    import datetime as _dt
    report_date = _dt.datetime.now(_dt.timezone.utc).date()
    gemini_client = _get_gemini_client()
    profiles = sorted(p.stem for p in (_here / "profiles").glob("*.toml"))
    print(f"Running daily reports for profiles: {profiles}")
    for profile_name in profiles:
        run_report_for_profile(profile_name, report_date, bq_client, gemini_client)

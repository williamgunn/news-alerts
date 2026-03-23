"""News Alerts Cloud Function — unified article ingestion, spike detection,
and daily report pipeline.

Every 15 min: ingest curated GDELT articles → Exa text → Gemini entity
classification → article_log, then check for volume spikes per profile.
Daily at 8 AM PT: generate narrative report from article_log and post to Slack.
"""

import base64
import concurrent.futures
import dataclasses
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
from blocked_domains import build_blocked_url_filter_sql, build_blocked_title_filter_sql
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

SPIKE_Z_THRESHOLD = 4.0
SPIKE_MIN_VOLUME = 5
SPIKE_COOLDOWN_HOURS = 3
SPIKE_MIN_BASELINE_HOURS = 8  # require at least this many hourly data points in baseline

ARTICLE_LOG_TABLE = "article_log"
SPIKE_LOG_TABLE = "spike_log"
TRANCO_TABLE = "tranco_top1m"

# Keyword regex for GDELT article matching (shared across all profiles)
AI_KEYWORD_REGEX = (
    r"\b(artificial intelligence|genai|agi|openai|anthropic|deepmind|mistral|"
    r"chatgpt|gpt-4|gpt-5|gemini|claude|llama|copilot|llm|large language model|"
    r"generative ai|frontier model|ai safety|ai risk|ai policy)\b"
)

# Eastern timezone for baseline calculations
ET = datetime.timezone(datetime.timedelta(hours=-5))


# ---------------------------------------------------------------------------
# Profile
# ---------------------------------------------------------------------------

@dataclasses.dataclass
class ProfileConfig:
    name: str
    keywords: list[str]
    topic: str | None
    entities: dict[str, list[str]]
    email_recipients: list[str]
    blocked_title_keywords: list[str] = dataclasses.field(default_factory=list)
    slack_spike_webhook_secret: str | None = "slack_webhook_url"
    slack_report_webhook_secret: str | None = "slack_webhook_url"


def _load_profiles() -> list[ProfileConfig]:
    """Load all profiles from the profiles/ directory."""
    profiles_dir = _here / "profiles"
    if not profiles_dir.exists():
        # Fallback: single keyword-only profile from env
        kws = [k.strip() for k in os.environ.get("TARGET_KEYWORDS", "").split(",") if k.strip()]
        return [ProfileConfig(name="default", keywords=kws, topic=None, entities={}, email_recipients=[])]

    profiles = []
    for path in sorted(profiles_dir.glob("*.toml")):
        with open(path, "rb") as f:
            config = tomllib.load(f)
        kw_file = _here / config.get("keywords_file", "")
        keywords = []
        if kw_file.exists():
            for line in kw_file.read_text().splitlines():
                line = line.strip()
                if line and not line.startswith("#"):
                    keywords.append(line)
        if not keywords:
            print(f"[{path.stem}] No keywords found, skipping profile")
            continue
        profiles.append(ProfileConfig(
            name=path.stem,
            keywords=keywords,
            topic=config.get("topic"),
            entities=config.get("entities", {}),
            email_recipients=config.get("email_recipients", []),
            blocked_title_keywords=config.get("blocked_title_keywords", []),
            slack_spike_webhook_secret=config.get("slack_spike_webhook_secret", "slack_webhook_url"),
            slack_report_webhook_secret=config.get("slack_report_webhook_secret", "slack_webhook_url"),
        ))

    return profiles


PROFILES: list[ProfileConfig] = _load_profiles()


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
      {theme_clause}
    )
    {domain_filter}
    {title_filter}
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
WHERE profile = @profile_name
  AND discovered_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 DAY)
"""

# Spike queries use {filter_clause} which is one of:
#   keyword = @filter_value          (ai_news: keyword volume spike)
#   primarily_about = @filter_value  (entity spike)
#   topic = @filter_value            (topic rollup spike)
# All queries also filter by profile = @profile_name.

SPIKE_BASELINE_QUERY = """
WITH hourly AS (
  SELECT
    TIMESTAMP_TRUNC(discovered_at, HOUR) AS hour_ts,
    COUNT(DISTINCT url) AS article_count
  FROM `{project}.{dataset}.{table}`
  WHERE profile = @profile_name
    AND {filter_clause}
    AND discovered_at >= @baseline_start
    AND discovered_at < @baseline_end
  GROUP BY hour_ts
)
SELECT
  AVG(article_count) AS mean_count,
  STDDEV(article_count) AS stddev_count,
  COUNT(*) AS hourly_data_points
FROM hourly
"""

SPIKE_CURRENT_QUERY = """
SELECT COUNT(DISTINCT url) AS article_count
FROM `{project}.{dataset}.{table}`
WHERE profile = @profile_name
  AND {filter_clause}
  AND discovered_at >= @hour_start
  AND discovered_at < @hour_end
"""

SPIKE_ARTICLES_QUERY = """
SELECT title, url, exa_text, domain
FROM `{project}.{dataset}.{table}`
WHERE profile = @profile_name
  AND {filter_clause}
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
WHERE profile = @profile_name
  AND {filter_clause}
  AND discovered_at >= @window_start
  AND discovered_at < @window_end
GROUP BY hour_ts
"""

SPIKE_TONE_DAILY_QUERY = """
SELECT
  DATE(discovered_at) AS day,
  AVG(SAFE_CAST(SPLIT(v2_tone, ',')[OFFSET(0)] AS FLOAT64)) AS avg_tone
FROM `{project}.{dataset}.{table}`
WHERE profile = @profile_name
  AND {filter_clause}
  AND discovered_at >= @week_start
  AND discovered_at < @day_end
GROUP BY day
ORDER BY day
"""

SPIKE_COOLDOWN_QUERY = """
SELECT fired_at
FROM `{project}.{dataset}.{table}`
WHERE keyword = @label
  AND fired_at >= @cooldown_start
LIMIT 1
"""


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

@functions_framework.cloud_event
def main(cloud_event):
    """Dispatch based on Pub/Sub message content."""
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
        for profile in PROFILES:
            for keyword in profile.keywords:
                ingest_articles(keyword, profile)
            check_spike(profile)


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


def ingest_articles(keyword: str, profile: ProfileConfig):
    """Query GDELT for the last 15 min, filter to curated domains,
    translate titles, fetch Exa text, classify entities, and store in article_log."""
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    window_start = now_utc - datetime.timedelta(minutes=15)

    partition_date = window_start.strftime("%Y-%m-%d")
    window_start_int = int(window_start.strftime("%Y%m%d%H%M%S"))
    window_end_int = int(now_utc.strftime("%Y%m%d%H%M%S"))

    domain_filter = build_blocked_url_filter_sql()
    title_filter = build_blocked_title_filter_sql(profile.blocked_title_keywords)

    # For the broad "artificial intelligence" keyword, use the full AI regex + theme
    # check. For specific org/topic keywords, search for the keyword literally so
    # GDELT returns articles that mention the org by name in the title or URL.
    if keyword == "artificial intelligence":
        gdelt_keyword_regex = AI_KEYWORD_REGEX
    else:
        gdelt_keyword_regex = re.escape(keyword)
    theme_clause = ""

    gdelt_sql = GDELT_INGEST_QUERY.format(
        partition_date=partition_date,
        window_start_int=window_start_int,
        window_end_int=window_end_int,
        keyword_regex=gdelt_keyword_regex,
        theme_clause=theme_clause,
        domain_filter=domain_filter,
        title_filter=title_filter,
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
        print(f"[{profile.name}/{keyword}] No curated-domain articles in last 15 min")
        return

    # Dedup against existing article_log for this profile
    existing_urls = _get_existing_urls(profile)
    new_articles = [a for a in all_articles if a["url"] not in existing_urls]

    if not new_articles:
        print(f"[{profile.name}/{keyword}] {len(all_articles)} articles found, all already logged")
        return

    print(f"[{profile.name}/{keyword}] {len(new_articles)} new curated articles to ingest")

    # Translate non-English titles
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

    # Classify articles: always checks is_about_ai; entity profiles also get
    # primarily_about and entities_mentioned.
    entity_classifications: dict[str, dict] = {}
    _classify_exec = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        _classify_future = _classify_exec.submit(
            _classify_entity, new_articles, exa_texts, profile.entities, _get_gemini_client()
        )
        entity_classifications = _classify_future.result(timeout=120)
        ai_count = sum(1 for v in entity_classifications.values() if v.get("is_about_ai", True))
        entity_count = sum(1 for v in entity_classifications.values() if v.get("primarily_about"))
        if profile.entities:
            print(f"[{profile.name}/{keyword}] Classification: {ai_count}/{len(new_articles)} about AI, {entity_count} entity matches")
        else:
            print(f"[{profile.name}/{keyword}] Classification: {ai_count}/{len(new_articles)} about AI")
    except concurrent.futures.TimeoutError:
        print(f"[{profile.name}/{keyword}] Classification timed out (non-fatal)")
    except Exception as exc:
        print(f"[{profile.name}/{keyword}] Classification error (non-fatal): {exc}")
    finally:
        _classify_exec.shutdown(wait=False)

    # Store to article_log
    _save_articles(keyword, profile, new_articles, exa_texts, entity_classifications)

    # Extract bylines and upsert to media_contacts
    _byline_exec = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        _byline_future = _byline_exec.submit(
            _extract_bylines, new_articles, exa_texts, _get_gemini_client()
        )
        bylines = _byline_future.result(timeout=60)
        found = sum(1 for v in bylines.values() if v.get("author_name"))
        print(f"[{profile.name}/{keyword}] Byline extraction: {found}/{len(new_articles)} articles with author")
        if bylines:
            _upsert_media_contacts(profile.name, now_utc, new_articles, bylines)
    except concurrent.futures.TimeoutError:
        print(f"[{profile.name}/{keyword}] Byline extraction timed out (non-fatal)")
    except Exception as exc:
        print(f"[{profile.name}/{keyword}] Byline extraction error (non-fatal): {exc}")
    finally:
        _byline_exec.shutdown(wait=False)


def _get_existing_urls(profile: ProfileConfig) -> set[str]:
    """Return URLs already logged for this profile in the last 3 days."""
    sql = EXISTING_URLS_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID, table=ARTICLE_LOG_TABLE
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("profile_name", "STRING", profile.name)
        ]
    )
    return {row.url for row in bq_client.query(sql, job_config=job_config).result()}


def _fetch_exa_texts(articles: list[dict]) -> dict[str, str]:
    """Fetch full article text from Exa in 50-URL batches."""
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


def _classify_entity(
    articles: list[dict],
    exa_texts: dict[str, str],
    entities: dict[str, list[str]],
    gemini_client,
) -> dict[str, dict]:
    """Classify each article using Gemini.

    Always asks is_about_ai (genuine AI topic, not a false keyword match).
    When entities are provided, also asks primarily_about and entities_mentioned.

    Returns:
        {url: {"is_about_ai": bool, "primarily_about": str|None, "entities_mentioned": [str]}}

    Runs in a background thread so the caller can apply a timeout.
    """
    if not articles:
        return {}

    entity_names = list(entities.keys())
    has_entities = bool(entities)

    entity_descriptions = "\n".join(
        f"- {name} (also referred to as: {', '.join(terms)})"
        for name, terms in entities.items()
    ) if has_entities else ""

    result: dict[str, dict] = {}
    CHUNK_SIZE = 30

    for chunk_start in range(0, len(articles), CHUNK_SIZE):
        chunk = articles[chunk_start:chunk_start + CHUNK_SIZE]
        items = []
        for i, a in enumerate(chunk):
            text = exa_texts.get(a["url"], "")
            snippet = ((a.get("title") or "") + " " + text)[:800].strip()
            items.append(f"{i + 1}. {snippet}")

        if has_entities:
            prompt = (
                "You are classifying news articles for an AI monitoring system.\n\n"
                f"Entities to track:\n{entity_descriptions}\n\n"
                "For each article determine:\n"
                "1. is_about_ai: true if this article is genuinely about artificial "
                "intelligence, ML, or AI products/policy. False if it merely contains "
                "an AI-related word in a different context (e.g. 'copilot' meaning "
                "aviation co-pilot, 'Gemini' meaning the horoscope or NASA mission, "
                "'Claude' meaning a person's name unrelated to AI).\n"
                "2. primarily_about: the ONE entity this article is primarily about, "
                f"or null if not primarily about any listed entity. Must be one of: {entity_names}\n"
                "3. entities_mentioned: list of entities mentioned (even briefly). "
                f"Each must be one of: {entity_names}\n\n"
                "Return a JSON array, one entry per article:\n"
                '[{"index": 1, "is_about_ai": true, "primarily_about": "OpenAI", "entities_mentioned": ["OpenAI", "Anthropic"]}, '
                '{"index": 2, "is_about_ai": false, "primarily_about": null, "entities_mentioned": []}, ...]\n\n'
                "Articles:\n" + "\n".join(items)
            )
        else:
            prompt = (
                "You are classifying news articles for an AI monitoring system.\n\n"
                "For each article determine:\n"
                "is_about_ai: true if this article is genuinely about artificial "
                "intelligence, ML, or AI products/policy. False if it merely contains "
                "an AI-related word in a different context (e.g. 'copilot' meaning "
                "aviation co-pilot, 'Gemini' meaning the horoscope or NASA mission, "
                "'Claude' meaning a person's name unrelated to AI).\n\n"
                "Return a JSON array, one entry per article:\n"
                '[{"index": 1, "is_about_ai": true}, {"index": 2, "is_about_ai": false}, ...]\n\n'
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
            for item in classifications:
                idx = item.get("index", 0) - 1
                if 0 <= idx < len(chunk):
                    url = chunk[idx]["url"]
                    is_about_ai = bool(item.get("is_about_ai", True))
                    primarily_about = item.get("primarily_about")
                    if primarily_about not in entity_names:
                        primarily_about = None
                    entities_mentioned = [
                        e for e in item.get("entities_mentioned", [])
                        if e in entity_names
                    ]
                    result[url] = {
                        "is_about_ai": is_about_ai,
                        "primarily_about": primarily_about,
                        "entities_mentioned": entities_mentioned,
                    }
        except Exception as exc:
            print(f"Entity classification error for chunk (non-fatal): {exc}")

    return result


def _save_articles(
    keyword: str,
    profile: ProfileConfig,
    articles: list[dict],
    exa_texts: dict[str, str],
    entity_classifications: dict[str, dict] | None = None,
):
    """Insert articles into article_log.

    Always drops articles where Gemini flagged is_about_ai=False (keyword
    false positives like aviation copilot, Gemini horoscope, Jean-Claude Van Damme).
    For profiles with entities: also drops articles where primarily_about is None.
    Falls back to saving if classification is missing (non-fatal timeout/error).
    """
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    table_ref = f"{PROJECT_ID}.{DATASET_ID}.{ARTICLE_LOG_TABLE}"

    # Dedup within batch
    seen: dict[str, dict] = {}
    for a in articles:
        if a["url"] not in seen:
            seen[a["url"]] = a
    unique = list(seen.values())

    rows = []
    for a in unique:
        url = a["url"]
        classification = (entity_classifications or {}).get(url, {})
        # Default is_about_ai to True when classification is missing (timeout/error fallback)
        is_about_ai = classification.get("is_about_ai", True)
        primarily_about = classification.get("primarily_about")
        entities_mentioned = classification.get("entities_mentioned", [])

        # Drop keyword false positives (copilot=aviation, Gemini=horoscope, etc.)
        if not is_about_ai:
            continue

        # Drop articles not primarily about a tracked entity (for entity profiles)
        if profile.entities and primarily_about is None:
            continue

        rows.append({
            "discovered_at": now_iso,
            "keyword": keyword,
            "published_at": a["published_at"],
            "title": a.get("title"),
            "url": url,
            "domain": a.get("domain"),
            "source": "ingest",
            "srclc": a.get("srclc"),
            "exa_text": exa_texts.get(url),
            "profile": profile.name,
            "primarily_about": primarily_about,
            "entities_mentioned": entities_mentioned,
            "topic": profile.topic,
            "v2_tone": a.get("v2_tone"),
            "v2_persons": a.get("v2_persons"),
            "v2_organizations": a.get("v2_organizations"),
            "v2_themes": a.get("v2_themes"),
            "v2_locations": a.get("v2_locations"),
        })

    if not rows:
        print(f"[{profile.name}/{keyword}] No articles passed entity filter — nothing saved")
        return

    errors = bq_client.insert_rows_json(table_ref, rows)
    if errors:
        print(f"Article log insert errors: {errors}")
    else:
        print(f"[{profile.name}/{keyword}] Logged {len(rows)} articles")


# ---------------------------------------------------------------------------
# Byline extraction & media contacts
# ---------------------------------------------------------------------------

def _extract_bylines(
    articles: list[dict],
    exa_texts: dict[str, str],
    gemini_client,
) -> dict[str, dict]:
    """Extract author name and publication from article text using Gemini.

    Returns {url: {"author_name": str|None, "publication": str|None}}
    Only includes entries where author_name was found.
    """
    if not articles:
        return {}

    result: dict[str, dict] = {}
    CHUNK_SIZE = 30

    for chunk_start in range(0, len(articles), CHUNK_SIZE):
        chunk = articles[chunk_start:chunk_start + CHUNK_SIZE]
        items = []
        for i, a in enumerate(chunk):
            text = exa_texts.get(a["url"], "")
            snippet = ((a.get("title") or "") + " " + text)[:1200].strip()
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
            response = gemini_client.models.generate_content(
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
                        url = chunk[idx]["url"]
                        result[url] = {
                            "author_name": author_name,
                            "publication": item.get("publication"),
                        }
        except Exception as exc:
            print(f"Byline extraction error for chunk at {chunk_start} (non-fatal): {exc}")

    return result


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


def _upsert_media_contacts(
    profile_name: str,
    now_utc: datetime.datetime,
    articles: list[dict],
    bylines: dict[str, dict],
):
    """Upsert journalists into media_contacts_{profile_name}.

    Deduplicates by (author_name, publication) within the batch so that
    a journalist appearing in multiple articles in the same ingest window
    counts as a single sighting.
    """
    # Build a map: (author_name, publication) -> first matching article
    seen: dict[tuple, dict] = {}
    for a in articles:
        b = bylines.get(a["url"])
        if not b or not b.get("author_name"):
            continue
        key = (b["author_name"], b.get("publication") or "")
        if key not in seen:
            seen[key] = {"article": a, "byline": b}

    if not seen:
        return

    sql = MEDIA_CONTACTS_MERGE.format(
        project=PROJECT_ID, dataset=DATASET_ID, profile=profile_name
    )
    now_iso = now_utc.isoformat()

    for (author_name, _), entry in seen.items():
        a = entry["article"]
        b = entry["byline"]
        job_config = bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("author_name", "STRING", author_name),
            bigquery.ScalarQueryParameter("publication", "STRING", b.get("publication")),
            bigquery.ScalarQueryParameter("article_url", "STRING", a["url"]),
            bigquery.ScalarQueryParameter("article_title", "STRING", a.get("title")),
            bigquery.ScalarQueryParameter("now_ts", "TIMESTAMP", now_iso),
        ])
        try:
            bq_client.query(sql, job_config=job_config).result()
        except Exception as exc:
            print(f"media_contacts upsert error for '{author_name}' (non-fatal): {exc}")

    print(f"[{profile_name}] Upserted {len(seen)} journalist(s) into media_contacts_{profile_name}")


# ---------------------------------------------------------------------------
# Spike Detection
# ---------------------------------------------------------------------------

def _get_baseline_window(now_utc: datetime.datetime):
    """Return (baseline_start, baseline_end) for spike detection.
    Baseline = 6 AM ET previous weekday to 6 AM ET today."""
    now_et = now_utc.astimezone(ET)
    today_6am = now_et.replace(hour=6, minute=0, second=0, microsecond=0)
    if now_et < today_6am:
        today_6am -= datetime.timedelta(days=1)

    prev = today_6am - datetime.timedelta(days=1)
    while prev.weekday() >= 5:
        prev = prev - datetime.timedelta(days=1)

    baseline_start = prev.replace(hour=6, minute=0, second=0, microsecond=0)
    baseline_end = today_6am
    return baseline_start.astimezone(datetime.timezone.utc), baseline_end.astimezone(datetime.timezone.utc)


def _is_in_cooldown(label: str) -> bool:
    """Return True if a spike alert for this label fired within the cooldown window."""
    cooldown_start = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=SPIKE_COOLDOWN_HOURS)
    sql = SPIKE_COOLDOWN_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID, table=SPIKE_LOG_TABLE
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("label", "STRING", label),
            bigquery.ScalarQueryParameter("cooldown_start", "TIMESTAMP", cooldown_start),
        ]
    )
    for _ in bq_client.query(sql, job_config=job_config).result():
        return True
    return False


def _log_spike(label: str):
    """Record that a spike alert fired for this label."""
    table_ref = f"{PROJECT_ID}.{DATASET_ID}.{SPIKE_LOG_TABLE}"
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    errors = bq_client.insert_rows_json(table_ref, [{"keyword": label, "fired_at": now_iso}])
    if errors:
        print(f"spike_log insert error: {errors}")


def check_spike(profile: ProfileConfig):
    """Run all spike checks for a profile.

    No entities → keyword volume Z-score per keyword.
    Has entities → entity Z-score per primarily_about + topic rollup Z-score.
    """
    if not profile.entities:
        for keyword in profile.keywords:
            _check_spike_for_filter(
                profile,
                filter_clause="keyword = @filter_value",
                filter_value=keyword,
                label=keyword,
            )
    else:
        for entity_name in profile.entities:
            _check_spike_for_filter(
                profile,
                filter_clause="primarily_about = @filter_value",
                filter_value=entity_name,
                label=entity_name,
            )
        if profile.topic:
            _check_spike_for_filter(
                profile,
                filter_clause="topic = @filter_value",
                filter_value=profile.topic,
                label=f"{profile.name} ({profile.topic})",
            )


def _check_spike_for_filter(
    profile: ProfileConfig,
    filter_clause: str,
    filter_value: str,
    label: str,
):
    """Check for a volume spike using the given filter against article_log."""
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    hour_end = now_utc
    hour_start = now_utc - datetime.timedelta(hours=1)

    def _make_params(extra: list) -> bigquery.QueryJobConfig:
        return bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("profile_name", "STRING", profile.name),
            bigquery.ScalarQueryParameter("filter_value", "STRING", filter_value),
        ] + extra)

    # Current hour count
    sql = SPIKE_CURRENT_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID, table=ARTICLE_LOG_TABLE,
        filter_clause=filter_clause,
    )
    current_count = 0
    for row in bq_client.query(sql, job_config=_make_params([
        bigquery.ScalarQueryParameter("hour_start", "TIMESTAMP", hour_start),
        bigquery.ScalarQueryParameter("hour_end", "TIMESTAMP", hour_end),
    ])).result():
        current_count = row.article_count

    # Baseline
    baseline_start, baseline_end = _get_baseline_window(now_utc)
    baseline_sql = SPIKE_BASELINE_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID, table=ARTICLE_LOG_TABLE,
        filter_clause=filter_clause,
    )
    mean_count, stddev_count, baseline_hours = 0.0, 0.0, 0
    for row in bq_client.query(baseline_sql, job_config=_make_params([
        bigquery.ScalarQueryParameter("baseline_start", "TIMESTAMP", baseline_start),
        bigquery.ScalarQueryParameter("baseline_end", "TIMESTAMP", baseline_end),
    ])).result():
        mean_count = row.mean_count or 0.0
        stddev_count = row.stddev_count or 0.0
        baseline_hours = row.hourly_data_points or 0

    if baseline_hours < SPIKE_MIN_BASELINE_HOURS:
        print(
            f"[{profile.name}/{label}] spike check skipped — insufficient baseline "
            f"({baseline_hours}/{SPIKE_MIN_BASELINE_HOURS} hourly data points)"
        )
        return

    if stddev_count > 0:
        z_score = (current_count - mean_count) / stddev_count
    else:
        z_score = 0.0 if current_count <= mean_count else float("inf")

    print(
        f"[{profile.name}/{label}] spike check: count={current_count} mean={mean_count:.1f} "
        f"std={stddev_count:.1f} z={z_score:.2f} baseline_hours={baseline_hours}"
    )

    if z_score > SPIKE_Z_THRESHOLD and current_count > SPIKE_MIN_VOLUME:
        if _is_in_cooldown(label):
            print(f"[{profile.name}/{label}] spike suppressed — cooldown active ({SPIKE_COOLDOWN_HOURS}h)")
            return
        print(f">>> SPIKE DETECTED for '{label}' [{profile.name}] <<<")
        _log_spike(label)
        _handle_spike(
            profile, filter_clause, filter_value, label,
            current_count, z_score, hour_start, hour_end,
        )


def _sparkline(values: list[int]) -> str:
    """Return an 8-level block-character sparkline."""
    bars = "▁▂▃▄▅▆▇█"
    max_val = max(values) if values else 0
    if max_val == 0:
        return "▁" * len(values)
    return "".join(bars[round(v / max_val * 7)] for v in values)


def _handle_spike(
    profile: ProfileConfig,
    filter_clause: str,
    filter_value: str,
    label: str,
    volume: int,
    z_score: float,
    hour_start: datetime.datetime,
    hour_end: datetime.datetime,
):
    """Fetch articles, summarize with Gemini, and send Slack + email alerts."""
    def _make_params(extra: list) -> bigquery.QueryJobConfig:
        return bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter("profile_name", "STRING", profile.name),
            bigquery.ScalarQueryParameter("filter_value", "STRING", filter_value),
        ] + extra)

    hour_params = [
        bigquery.ScalarQueryParameter("hour_start", "TIMESTAMP", hour_start),
        bigquery.ScalarQueryParameter("hour_end", "TIMESTAMP", hour_end),
    ]

    sql = SPIKE_ARTICLES_QUERY.format(
        project=PROJECT_ID, dataset=DATASET_ID, table=ARTICLE_LOG_TABLE,
        filter_clause=filter_clause,
    )
    articles = []
    for row in bq_client.query(sql, job_config=_make_params(hour_params)).result():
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
        f'KEYWORD DRIVING TREND: "{label}"\n\n'
        f"AVAILABLE ARTICLES (Full Text):\n{context_block}\n"
        "Explain the trend in one sentence based on the text above."
    )

    system_instruction = (
        "You are an expert senior news editor. A specific keyword has just seen a "
        "statistical spike in news coverage. Your job is to read the provided "
        "full-text articles published during this spike window and synthesize a single, "
        "accurate, declarative sentence explaining WHY this is trending.\n\n"
        "Guidelines:\n"
        "1. Start directly with the narrative — do not use a preamble like 'News is trending because...'.\n"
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
        summary = f"Error generating summary for {label}."

    # Build sparklines
    spark = ""
    tone_spark = ""
    current_tone = 0.0
    tone_arrow = ""
    try:
        spark_start = hour_end - datetime.timedelta(hours=12)
        spark_sql = SPIKE_HOURLY_QUERY.format(
            project=PROJECT_ID, dataset=DATASET_ID, table=ARTICLE_LOG_TABLE,
            filter_clause=filter_clause,
        )
        hourly_vol = {
            row.hour_ts.astimezone(datetime.timezone.utc).replace(minute=0, second=0, microsecond=0): row.article_count
            for row in bq_client.query(spark_sql, job_config=_make_params([
                bigquery.ScalarQueryParameter("window_start", "TIMESTAMP", spark_start),
                bigquery.ScalarQueryParameter("window_end", "TIMESTAMP", hour_end),
            ])).result()
        }
        slots = [
            (hour_end - datetime.timedelta(hours=i)).replace(minute=0, second=0, microsecond=0)
            for i in range(11, -1, -1)
        ]
        spark = _sparkline([hourly_vol.get(slot, 0) for slot in slots])

        # 7-day daily tone sparkline
        today = hour_end.date()
        week_start = datetime.datetime.combine(
            today - datetime.timedelta(days=6), datetime.time.min, tzinfo=datetime.timezone.utc
        )
        day_end_ts = datetime.datetime.combine(
            today + datetime.timedelta(days=1), datetime.time.min, tzinfo=datetime.timezone.utc
        )
        tone_sql = SPIKE_TONE_DAILY_QUERY.format(
            project=PROJECT_ID, dataset=DATASET_ID, table=ARTICLE_LOG_TABLE,
            filter_clause=filter_clause,
        )
        daily_tone = {
            row.day: row.avg_tone
            for row in bq_client.query(tone_sql, job_config=_make_params([
                bigquery.ScalarQueryParameter("week_start", "TIMESTAMP", week_start),
                bigquery.ScalarQueryParameter("day_end", "TIMESTAMP", day_end_ts),
            ])).result()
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
    except Exception as exc:
        print(f"Sparkline fetch error (non-fatal): {exc}")

    # Send Slack alert
    source_links = "\n".join(f"• <{a['url']}|{a['title']}>" for a in articles)
    vol_line = f"*Volume:* {volume}   {spark}   *Z-Score:* {z_score:.2f}" if spark else f"*Volume:* {volume} articles   *Z-Score:* {z_score:.2f}"
    tone_line = f"*Sentiment (7d):* `{tone_spark}` {tone_arrow}  {current_tone:+.1f}" if tone_spark else ""
    if not profile.slack_spike_webhook_secret:
        print(f"[{profile.name}/{label}] No spike webhook configured — skipping Slack alert")
        return
    slack_url = _get_secret(profile.slack_spike_webhook_secret)
    payload = {
        "blocks": [
            {
                "type": "header",
                "text": {"type": "plain_text", "text": f":rotating_light: Spike Detected: {label}"},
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
        print(f"Slack alert sent for '{label}'")

    # Signal-pasteable version
    source_lines = "\n".join(
        f"• {a['title']} — {a['domain']}\n  {a['url']}" for a in articles
    )
    signal_msg = (
        f"🚨 *Spike Detected: {label}*\n\n"
        f"{vol_line}\n\n"
        f"{summary}\n\n"
        f"📰 *Sources:*\n{source_lines}"
    )
    print(f"--- Signal message ---\n{signal_msg}\n--- end ---")

    # Email via Postmark
    if profile.email_recipients:
        source_items = "\n".join(
            f"<li><a href='{a['url']}'>{a['title']}</a> &mdash; {a['domain']}</li>"
            for a in articles
        )
        html_body = f"""\
<h2>&#x1F6A8; Spike Detected: {label}</h2>
<p><strong>Volume:</strong> {volume} articles &nbsp;&nbsp; <strong>Z-Score:</strong> {z_score:.2f}</p>
{"<p><strong>Volume trend:</strong> <code>" + spark + "</code> &nbsp;&nbsp; <strong>Sentiment (7d):</strong> <code>" + tone_spark + "</code> " + tone_arrow + " " + f"{current_tone:+.1f}" + "</p>" if spark or tone_spark else ""}
<p><strong>Summary:</strong><br>{summary}</p>
<h3>Sources</h3>
<ul>
{source_items}
</ul>
"""
        postmark_send_email(
            recipients=profile.email_recipients,
            subject=f"Spike Detected: {label}",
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

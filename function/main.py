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
from google.cloud import bigquery
from google import genai
from google.genai import types

# Allow importing shared config — works both in local dev (parent.parent = project
# root) and Cloud Functions (parent = /workspace, where staging copies live).
_here = Path(__file__).resolve().parent
sys.path.insert(0, str(_here))
sys.path.insert(0, str(_here.parent))
from blocked_domains import build_blocked_url_filter_sql, build_blocked_title_filter_sql
from scripts.article_classifier import (
    classify_articles,
    fetch_exa_texts,
    get_exa_client,
    get_gemini_client,
    get_secret,
)
from scripts.news_analytics import (
    batch_translate_titles,
    build_tranco_rank_sql,
    CURATED_DOMAIN_RANKS,
    GEMINI_NARRATIVE_MODEL,
    GEMINI_LOCATION,
)
from scripts.postmark import send_email as postmark_send_email

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
REGION = os.environ.get("GCP_REGION", "us-central1")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")

SPIKE_Z_THRESHOLD = float(os.environ.get("Z_SCORE_THRESHOLD", "5.0"))
SPIKE_MIN_VOLUME = 5
SPIKE_COOLDOWN_HOURS = 3
SPIKE_MIN_BASELINE_HOURS = 8  # require at least this many hourly data points in baseline

ARTICLE_LOG_TABLE = "article_log"
SPIKE_LOG_TABLE = "spike_log"
TRANCO_TABLE = "tranco_top1m"
# Ingest gate: only keep articles whose (registered) domain ranks at or above
# this Tranco position. Tightened from 5000 to focus on the most authoritative
# sources ("Tier 1"), matching the daily report's share-of-voice tiering.
TRANCO_RANK_CUTOFF = 1000

# Keyword regex for GDELT article matching (shared across all profiles).
# Wrapped in (?i) at the SQL call site so the brand/term alternatives below
# are case-insensitive (matches "OpenAI", "openai", "OPENAI", etc.).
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
# Gemini, Exa, and Secret Manager clients are managed by scripts/article_classifier.
bq_client = bigquery.Client(project=PROJECT_ID)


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
    {tranco_rank_expr}
  FROM gdelt_raw g
        {tranco_joins}
)
SELECT * FROM with_rank
WHERE tranco_rank IS NOT NULL AND tranco_rank <= {rank_cutoff}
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
    elif mode == "daily_digest":
        _run_daily_digest()
    else:
        ingest_all_profiles(PROFILES)
        for profile in PROFILES:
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


def _run_with_timeout(fn, timeout: int, label: str):
    """Run fn() in a worker thread with a timeout. Returns fn()'s result, or
    None on timeout/error — every ingest side-task is non-fatal, so the run
    continues with whatever did complete."""
    ex = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        return ex.submit(fn).result(timeout=timeout)
    except concurrent.futures.TimeoutError:
        print(f"{label} timed out after {timeout}s (non-fatal)")
        return None
    except Exception as exc:
        print(f"{label} error (non-fatal): {exc}")
        return None
    finally:
        ex.shutdown(wait=False)


def _keyword_regex(keyword: str) -> str:
    """GDELT match regex for one keyword. The broad 'artificial intelligence'
    keyword expands to the full AI brand/term alternation; specific org/topic
    keywords match literally."""
    return AI_KEYWORD_REGEX if keyword == "artificial intelligence" else re.escape(keyword)


def _ingest_signature(profile: ProfileConfig) -> tuple:
    """Profiles sharing a keyword set AND a title-block list can share a single
    GDELT scan + Exa fetch + Gemini classification pass."""
    return (
        tuple(sorted(set(profile.keywords))),
        tuple(sorted(profile.blocked_title_keywords)),
    )


def _project_classification(shared: dict[str, dict], profile: ProfileConfig) -> dict[str, dict]:
    """Restrict a shared (combined-entity) classification to one profile's
    entity set. is_about_ai and topic_bucket are profile-independent; the
    primarily_about / entities_mentioned fields are sliced to this profile's
    entities (and primarily_about is dropped when it names another profile's
    entity)."""
    entity_names = set(profile.entities)
    out: dict[str, dict] = {}
    for url, c in shared.items():
        primary = c.get("primarily_about")
        if primary not in entity_names:
            primary = None
        out[url] = {
            "is_about_ai": c.get("is_about_ai", True),
            "primarily_about": primary,
            "entities_mentioned": [e for e in c.get("entities_mentioned", []) if e in entity_names],
            "topic_bucket": c.get("topic_bucket"),
        }
    return out


def ingest_all_profiles(profiles: list[ProfileConfig]):
    """Ingest every profile with the minimum shared work.

    Profiles that ingest the same GDELT firehose (same keywords + title filter)
    are grouped so the expensive scan, Exa text fetch, and Gemini classification
    run ONCE per group rather than once per profile. Today all profiles share the
    'artificial intelligence' firehose, so this collapses 3 GDELT scans / 3 Exa
    fetches / 6 Gemini calls per tick down to 1 / 1 / 1. Only the per-profile
    storage and media-contacts fan-out differ."""
    groups: dict[tuple, list[ProfileConfig]] = {}
    for p in profiles:
        groups.setdefault(_ingest_signature(p), []).append(p)
    for group in groups.values():
        _ingest_group(group)


def _ingest_group(profiles: list[ProfileConfig]):
    """Run one shared GDELT scan + Exa fetch + classification for a group of
    profiles that share keywords and title filters, then fan out storage and
    media-contacts per profile."""
    rep = profiles[0]  # keywords + blocked_title_keywords are identical within a group
    group_names = "+".join(p.name for p in profiles)

    now_utc = datetime.datetime.now(datetime.timezone.utc)
    window_start = now_utc - datetime.timedelta(minutes=15)
    partition_date = window_start.strftime("%Y-%m-%d")
    window_start_int = int(window_start.strftime("%Y%m%d%H%M%S"))
    window_end_int = int(now_utc.strftime("%Y%m%d%H%M%S"))

    keyword_regex = "|".join(dict.fromkeys(_keyword_regex(kw) for kw in rep.keywords))
    tranco_rank_expr, tranco_joins = build_tranco_rank_sql(
        "g", f"{PROJECT_ID}.{DATASET_ID}.{TRANCO_TABLE}"
    )
    gdelt_sql = GDELT_INGEST_QUERY.format(
        partition_date=partition_date,
        window_start_int=window_start_int,
        window_end_int=window_end_int,
        keyword_regex=keyword_regex,
        theme_clause="",
        domain_filter=build_blocked_url_filter_sql(),
        title_filter=build_blocked_title_filter_sql(rep.blocked_title_keywords),
        tranco_rank_expr=tranco_rank_expr,
        tranco_joins=tranco_joins,
        rank_cutoff=TRANCO_RANK_CUTOFF,
    )

    all_articles = []
    for row in bq_client.query(gdelt_sql).result():
        published_at = datetime.datetime.strptime(str(row.DATE), "%Y%m%d%H%M%S").replace(
            tzinfo=datetime.timezone.utc
        )
        all_articles.append({
            "published_at": published_at.isoformat(),
            "title": row.title,
            "url": row.url,
            "domain": row.domain,
            "srclc": _parse_srclc(row.TranslationInfo),
            "v2_tone": row.V2Tone,
            "v2_persons": row.V2Persons,
            "v2_organizations": row.V2Organizations,
            "v2_themes": row.V2Themes,
            "v2_locations": row.V2Locations,
        })

    if not all_articles:
        print(f"[{group_names}] No curated-domain articles in last 15 min")
        return

    # Per-profile dedup; an article is processed if it is new for at least one
    # profile in the group. Fetched once and reused for the fan-out below.
    existing_by_profile = {p.name: _get_existing_urls(p) for p in profiles}
    new_articles = [
        a for a in all_articles
        if any(a["url"] not in existing_by_profile[p.name] for p in profiles)
    ]
    if not new_articles:
        print(f"[{group_names}] {len(all_articles)} articles found, all already logged")
        return
    print(f"[{group_names}] {len(new_articles)} new curated articles to ingest (shared scan)")

    # Translate non-English titles once for the whole group.
    non_english = [a for a in new_articles if a["srclc"] is not None and a.get("title")]
    if non_english:
        gemini_client = get_gemini_client()
        raw_titles = [a["title"] for a in non_english]
        translated = _run_with_timeout(
            lambda: batch_translate_titles(gemini_client, raw_titles), 60, "Translation"
        )
        if translated is not None:
            for a, t in zip(non_english, translated):
                a["title"] = t

    # Fetch full text from Exa once.
    exa_texts = fetch_exa_texts(new_articles)

    # One Gemini pass for the whole group: is_about_ai + topic_bucket +
    # entities (combined across the group) + byline. Classifying against the
    # union of entities lets each profile slice out its own matches afterward.
    combined_entities: dict[str, list[str]] = {}
    for p in profiles:
        combined_entities.update(p.entities)
    shared = _run_with_timeout(
        lambda: classify_articles(
            new_articles, exa_texts, combined_entities or None,
            get_gemini_client(), extract_bylines=True,
        ),
        120, "Classification",
    ) or {}
    ai_count = sum(1 for v in shared.values() if v.get("is_about_ai", True))
    byline_count = sum(1 for v in shared.values() if v.get("author_name"))
    print(f"[{group_names}] Classification: {ai_count}/{len(new_articles)} about AI, "
          f"{byline_count} bylines")

    # Fan out: store + media-contacts per profile.
    for p in profiles:
        existing = existing_by_profile[p.name]
        profile_new = [a for a in new_articles if a["url"] not in existing]
        if not profile_new:
            continue
        keyword = p.keywords[0] if p.keywords else ""
        _save_articles(keyword, p, profile_new, exa_texts, _project_classification(shared, p))

        profile_urls = {a["url"] for a in profile_new}
        bylines = {
            url: {"author_name": c["author_name"], "publication": c.get("publication")}
            for url, c in shared.items()
            if c.get("author_name") and url in profile_urls
        }
        if bylines:
            _upsert_media_contacts(p.name, now_utc, profile_new, bylines)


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


# Article-text fetch and Gemini classification helpers live in
# scripts/article_classifier so the daily-report flow can reuse them.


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
        topic_bucket = classification.get("topic_bucket")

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
            "topic_bucket": topic_bucket,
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
# Media contacts
# ---------------------------------------------------------------------------
# Byline extraction is folded into classify_articles(extract_bylines=True) so
# it rides along on the same Gemini pass as is_about_ai / topic_bucket.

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
        client = get_gemini_client()
        response = client.models.generate_content(
            model=GEMINI_NARRATIVE_MODEL,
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
    slack_url = get_secret(profile.slack_spike_webhook_secret)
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

def _run_daily_digest():
    """Build and send the personalized daily digest to every active subscriber.

    Triggered by the daily-digest-schedule Cloud Scheduler job each morning.
    Reads REDIRECTOR_URI from the function environment (set in terraform from
    the redirector function's URI output).
    """
    from scripts.build_daily_digest import run_for_all_subscribers
    redirector_uri = os.environ.get("REDIRECTOR_URI")
    if not redirector_uri:
        print("ERROR: REDIRECTOR_URI not set; cannot send daily digest.")
        return
    run_for_all_subscribers(
        bq=bq_client,
        redirector_uri=redirector_uri,
        dry_run=False,
    )


def _run_daily_report():
    """Run the daily report for every profile."""
    from scripts.daily_report import run_report_for_profile
    import datetime as _dt
    report_date = _dt.datetime.now(_dt.timezone.utc).date()
    gemini_client = get_gemini_client()
    profiles = sorted(p.stem for p in (_here / "profiles").glob("*.toml"))
    print(f"Running daily reports for profiles: {profiles}")
    for profile_name in profiles:
        run_report_for_profile(profile_name, report_date, bq_client, gemini_client)

    # Google News RSS trial — runs after every profile has finished sending
    # so the trial's network work never delays a user-facing email or Slack
    # delivery. Trial failures are non-fatal.
    try:
        from scripts.news_rss_compare import run_trial_for_ai_news
        run_trial_for_ai_news(report_date, bq_client)
    except Exception as exc:
        print(f"gnews_rss trial failed (non-fatal): {exc}")

from __future__ import annotations

import datetime
import os
import re
import sys
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urlparse
from xml.etree import ElementTree

import requests
from google.cloud import bigquery
from google import genai
from google.genai import types

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from blocked_domains import is_blocked_url
from scripts.news_analytics import GEMINI_FLASH_MODEL, GEMINI_LOCATION

PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")

ATOM_NS = "http://www.w3.org/2005/Atom"

_TAG_RE = re.compile(r"<[^>]+>")


def _strip_html(text: str) -> str:
    return _TAG_RE.sub("", text).strip()


def _extract_domain(url: str) -> str:
    try:
        host = urlparse(url).hostname or ""
        return host.removeprefix("www.")
    except Exception:
        return ""


def fetch_feed_articles(feed_url: str, since: datetime.datetime) -> list[dict]:
    try:
        resp = requests.get(
            feed_url,
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=15,
        )
        resp.raise_for_status()
        raw = resp.text
        raw = re.sub(r"&(?!(amp|lt|gt|quot|apos|#\d+);)", "&amp;", raw)
        root = ElementTree.fromstring(raw)
    except Exception as exc:
        print(f"[feed_ingest] WARNING: could not fetch/parse {feed_url}: {exc}")
        return []

    items = root.findall(".//item")
    atom_mode = False
    if not items:
        items = root.findall(f".//{{{ATOM_NS}}}entry")
        atom_mode = True

    articles = []
    for item in items:
        try:
            if atom_mode:
                title_el = item.find(f"{{{ATOM_NS}}}title")
                title = title_el.text.strip() if title_el is not None and title_el.text else ""

                url = ""
                link_el = item.find(f"{{{ATOM_NS}}}link")
                if link_el is not None:
                    url = link_el.get("href", "") or (link_el.text or "").strip()
                if not url:
                    id_el = item.find(f"{{{ATOM_NS}}}id")
                    url = (id_el.text or "").strip() if id_el is not None else ""

                content_el = item.find(f"{{{ATOM_NS}}}summary")
                content = _strip_html((content_el.text or "") if content_el is not None else "")

                pub_el = item.find(f"{{{ATOM_NS}}}published") or item.find(f"{{{ATOM_NS}}}updated")
                pub_raw = (pub_el.text or "").strip() if pub_el is not None else ""
            else:
                title_el = item.find("title")
                title = title_el.text.strip() if title_el is not None and title_el.text else ""

                link_el = item.find("link")
                url = (link_el.text or "").strip() if link_el is not None else ""

                desc_el = item.find("description")
                content = _strip_html((desc_el.text or "") if desc_el is not None else "")

                pub_el = item.find("pubDate")
                pub_raw = (pub_el.text or "").strip() if pub_el is not None else ""

            published_at = None
            if pub_raw:
                try:
                    published_at = parsedate_to_datetime(pub_raw)
                    if published_at.tzinfo is None:
                        published_at = published_at.replace(tzinfo=datetime.timezone.utc)
                except Exception:
                    try:
                        published_at = datetime.datetime.fromisoformat(pub_raw)
                        if published_at.tzinfo is None:
                            published_at = published_at.replace(tzinfo=datetime.timezone.utc)
                    except Exception:
                        published_at = None

            if published_at is not None and published_at < since:
                continue

            domain = _extract_domain(url)
            articles.append({
                "title": title,
                "url": url,
                "domain": domain,
                "published_at": published_at.isoformat() if published_at else None,
                "content": content[:400],
            })
        except Exception as exc:
            print(f"[feed_ingest] WARNING: skipping item from {feed_url}: {exc}")
            continue

    return articles


def score_articles(
    articles: list[dict],
    topic: str,
    gemini: genai.Client,
    threshold: int = 7,
) -> list[dict]:
    if not articles:
        return []

    batch_size = 20
    scored: list[dict] = []

    for batch_start in range(0, len(articles), batch_size):
        batch = articles[batch_start: batch_start + batch_size]
        numbered = "\n\n".join(
            f"{i + 1}. [{a.get('domain', '')}] {a.get('title', '')}\n  {a.get('content', '')[:150]}"
            for i, a in enumerate(batch)
        )
        prompt = (
            f"Score each article for relevance to {topic} news. "
            "Substantive = new research, policy developments, significant launches, deep analysis. "
            "Noise = minor product updates, press releases, partnership announcements, events listings, job postings.\n\n"
            "Score 1-10:\n"
            "  9-10 = major news or deep analysis\n"
            "  6-8  = solid news worth reading\n"
            "  3-5  = minor update or routine announcement\n"
            "  1-2  = noise\n\n"
            'Return JSON: [{"index": 1, "score": 8, "reason": "one line"}, ...]\n\n'
            f"Articles:\n\n{numbered}"
        )
        try:
            response = gemini.models.generate_content(
                model=GEMINI_FLASH_MODEL,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    temperature=0.0,
                    thinking_config=types.ThinkingConfig(thinking_budget=0),
                ),
            )
            import json
            results = json.loads(response.text)
            score_map = {r["index"]: r for r in results}
            for i, article in enumerate(batch):
                entry = score_map.get(i + 1, {})
                article = dict(article)
                article["relevance_score"] = entry.get("score", 0)
                article["relevance_reason"] = entry.get("reason", "")
                if article["relevance_score"] >= threshold:
                    scored.append(article)
        except Exception as exc:
            print(f"[feed_ingest] WARNING: Gemini scoring failed: {exc}")
            scored.extend(batch)

    return scored


def ingest_profile_feeds(
    feed_urls: list[str],
    profile_name: str,
    topic: str,
    bq: bigquery.Client,
    gemini: genai.Client,
    since: datetime.datetime,
    threshold: int = 7,
    dry_run: bool = False,
) -> list[dict]:
    all_articles: list[dict] = []
    seen_urls: set[str] = set()
    blocked_count = 0

    for feed_url in feed_urls:
        fetched = fetch_feed_articles(feed_url, since)
        for article in fetched:
            url = article.get("url", "")
            if not url or url in seen_urls:
                continue
            if is_blocked_url(url):
                blocked_count += 1
                continue
            seen_urls.add(url)
            all_articles.append(article)

    if blocked_count:
        print(f"[feed_ingest] dropped {blocked_count} article(s) from blocked domains")

    # Deduplicate against article_log
    if all_articles:
        try:
            since_ts = since.isoformat()
            existing_sql = (
                f"SELECT url FROM `{PROJECT_ID}.{DATASET_ID}.article_log` "
                f"WHERE profile = @profile_name AND source = 'rss_feed' AND published_at >= @since_ts"
            )
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("profile_name", "STRING", profile_name),
                    bigquery.ScalarQueryParameter("since_ts", "TIMESTAMP", since_ts),
                ]
            )
            existing_urls = {
                row.url for row in bq.query(existing_sql, job_config=job_config).result()
            }
            all_articles = [a for a in all_articles if a.get("url") not in existing_urls]
        except Exception as exc:
            print(f"[feed_ingest] WARNING: could not query existing URLs: {exc}")

    scored = score_articles(all_articles, topic, gemini, threshold=threshold)
    print(
        f"[feed_ingest] {len(all_articles)} new articles from {len(feed_urls)} feeds, "
        f"{len(scored)} passed threshold {threshold}"
    )

    if not dry_run and scored:
        utc = datetime.timezone.utc
        now_iso = datetime.datetime.now(utc).isoformat()
        rows = []
        for article in scored:
            pub = article.get("published_at") or now_iso
            rows.append({
                "discovered_at": now_iso,
                "keyword": profile_name,
                "published_at": pub,
                "title": article.get("title"),
                "url": article.get("url", ""),
                "source": "rss_feed",
                "exa_text": article.get("content"),
                "domain": article.get("domain"),
                "profile": profile_name,
                "topic": topic,
                "srclc": None,
                "v2_tone": None,
                "v2_persons": None,
                "v2_organizations": None,
                "v2_themes": None,
                "v2_locations": None,
                "topics": [],
                "entities_mentioned": [],
                "primarily_about": None,
            })
        table_ref = f"{PROJECT_ID}.{DATASET_ID}.article_log"
        errors = bq.insert_rows_json(table_ref, rows)
        if errors:
            print(f"[feed_ingest] WARNING: BigQuery insert errors: {errors}")

    return scored

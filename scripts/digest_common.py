"""Shared helpers for digest senders (training, daily, future digests).

Anything that's identical across the training-digest and daily-digest
pipelines lives here: rating-link construction, HTML/text rendering,
impression logging, subscriber lookup, and Postmark FROM resolution.

Per-digest specifics (sampling, scoring, intro copy) stay in the
respective build_*_digest.py orchestrators.
"""

from __future__ import annotations

import datetime
import html
import os
import sys
from pathlib import Path
from urllib.parse import urlencode

from google.cloud import bigquery, secretmanager

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from blocked_domains import build_blocked_url_filter_sql  # noqa: E402
from scripts import postmark as postmark_module  # noqa: E402
from scripts.article_classifier import TOPIC_BUCKETS  # noqa: E402
from scripts.personalization import make_token, story_id_for_url  # noqa: E402

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "news-alerts-486922")
DATASET = "news_alerts"
HMAC_SECRET_NAME = "personalization_hmac_key"
POSTMARK_FROM_SECRET = "postmark_from_address"
RATING_VALUES = ("positive", "neutral", "negative")
EMOJI = {"positive": "👍", "neutral": "😐", "negative": "👎"}
TRANCO_RANK_CUTOFF = 100_000  # quality filter — established sources only


def get_secret(secret_id: str) -> str:
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{PROJECT_ID}/secrets/{secret_id}/versions/latest"
    return client.access_secret_version(
        request={"name": name}
    ).payload.data.decode("UTF-8")


def eligible_articles_cte(interval_sql: str) -> str:
    """SQL body for the shared `eligible` CTE used by the digest builders.

    Emits deduped article_log rows discovered within `interval_sql` (e.g.
    'INTERVAL @hours HOUR' or 'INTERVAL @days DAY') that pass the common
    quality filters: title and topic_bucket present, domain in the Tranco
    top TRANCO_RANK_CUTOFF, and not in BLOCKED_URLS. Callers wrap it in
    `WITH eligible AS ( ... )` and layer their own selection/sampling on top.

    This is the single definition of "a quality candidate" the daily and
    training digests must agree on; keep it here rather than inlined per
    builder so the two can't silently drift.
    """
    return f"""
        SELECT
          a.url,
          ANY_VALUE(a.title) AS title,
          ANY_VALUE(a.domain) AS domain,
          ANY_VALUE(a.topic_bucket) AS topic_bucket
        FROM `{PROJECT_ID}.{DATASET}.article_log` a
        LEFT JOIN `{PROJECT_ID}.{DATASET}.tranco_top1m` t
          ON a.domain = t.domain
        WHERE a.discovered_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), {interval_sql})
          AND a.topic_bucket IS NOT NULL
          AND a.title IS NOT NULL
          AND t.rank IS NOT NULL
          AND t.rank <= {TRANCO_RANK_CUTOFF}
          {build_blocked_url_filter_sql("a.url")}
        GROUP BY a.url
    """


def fetch_active_subscribers(bq: bigquery.Client) -> list[dict]:
    sql = f"""
        SELECT user_id, email, display_name
        FROM `{PROJECT_ID}.{DATASET}.subscribers`
        WHERE status = 'active'
        ORDER BY created_at
    """
    return [dict(r) for r in bq.query(sql).result()]


def build_rating_link(
    redirector_uri: str,
    secret: str,
    user_id: str,
    story_id: str,
    digest_id: str,
    value: str,
) -> str:
    token = make_token(secret, user_id, story_id, digest_id, "rate", value)
    qs = urlencode({
        "u": user_id, "s": story_id, "d": digest_id,
        "a": "rate", "v": value, "t": token,
    })
    base = redirector_uri.rstrip("/")
    return f"{base}/?{qs}"


def render_email(
    subscriber: dict,
    by_bucket: dict[str, list[dict]],
    digest_id: str,
    redirector_uri: str,
    secret: str,
    intro_html: str,
    intro_text: str,
) -> tuple[str, str]:
    """Render an HTML and text body for a single subscriber.

    `by_bucket` is a dict of topic_bucket -> list of story dicts (with
    `url`, `title`, `domain`, `topic_bucket`). Buckets are rendered in
    the canonical TOPIC_BUCKETS order so all subscribers see consistent
    organization regardless of dict iteration.
    """
    user_id = subscriber["user_id"]

    html_parts: list[str] = [intro_html]
    text_parts: list[str] = [intro_text]

    for bucket_name in TOPIC_BUCKETS:
        stories = by_bucket.get(bucket_name, [])
        if not stories:
            continue
        html_parts.append(
            f"<h2 style='margin-top:1.75em;font-size:1.15em;border-bottom:1px solid #eee;"
            f"padding-bottom:0.25em'>{html.escape(bucket_name).title()}</h2>"
        )
        text_parts.append(f"\n## {bucket_name.upper()}\n\n")

        for s in stories:
            sid = story_id_for_url(s["url"])
            links = {
                v: build_rating_link(
                    redirector_uri, secret, user_id, sid, digest_id, v
                )
                for v in RATING_VALUES
            }
            domain = s.get("domain") or ""
            # Domain-feedback link uses the same HMAC scheme but with action
            # 'domain' and the value carrying the domain string itself. Only
            # rendered when we actually know the domain.
            domain_link = ""
            if domain:
                domain_token = make_token(
                    secret, user_id, sid, digest_id, "domain", domain
                )
                domain_qs = urlencode({
                    "u": user_id, "s": sid, "d": digest_id,
                    "a": "domain", "v": domain, "t": domain_token,
                })
                domain_link = f"{redirector_uri.rstrip('/')}/?{domain_qs}"
            # Optional pick-metadata annotations (only present when the
            # caller passed show_scores=True into the picker). Renders as
            # small grey text next to the rating buttons.
            meta_html = s.get("_meta_html") or ""
            meta_text = s.get("_meta_text")
            fewer_html = (
                f" · <a href='{html.escape(domain_link)}' "
                f"style='color:#888;font-size:0.8em;text-decoration:none'>"
                f"fewer from {html.escape(domain)}</a>"
            ) if domain_link else ""
            html_parts.append(
                "<p style='margin:0.5em 0;line-height:1.4'>"
                f"<a href='{html.escape(s['url'])}' style='color:#1a4d8a;text-decoration:none'>"
                f"{html.escape(s['title'])}</a>"
                f" <span style='color:#888;font-size:0.85em'>({html.escape(domain)})</span>"
                "<br>"
                f"<a href='{html.escape(links['positive'])}' "
                f"style='font-size:1.3em;text-decoration:none;margin-right:0.6em'>👍</a>"
                f"<a href='{html.escape(links['neutral'])}' "
                f"style='font-size:1.3em;text-decoration:none;margin-right:0.6em'>😐</a>"
                f"<a href='{html.escape(links['negative'])}' "
                f"style='font-size:1.3em;text-decoration:none'>👎</a>"
                + fewer_html
                + meta_html +
                "</p>"
            )
            meta_suffix = f"  [{meta_text}]" if meta_text else ""
            fewer_text = f"  🚫 fewer from {domain}: {domain_link}\n" if domain_link else ""
            text_parts.append(
                f"- {s['title']} ({domain}){meta_suffix}\n"
                f"  {s['url']}\n"
                f"  👍 {links['positive']}\n"
                f"  😐 {links['neutral']}\n"
                f"  👎 {links['negative']}\n"
                f"{fewer_text}\n"
            )

    html_parts.append(
        "<hr style='margin-top:2em;border:0;border-top:1px solid #eee'>"
        "<p style='color:#888;font-size:0.85em'>"
        "Each rating link is unique to you and to this digest. "
        "Replies to this email aren't monitored."
        "</p>"
    )
    text_parts.append(
        "\n---\nEach rating link is unique to you and to this digest.\n"
    )

    html_body = (
        "<!doctype html><html><head><meta charset='utf-8'>"
        "<meta name='viewport' content='width=device-width,initial-scale=1'>"
        "</head><body style='font-family:-apple-system,BlinkMacSystemFont,"
        "system-ui,sans-serif;max-width:640px;margin:1.5em auto;padding:0 1em;"
        "line-height:1.5;color:#222'>"
        + "".join(html_parts)
        + "</body></html>"
    )
    return html_body, "".join(text_parts)


def insert_impressions(
    bq: bigquery.Client,
    user_id: str,
    digest_id: str,
    by_bucket: dict[str, list[dict]],
    sent_at: str,
):
    rows = []
    position = 1
    for bucket_name in TOPIC_BUCKETS:
        for s in by_bucket.get(bucket_name, []):
            rows.append({
                "sent_at": sent_at,
                "user_id": user_id,
                "story_id": story_id_for_url(s["url"]),
                "url": s["url"],
                "digest_id": digest_id,
                "position": position,
                "topic_bucket": s.get("topic_bucket"),
            })
            position += 1
    if not rows:
        return
    table = f"{PROJECT_ID}.{DATASET}.story_impressions"
    errors = bq.insert_rows_json(table, rows)
    if errors:
        print(f"Impression insert errors for {user_id}: {errors}")


def ensure_postmark_from():
    """postmark.py reads POSTMARK_FROM at module import. If env wasn't
    set, fetch from Secret Manager and patch the cached module value so
    local runs work without manual env setup."""
    if not postmark_module.FROM_ADDRESS:
        postmark_module.FROM_ADDRESS = get_secret(POSTMARK_FROM_SECRET).strip()


def utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat()

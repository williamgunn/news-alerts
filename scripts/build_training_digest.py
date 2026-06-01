"""Build and send the stratified-sample training digest.

For each active subscriber, samples N stories per topic_bucket from the
past D days of article_log, builds an HTML email with HMAC-signed rating
links, sends via Postmark, and logs each (user, story) pair to
story_impressions.

Same sample is used for every recipient on a given send (so ratings are
comparable across users); each recipient gets per-user rating links
because the HMAC token binds the user_id.

Usage:
    python scripts/build_training_digest.py --dry-run --save-html /tmp/preview.html
    python scripts/build_training_digest.py --test-recipient you@you.com
    python scripts/build_training_digest.py
"""

from __future__ import annotations

import argparse
import datetime
import os
import sys
from pathlib import Path

from google.cloud import bigquery

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "news-alerts-486922")
os.environ.setdefault("GCP_PROJECT_ID", PROJECT_ID)

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from blocked_domains import BLOCKED_URLS  # noqa: E402
from scripts import postmark as postmark_module  # noqa: E402
from scripts.article_classifier import TOPIC_BUCKETS  # noqa: E402
from scripts.digest_common import (  # noqa: E402
    DATASET,
    HMAC_SECRET_NAME,
    ensure_postmark_from,
    fetch_active_subscribers,
    get_secret,
    insert_impressions,
    render_email,
    utc_now_iso,
)

TRANCO_RANK_CUTOFF = 100_000

INTRO_HTML_TEMPLATE = (
    "<p>Hi {name},</p>"
    "<p>To start personalizing your digest, please rate as many of the "
    "headlines below as you'd like — 👍 (more like this), 😐 (neutral), "
    "👎 (less like this). The more you rate, the better the recommendations.</p>"
    "<p>You don't need to rate them all. Anything you skip is fine.</p>"
)
INTRO_TEXT_TEMPLATE = (
    "Hi {name},\n\n"
    "To start personalizing your digest, rate any of these headlines using "
    "the links provided. The more you rate, the better the recommendations.\n\n"
)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    p.add_argument("--days", type=int, default=30,
                   help="Sample stories from past N days (default: 30)")
    p.add_argument("--per-bucket", type=int, default=10,
                   help="Stories per topic bucket (default: 10)")
    p.add_argument("--digest-id",
                   help="Override digest_id (default: training-YYYY-MM-DD)")
    p.add_argument("--dry-run", action="store_true",
                   help="Render but don't send emails or log impressions")
    p.add_argument("--save-html",
                   help="Write the first rendered email's HTML to this path")
    p.add_argument("--test-recipient",
                   help="Send to this address only, bypassing the subscribers "
                        "table; impressions are NOT logged in test mode")
    p.add_argument("--redirector-uri",
                   default=os.environ.get("REDIRECTOR_URI"),
                   help="Public URI of the redirector function. Defaults to "
                        "$REDIRECTOR_URI; required when not in --dry-run.")
    return p.parse_args()


def sample_stories_per_bucket(
    bq: bigquery.Client, days: int, per_bucket: int
) -> dict[str, list[dict]]:
    """Stratified random sample: up to per_bucket stories per topic_bucket.

    Quality filter: domain in tranco top TRANCO_RANK_CUTOFF, not in
    BLOCKED_URLS, has a title, has a topic_bucket. Each URL appears once
    even if it was logged under multiple profiles.
    """
    blocked_clauses = " AND ".join(
        f"a.url NOT LIKE '%{d}%'" for d in BLOCKED_URLS
    ) or "TRUE"

    sql = f"""
        WITH eligible AS (
          SELECT
            a.url,
            ANY_VALUE(a.title) AS title,
            ANY_VALUE(a.domain) AS domain,
            ANY_VALUE(a.topic_bucket) AS topic_bucket
          FROM `{PROJECT_ID}.{DATASET}.article_log` a
          LEFT JOIN `{PROJECT_ID}.{DATASET}.tranco_top1m` t
            ON a.domain = t.domain
          WHERE a.discovered_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @days DAY)
            AND a.topic_bucket IS NOT NULL
            AND a.title IS NOT NULL
            AND t.rank IS NOT NULL
            AND t.rank <= @tranco_cutoff
            AND {blocked_clauses}
          GROUP BY a.url
        )
        SELECT url, title, domain, topic_bucket
        FROM (
          SELECT
            url, title, domain, topic_bucket,
            ROW_NUMBER() OVER (PARTITION BY topic_bucket ORDER BY RAND()) AS rn
          FROM eligible
        )
        WHERE rn <= @per_bucket
        ORDER BY topic_bucket, rn
    """
    params = [
        bigquery.ScalarQueryParameter("days", "INT64", days),
        bigquery.ScalarQueryParameter("tranco_cutoff", "INT64", TRANCO_RANK_CUTOFF),
        bigquery.ScalarQueryParameter("per_bucket", "INT64", per_bucket),
    ]
    by_bucket: dict[str, list[dict]] = {}
    rows = bq.query(
        sql, job_config=bigquery.QueryJobConfig(query_parameters=params)
    ).result()
    for r in rows:
        by_bucket.setdefault(r["topic_bucket"], []).append(dict(r))
    return by_bucket


def build_intro(subscriber: dict) -> tuple[str, str]:
    import html as html_lib
    name = subscriber.get("display_name") or "there"
    return (
        INTRO_HTML_TEMPLATE.format(name=html_lib.escape(name)),
        INTRO_TEXT_TEMPLATE.format(name=name),
    )


def main() -> int:
    args = parse_args()

    if not args.dry_run and not args.redirector_uri:
        print("ERROR: --redirector-uri is required (or set REDIRECTOR_URI env var).")
        print("       Get it with: cd terraform && terraform output -raw redirector_uri")
        return 1

    bq = bigquery.Client(project=PROJECT_ID)
    digest_id = args.digest_id or f"training-{datetime.date.today().isoformat()}"

    print(f"digest_id: {digest_id}")
    by_bucket = sample_stories_per_bucket(bq, args.days, args.per_bucket)
    total = sum(len(v) for v in by_bucket.values())
    print(f"\nSampled {total} stories across {len(by_bucket)} non-empty bucket(s):")
    for b in TOPIC_BUCKETS:
        print(f"  {b:<14} {len(by_bucket.get(b, []))}")
    if total == 0:
        print("\nNo stories matched the filters — nothing to send.")
        return 1

    if args.test_recipient:
        subscribers = [{
            "user_id": "test-recipient",
            "email": args.test_recipient,
            "display_name": None,
        }]
        print(f"\nTest mode: sending to {args.test_recipient} only (no impressions logged).")
    else:
        subscribers = fetch_active_subscribers(bq)
        print(f"\nFound {len(subscribers)} active subscriber(s).")

    if not subscribers:
        print("No recipients — nothing to send.")
        return 1

    secret = get_secret(HMAC_SECRET_NAME) if args.redirector_uri else "dry-run-placeholder"
    if not args.dry_run:
        ensure_postmark_from()

    sent_at = utc_now_iso()
    subject = f"News Alerts — Training Digest ({digest_id})"
    redirector_uri = args.redirector_uri or "https://redirector.invalid"

    saved_first = False
    for sub in subscribers:
        intro_html, intro_text = build_intro(sub)
        html_body, text_body = render_email(
            sub, by_bucket, digest_id, redirector_uri, secret,
            intro_html, intro_text,
        )

        if args.save_html and not saved_first:
            Path(args.save_html).write_text(html_body, encoding="utf-8")
            print(f"  Wrote HTML preview to {args.save_html}")
            saved_first = True

        if args.dry_run:
            print(f"  [dry-run] would send to {sub['email']}")
            continue

        postmark_module.send_email([sub["email"]], subject, html_body, text_body)
        if sub["user_id"] != "test-recipient":
            insert_impressions(bq, sub["user_id"], digest_id, by_bucket, sent_at)

    if args.dry_run:
        print("\n--dry-run complete; no emails sent and no impressions logged.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

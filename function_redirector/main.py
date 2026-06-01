"""HTTP redirector for personalization actions.

Endpoint: GET /?u={user_id}&s={story_id}&d={digest_id}&a={action}&v={value}&t={token}

Validates an HMAC token tying all link parameters together, then dispatches
on `a` (action). For v1, only `a=rate` is supported; `a=click` and
`a=unsubscribe` are reserved for future use.

Cloud Function Gen2, HTTP-triggered, public (allUsers invoker). Deployed
alongside the existing news-alerts function via terraform.
"""

import datetime
import html
import os
import sys
from pathlib import Path

import functions_framework
from google.cloud import bigquery, secretmanager

# Make scripts/personalization importable; the deploy script copies the
# scripts/ tree into the function source bundle.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from scripts.personalization import verify_token  # noqa: E402

PROJECT_ID = os.environ["GCP_PROJECT_ID"]
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")
HMAC_SECRET_NAME = os.environ.get(
    "PERSONALIZATION_HMAC_SECRET", "personalization_hmac_key"
)

VALID_RATINGS = {"positive", "neutral", "negative"}
EMOJI = {"positive": "👍", "neutral": "😐", "negative": "👎"}

# Lightweight domain validity check for the a=domain action. Designed to
# reject garbage (empty strings, URLs, spaces) without trying to be a full
# RFC parser — the HMAC has already authenticated this came from a digest
# link, so domain is trusted to be a domain string. Bound the length too.
_DOMAIN_MAX_LEN = 253

bq_client = bigquery.Client(project=PROJECT_ID)

_secret_client: secretmanager.SecretManagerServiceClient | None = None
_hmac_secret_cache: str | None = None


def _get_hmac_secret() -> str:
    """Cache the HMAC key in process memory so we hit Secret Manager once
    per cold start, not once per request."""
    global _secret_client, _hmac_secret_cache
    if _hmac_secret_cache is None:
        if _secret_client is None:
            _secret_client = secretmanager.SecretManagerServiceClient()
        name = (
            f"projects/{PROJECT_ID}/secrets/{HMAC_SECRET_NAME}/versions/latest"
        )
        response = _secret_client.access_secret_version(request={"name": name})
        _hmac_secret_cache = response.payload.data.decode("utf-8")
    return _hmac_secret_cache


def _plain(body: str, status: int):
    return body, status, {"Content-Type": "text/plain; charset=utf-8"}


def _html(body: str, status: int = 200):
    return body, status, {"Content-Type": "text/html; charset=utf-8"}


@functions_framework.http
def main(request):
    if request.method != "GET":
        return _plain("method not allowed", 405)

    args = request.args
    user_id = args.get("u")
    story_id = args.get("s")
    digest_id = args.get("d")
    action = args.get("a")
    value = args.get("v", "")
    token = args.get("t")

    if not all([user_id, story_id, digest_id, action, token]):
        return _plain("missing parameters", 400)

    if not verify_token(
        _get_hmac_secret(), user_id, story_id, digest_id, action, value, token
    ):
        return _plain("invalid token", 403)

    if action == "rate":
        return _handle_rate(user_id, story_id, digest_id, value)
    if action == "domain":
        return _handle_domain(user_id, story_id, digest_id, value)

    return _plain("unknown action", 400)


def _handle_rate(user_id: str, story_id: str, digest_id: str, value: str):
    if value not in VALID_RATINGS:
        return _plain("invalid rating value", 400)

    table_ref = f"{PROJECT_ID}.{DATASET_ID}.ratings"
    row = {
        "rated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "user_id": user_id,
        "story_id": story_id,
        "digest_id": digest_id,
        "rating": value,
    }
    errors = bq_client.insert_rows_json(table_ref, [row])
    if errors:
        # Don't leak BQ internals to public callers.
        print(f"ratings insert errors: {errors}")
        return _plain("temporary error, please try again later", 500)

    return _html(_thanks_page(value))


def _handle_domain(user_id: str, story_id: str, digest_id: str, value: str):
    """Record a "fewer from {domain}" click. The HMAC token already
    authenticated that this domain was offered to this user in this digest,
    so we trust value to be the domain string."""
    if not value or len(value) > _DOMAIN_MAX_LEN or " " in value:
        return _plain("invalid domain value", 400)

    table_ref = f"{PROJECT_ID}.{DATASET_ID}.domain_ratings"
    row = {
        "rated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "user_id": user_id,
        "domain": value,
        "digest_id": digest_id,
        "story_id": story_id,
        "signal": "down",
    }
    errors = bq_client.insert_rows_json(table_ref, [row])
    if errors:
        print(f"domain_ratings insert errors: {errors}")
        return _plain("temporary error, please try again later", 500)

    return _html(_domain_thanks_page(value))


def _domain_thanks_page(domain: str) -> str:
    safe = html.escape(domain)
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Thanks</title>
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI",
            Roboto, system-ui, sans-serif;
            max-width: 480px; margin: 4rem auto; padding: 0 1rem;
            line-height: 1.5; color: #222; }}
    .big {{ font-size: 4rem; text-align: center; margin: 1rem 0; }}
    .muted {{ color: #666; font-size: 0.9rem; }}
  </style>
</head>
<body>
  <div class="big">🚫</div>
  <p>Got it — we'll show fewer stories from <b>{safe}</b>.</p>
  <p class="muted">You can close this tab. The next digest will reflect your feedback.</p>
</body>
</html>"""


def _thanks_page(rating: str) -> str:
    emoji = html.escape(EMOJI.get(rating, rating))
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Thanks</title>
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI",
            Roboto, system-ui, sans-serif;
            max-width: 480px; margin: 4rem auto; padding: 0 1rem;
            line-height: 1.5; color: #222; }}
    .big {{ font-size: 4rem; text-align: center; margin: 1rem 0; }}
    .muted {{ color: #666; font-size: 0.9rem; }}
  </style>
</head>
<body>
  <div class="big">{emoji}</div>
  <p>Thanks — your rating was recorded.</p>
  <p class="muted">You can close this tab. The next digest will reflect your feedback.</p>
</body>
</html>"""

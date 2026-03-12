"""Shared Postmark email helper used by the Cloud Function and daily report."""

import os
import requests

_token_cache: str | None = None
FROM_ADDRESS = os.environ.get("POSTMARK_FROM", "newsalertbot@alerts.metasynthesis.net")


def _get_token() -> str:
    global _token_cache
    if _token_cache is None:
        _token_cache = os.environ.get("POSTMARK_SERVER_TOKEN")
        if not _token_cache:
            from google.cloud import secretmanager
            project = os.environ.get("GCP_PROJECT_ID", "news-alerts-486922")
            client = secretmanager.SecretManagerServiceClient()
            name = f"projects/{project}/secrets/postmark_server_token/versions/latest"
            resp = client.access_secret_version(request={"name": name})
            _token_cache = resp.payload.data.decode("UTF-8")
    return _token_cache


def send_email(
    recipients: list[str],
    subject: str,
    html_body: str,
    text_body: str,
):
    """Send one individual email per recipient via Postmark. Non-fatal on error."""
    if not recipients:
        return
    try:
        token = _get_token()
        headers = {
            "X-Postmark-Server-Token": token,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        sent = 0
        for recipient in recipients:
            resp = requests.post(
                "https://api.postmarkapp.com/email",
                headers=headers,
                json={
                    "From": FROM_ADDRESS,
                    "To": recipient,
                    "Subject": subject,
                    "HtmlBody": html_body,
                    "TextBody": text_body,
                    "MessageStream": "outbound",
                },
                timeout=10,
            )
            if resp.status_code != 200:
                print(f"Postmark error sending to {recipient}: {resp.status_code}: {resp.text}")
            else:
                sent += 1
        print(f"Email sent to {sent}/{len(recipients)} recipient(s) via Postmark")
    except Exception as exc:
        print(f"Postmark error (non-fatal): {exc}")

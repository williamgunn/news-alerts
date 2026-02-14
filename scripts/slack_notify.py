"""Shared Slack notification helper for scripts."""

import requests
from google.cloud import secretmanager

PROJECT_ID = "news-alerts-486922"


def _get_secret(secret_id: str) -> str:
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{PROJECT_ID}/secrets/{secret_id}/versions/latest"
    response = client.access_secret_version(request={"name": name})
    return response.payload.data.decode("UTF-8")


def post_slack_blocks(blocks: list[dict]) -> None:
    """Post a Block Kit message to the configured Slack webhook."""
    slack_url = _get_secret("slack_webhook_url")
    payload = {"blocks": blocks}
    resp = requests.post(slack_url, json=payload, timeout=10)
    if resp.status_code != 200:
        print(f"Slack error {resp.status_code}: {resp.text}")
    else:
        print("Slack notification sent.")

"""Shared Slack notification helper for scripts."""

import requests
from google.cloud import secretmanager

import os
PROJECT_ID = os.environ.get("GCP_PROJECT_ID")


def get_webhook_url(secret_name: str) -> str:
    """Fetch a Slack webhook URL from Secret Manager by secret name."""
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{PROJECT_ID}/secrets/{secret_name}/versions/latest"
    response = client.access_secret_version(request={"name": name})
    return response.payload.data.decode("UTF-8")


def post_slack_blocks(blocks: list[dict], webhook_url: str) -> None:
    """Post a Block Kit message to the given Slack webhook URL."""
    resp = requests.post(webhook_url, json={"blocks": blocks}, timeout=10)
    if resp.status_code != 200:
        print(f"Slack error {resp.status_code}: {resp.text}")
    else:
        print("Slack notification sent.")

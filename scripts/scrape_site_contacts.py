"""One-off: extract contact info from websites listed in a Google Sheet.

Reads the public sheet, iterates rows with a non-empty Website column,
fetches homepage + common contact-page URLs via Exa, extracts emails and
social handles with Gemini, and writes results to a CSV.

Usage:
    python scripts/scrape_site_contacts.py
    python scripts/scrape_site_contacts.py --limit 5
    python scripts/scrape_site_contacts.py --sheet-id <id> --output out.csv
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import sys
import time
from pathlib import Path
from urllib.parse import urlparse

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from exa_py import Exa
from google import genai
from google.cloud import secretmanager
from google.genai import types

from scripts.news_analytics import GEMINI_FLASH_MODEL, GEMINI_LOCATION

PROJECT_ID = os.environ.get("GCP_PROJECT_ID")

SHEET_ID = "1IprK6NhH7Vdd3bWF2wexmCdOfRBurcBtEqNgj-ZmF3Q"
OUTPUT_CSV = Path(__file__).resolve().parent.parent / "site_contacts.csv"

CONTACT_PATHS = ["", "/contact", "/contact-us", "/about", "/about-us", "/connect", "/get-involved"]

OUTPUT_FIELDS = [
    "name", "website", "emails", "facebook", "twitter", "instagram",
    "linkedin", "youtube", "tiktok", "threads", "other_links", "notes",
]


def _get_secret(secret_id: str) -> str:
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{PROJECT_ID}/secrets/{secret_id}/versions/latest"
    return client.access_secret_version(request={"name": name}).payload.data.decode()


def fetch_sheet(sheet_id: str) -> list[dict]:
    url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=csv"
    resp = requests.get(url, allow_redirects=True, timeout=15)
    resp.raise_for_status()
    return list(csv.DictReader(io.StringIO(resp.content.decode("utf-8"))))


def _normalise_website(url: str) -> str:
    url = url.strip()
    if not url:
        return ""
    if not url.startswith(("http://", "https://")):
        url = "https://" + url
    return url.rstrip("/")


def fetch_site_text(exa: Exa, website: str) -> str:
    """Fetch homepage + common contact pages. Concatenates text from all hits."""
    base = _normalise_website(website)
    if not base:
        return ""
    urls = [base + p for p in CONTACT_PATHS]
    try:
        resp = exa.get_contents(urls, text=True)
    except Exception as exc:
        print(f"    get_contents error: {exc}")
        return ""

    chunks = []
    seen_urls = set()
    for r in resp.results:
        if not r.text or len(r.text) < 50:
            continue
        if r.url in seen_urls:
            continue
        seen_urls.add(r.url)
        # Cap each page so the prompt stays bounded
        chunks.append(f"URL: {r.url}\n{r.text[:4000]}")
    return "\n\n---\n\n".join(chunks)


def extract_contacts(gemini: genai.Client, name: str, website: str, text: str) -> dict:
    prompt = (
        "Extract public contact information for this organization from the "
        "fetched web pages below.\n\n"
        f"Organization: {name}\nWebsite: {website}\n\n"
        "Return a JSON object with these keys (use null when absent):\n"
        "- emails: array of email addresses found on the site (deduplicated, lowercased)\n"
        "- facebook: Facebook page or group URL\n"
        "- twitter: Twitter/X handle including the @, or full URL\n"
        "- instagram: Instagram handle including the @, or full URL\n"
        "- linkedin: LinkedIn URL\n"
        "- youtube: YouTube channel URL\n"
        "- tiktok: TikTok handle or URL\n"
        "- threads: Threads handle or URL\n"
        "- other_links: array of other contact/social links worth noting "
        "(Signal, Discord, Slack, Mastodon, Bluesky, Substack, etc.), "
        "formatted as 'platform: handle_or_url'\n"
        "- notes: very short freeform notes (e.g. 'contact form only, no email'), or null\n\n"
        "Only include items actually present in the text. Do not invent handles.\n\n"
        "Page content:\n\n" + (text or "(no content fetched)")
    )
    try:
        response = gemini.models.generate_content(
            model=GEMINI_FLASH_MODEL,
            contents=prompt,
            config=types.GenerateContentConfig(
                max_output_tokens=2048,
                temperature=0.0,
                response_mime_type="application/json",
                thinking_config=types.ThinkingConfig(thinking_budget=0),
            ),
        )
        return json.loads(response.text) or {}
    except Exception as exc:
        print(f"    Gemini error: {exc}")
        return {}


def flatten_for_csv(name: str, website: str, data: dict) -> dict:
    def _join(val):
        if val is None:
            return ""
        if isinstance(val, list):
            return "; ".join(str(v) for v in val if v)
        return str(val)

    return {
        "name": name,
        "website": website,
        "emails": _join(data.get("emails")),
        "facebook": _join(data.get("facebook")),
        "twitter": _join(data.get("twitter")),
        "instagram": _join(data.get("instagram")),
        "linkedin": _join(data.get("linkedin")),
        "youtube": _join(data.get("youtube")),
        "tiktok": _join(data.get("tiktok")),
        "threads": _join(data.get("threads")),
        "other_links": _join(data.get("other_links")),
        "notes": _join(data.get("notes")),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sheet-id", default=SHEET_ID)
    parser.add_argument("--output", default=str(OUTPUT_CSV))
    parser.add_argument("--limit", type=int, default=0, help="Max sites to process (0 = all)")
    args = parser.parse_args()

    if not PROJECT_ID:
        parser.error("GCP_PROJECT_ID must be set")

    print(f"Fetching sheet {args.sheet_id}...")
    rows = fetch_sheet(args.sheet_id)
    sites = [r for r in rows if (r.get("Website") or "").strip()]
    print(f"  {len(rows)} total rows, {len(sites)} with a website")

    if args.limit:
        sites = sites[: args.limit]
        print(f"  Capped at {args.limit}")

    exa = Exa(_get_secret("exa_api_key"))
    gemini = genai.Client(vertexai=True, project=PROJECT_ID, location=GEMINI_LOCATION)

    output_path = Path(args.output)
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=OUTPUT_FIELDS)
        writer.writeheader()

        for i, row in enumerate(sites, 1):
            name = (row.get("Name") or "").strip()
            website = (row.get("Website") or "").strip()
            print(f"[{i}/{len(sites)}] {name} — {website}")

            text = fetch_site_text(exa, website)
            if not text:
                print("    no content fetched")
                writer.writerow(flatten_for_csv(name, website, {"notes": "no content fetched"}))
                f.flush()
                continue

            data = extract_contacts(gemini, name, website, text)
            out = flatten_for_csv(name, website, data)
            summary_bits = [k for k in ("emails", "facebook", "twitter", "instagram", "linkedin") if out[k]]
            print(f"    got: {', '.join(summary_bits) or 'nothing'}")
            writer.writerow(out)
            f.flush()
            time.sleep(0.3)

    print(f"\nWrote {output_path}")


if __name__ == "__main__":
    main()

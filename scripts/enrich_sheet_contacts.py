"""Enrich the PR tracker Google Sheet with Hunter.io data.

For every row where email is empty or N/A, calls the Hunter.io email-finder
API and updates the sheet with any found email, twitter_handle, linkedin_url,
and bio (if currently blank).

Usage:
    python scripts/enrich_sheet_contacts.py --dry-run   # preview only
    python scripts/enrich_sheet_contacts.py             # update the sheet
    python scripts/enrich_sheet_contacts.py --limit 20  # cap API calls
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from scripts.enrich_media_contacts import (
    _get_secret,
    _publication_to_domain as _pub_to_domain_base,
    HUNTER_MIN_SCORE,
)

# Additional overrides not in the base function
_EXTRA_KNOWN = {
    "livemint.com": "livemint.com",
    "livemint": "livemint.com",
    "digital trends": "digitaltrends.com",
    "the conversation": "theconversation.com",
    "nz herald": "nzherald.co.nz",
    "nzherald": "nzherald.co.nz",
    "zdnet": "zdnet.com",
    "the globe and mail": "theglobeandmail.com",
    "globe and mail": "theglobeandmail.com",
    "platformer": "platformer.news",
    "platformer news": "platformer.news",
    "transformer": "transformernews.ai",
    "the dispatch": "thedispatch.com",
    "china talk": "chinatalk.media",
    "unherd": "unherd.com",
    "bureau of investigative journalism": "thebureauinvestigates.com",
    "understanding ai": "understandingai.org",
    "daily mail": "dailymail.co.uk",
    "sky news": "skynews.com",
    "the spectator": "spectator.co.uk",
    "times radio": "thetimes.co.uk",
    "the telegraph": "telegraph.co.uk",
    "telegraph": "telegraph.co.uk",
    "los angeles times": "latimes.com",
    "la times": "latimes.com",
    "nbc": "nbcnews.com",
    "nbc news": "nbcnews.com",
    "mit technology review": "technologyreview.com",
    "the register": "theregister.com",
    "the economic times": "economictimes.indiatimes.com",
    "economic times": "economictimes.indiatimes.com",
    "mint": "livemint.com",
    "the seattle times": "seattletimes.com",
    "seattle times": "seattletimes.com",
    "jerusalem post": "jpost.com",
    "the jerusalem post": "jpost.com",
    "sydney morning herald": "smh.com.au",
    "the sydney morning herald": "smh.com.au",
    "nikkei asia": "asia.nikkei.com",
}


def _publication_to_domain(pub: str | None) -> str | None:
    if not pub:
        return None
    key = pub.strip().lower()
    if key in _EXTRA_KNOWN:
        return _EXTRA_KNOWN[key]
    # If it already looks like a domain, use it directly
    if "." in pub and " " not in pub.strip():
        return pub.strip().lower()
    return _pub_to_domain_base(pub)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
SHEET_ID = ""  # set via --sheet-id CLI arg or fill in here
SHEET_TAB = "media_contacts_ai_news"
HUNTER_API = "https://api.hunter.io/v2/email-finder"

# Column letters in the sheet (1-indexed for Sheets API)
COL = {
    "author_name":        1,
    "publication":        2,
    "email":              3,
    "phone":              4,
    "twitter_handle":     5,
    "linkedin_url":       6,
    "muck_rack_url":      7,
    "bio":                8,
}


# ---------------------------------------------------------------------------
# Sheets helpers
# ---------------------------------------------------------------------------

def _sheets_service():
    import google.auth
    from googleapiclient.discovery import build
    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/spreadsheets"])
    return build("sheets", "v4", credentials=creds)


def read_sheet(service) -> tuple[list[str], list[list]]:
    result = service.spreadsheets().values().get(
        spreadsheetId=SHEET_ID,
        range=f"{SHEET_TAB}!A:R",
    ).execute()
    rows = result.get("values", [])
    headers = rows[0] if rows else []
    return headers, rows[1:]


def col_index(headers: list[str], name: str) -> int:
    """Return 0-based column index, or -1 if not found."""
    try:
        return headers.index(name)
    except ValueError:
        return -1


def update_cells(service, row_number: int, updates: dict[str, str]) -> None:
    """Write individual cell updates for a given 1-based row number."""
    data = []
    for col_name, value in updates.items():
        col_idx = COL.get(col_name)
        if col_idx is None:
            continue
        col_letter = chr(ord("A") + col_idx - 1)
        data.append({
            "range": f"{SHEET_TAB}!{col_letter}{row_number}",
            "values": [[value]],
        })
    if not data:
        return
    service.spreadsheets().values().batchUpdate(
        spreadsheetId=SHEET_ID,
        body={"valueInputOption": "USER_ENTERED", "data": data},
    ).execute()


# ---------------------------------------------------------------------------
# Hunter.io
# ---------------------------------------------------------------------------

def hunter_lookup(first: str, last: str, domain: str, api_key: str) -> dict | None:
    """Call Hunter email-finder. Returns the response dict or None."""
    try:
        resp = requests.get(HUNTER_API, params={
            "first_name": first,
            "last_name": last,
            "domain": domain,
            "api_key": api_key,
        }, timeout=15)
        if resp.status_code == 429:
            print("  [hunter] Rate limited — waiting 60s")
            time.sleep(60)
            resp = requests.get(HUNTER_API, params={
                "first_name": first,
                "last_name": last,
                "domain": domain,
                "api_key": api_key,
            }, timeout=15)
        resp.raise_for_status()
        return resp.json().get("data", {})
    except Exception as exc:
        print(f"  [hunter] ERROR: {exc}")
        return None


def split_name(full_name: str) -> tuple[str, str]:
    parts = full_name.strip().split()
    if len(parts) == 1:
        return parts[0], ""
    return parts[0], " ".join(parts[1:])


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--limit", type=int, default=0, help="Max Hunter API calls (0 = unlimited)")
    parser.add_argument("--sheet-id", default=SHEET_ID, help="Google Sheet ID of the PR tracker")
    args = parser.parse_args()

    if not args.sheet_id:
        parser.error("--sheet-id is required (or set SHEET_ID in the script)")

    # Patch the module-level constant so read_sheet/update_cells use the right ID
    global SHEET_ID
    SHEET_ID = args.sheet_id

    api_key = _get_secret("hunter_api_key")
    service = _sheets_service()

    print("Reading sheet...")
    headers, rows = read_sheet(service)

    email_idx = col_index(headers, "email")
    name_idx = col_index(headers, "author_name")
    pub_idx = col_index(headers, "publication")
    twitter_idx = col_index(headers, "twitter_handle")
    linkedin_idx = col_index(headers, "linkedin_url")
    bio_idx = col_index(headers, "bio")

    # Find rows missing email (row 2 onward in sheet = index 0 in rows list)
    candidates = []
    for i, row in enumerate(rows):
        def cell(idx):
            return row[idx].strip() if idx >= 0 and idx < len(row) else ""
        email = cell(email_idx)
        if not email or email.upper() == "N/A":
            candidates.append((i, row))

    print(f"{len(candidates)} rows without email")
    if args.limit:
        candidates = candidates[:args.limit]
        print(f"Capped at {args.limit}")

    found = skipped = 0
    for i, (row_idx, row) in enumerate(candidates):
        def cell(idx):
            return row[idx].strip() if idx >= 0 and idx < len(row) else ""

        name = cell(name_idx)
        pub = cell(pub_idx)
        sheet_row = row_idx + 2  # 1-based, +1 for header

        domain = _publication_to_domain(pub)
        if not domain:
            print(f"[{i+1}/{len(candidates)}] SKIP {name} ({pub}) — no domain")
            skipped += 1
            continue

        first, last = split_name(name)
        if not last:
            print(f"[{i+1}/{len(candidates)}] SKIP {name} — single name")
            skipped += 1
            continue

        print(f"[{i+1}/{len(candidates)}] {name} @ {domain} ...", end=" ", flush=True)

        if args.dry_run:
            print("(dry-run)")
            continue

        data = hunter_lookup(first, last, domain, api_key)
        if not data:
            print("no response")
            skipped += 1
            continue

        email = data.get("email") or ""
        score = data.get("score") or 0

        if not email or score < HUNTER_MIN_SCORE:
            print(f"no result (score={score})")
            skipped += 1
            continue

        # Build updates — only fill blank fields, never overwrite
        updates: dict[str, str] = {"email": email}

        twitter = data.get("twitter") or ""
        if twitter and not cell(twitter_idx):
            updates["twitter_handle"] = twitter

        linkedin = data.get("linkedin_url") or ""
        if linkedin and not cell(linkedin_idx):
            updates["linkedin_url"] = linkedin

        bio_text = ""
        if isinstance(data.get("sources"), list):
            # Hunter sometimes includes a snippet/description in sources
            pass
        # Hunter email-finder doesn't return bio directly; skip unless present
        bio = data.get("description") or ""
        if bio and not cell(bio_idx):
            updates["bio"] = bio

        update_cells(service, sheet_row, updates)
        extra = ", ".join(k for k in updates if k != "email")
        print(f"✓ {email} (score={score})" + (f" + {extra}" if extra else ""))
        found += 1
        time.sleep(0.5)  # gentle rate limiting

    print(f"\nDone: {found} found, {skipped} skipped, {len(candidates) - found - skipped} no result")


if __name__ == "__main__":
    main()

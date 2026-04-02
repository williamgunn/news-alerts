"""Sync media contacts from a tiered media list into the PR tracker sheet.

Reads both sheets via public CSV export, identifies rows in the source
that don't exist in the destination (matched by email, then by name),
and writes a review CSV of new rows to add.

Usage:
    python scripts/sync_media_contacts.py                    # dry-run, outputs CSV
    python scripts/sync_media_contacts.py --push             # also appends to destination sheet
"""

from __future__ import annotations

import argparse
import csv
import io
import re
import sys
from pathlib import Path

import requests

# ---------------------------------------------------------------------------
# Sheet IDs  (override via --source-sheet-id / --dest-sheet-id CLI args)
# ---------------------------------------------------------------------------
SOURCE_SHEET_ID = ""  # tiered media list sheet ID
SOURCE_GID = ""       # tab GID within source sheet
DEST_SHEET_ID = ""    # PR tracker destination sheet ID

OUTPUT_CSV = Path(__file__).resolve().parent.parent / "new_media_contacts.csv"

# Destination sheet columns (in order), plus signal_handle appended as new column
DEST_COLUMNS = [
    "author_name", "publication", "email", "phone", "twitter_handle",
    "linkedin_url", "muck_rack_url", "bio", "article_url", "article_count",
    "first_seen_at", "last_seen_at", "Inbound contact", "pitched (outbound)?",
    "placed", "Last contacted", "Response?", "signal_handle",
]

# Rows to explicitly exclude by journalist name
EXCLUDED_NAMES = {"nitasha tiku"}

# ---------------------------------------------------------------------------
# Contact field parsing
# ---------------------------------------------------------------------------

_SIGNAL_RE = re.compile(r"[Ss]ignal(?:\s+for\s+tips|\s+at)?[\s:]+(@?\S+)", re.IGNORECASE)
_EMAIL_RE = re.compile(r"[\w.+\-]+@[\w.\-]+\.[a-zA-Z]{2,}")


def parse_contact(contact: str) -> tuple[str, str]:
    """Return (email, signal_handle) extracted from a Contact cell."""
    signal_match = _SIGNAL_RE.search(contact)
    signal = signal_match.group(1).rstrip(".,") if signal_match else ""

    email_match = _EMAIL_RE.search(contact)
    email = email_match.group(0) if email_match else ""

    return email, signal


# ---------------------------------------------------------------------------
# Sheet fetching
# ---------------------------------------------------------------------------

def fetch_csv(sheet_id: str, gid: str | None = None) -> list[dict]:
    url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=csv"
    if gid:
        url += f"&gid={gid}"
    resp = requests.get(url, allow_redirects=True, timeout=15)
    resp.raise_for_status()
    # Force UTF-8 to avoid mis-decoded characters (e.g. ä → Ã¤)
    content = resp.content.decode("utf-8")
    reader = csv.DictReader(io.StringIO(content))
    return list(reader)


# ---------------------------------------------------------------------------
# Matching logic
# ---------------------------------------------------------------------------

def normalise(s: str | None) -> str:
    return (s or "").strip().lower()


def load_destination(rows: list[dict]) -> tuple[set[str], set[str]]:
    emails: set[str] = set()
    names: set[str] = set()
    for row in rows:
        e = normalise(row.get("email"))
        if e:
            emails.add(e)
        n = normalise(row.get("author_name"))
        if n:
            names.add(n)
    return emails, names


def is_section_header(row: dict) -> bool:
    tier = (row.get("Tier") or "").strip()
    journalist = (row.get("Journalist") or "").strip()
    if not journalist:
        return True
    # Bad rows where journalist name is just a number
    if journalist.isdigit():
        return True
    # Section label rows where Tier is not a plain digit
    if tier and not tier.isdigit():
        return True
    return False


def build_new_rows(
    source: list[dict],
    existing_emails: set[str],
    existing_names: set[str],
) -> list[dict]:
    new_rows = []
    for row in source:
        if is_section_header(row):
            continue

        journalist = row.get("Journalist", "").strip()
        affiliation = row.get("Affiliation", "").strip()
        contact_raw = row.get("Contact", "").strip()
        notes = row.get("Notes", "").strip()
        tier = row.get("Tier", "").strip()
        beat = row.get("Beat/Focus", "").strip()
        warmth = row.get("Cold/Warm/Hot", "").strip()

        if normalise(journalist) in EXCLUDED_NAMES:
            continue

        email, signal = parse_contact(contact_raw)

        # Match by email first, then by name
        if email and normalise(email) in existing_emails:
            continue
        if not email and normalise(journalist) in existing_names:
            continue

        new_rows.append({
            "author_name": journalist,
            "publication": affiliation,
            "email": email,
            "phone": "",
            "twitter_handle": "",
            "linkedin_url": "",
            "muck_rack_url": "",
            "bio": notes,
            "article_url": "",
            "article_count": "",
            "first_seen_at": "",
            "last_seen_at": "",
            "Inbound contact": "",
            "pitched (outbound)?": "",
            "placed": "",
            "Last contacted": "",
            "Response?": "",
            "signal_handle": signal,
            # Extra source fields for review only (not pushed to sheet)
            "_tier": tier,
            "_beat": beat,
            "_warmth": warmth,
        })

    return new_rows


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--push", action="store_true", help="Append new rows to destination sheet via Sheets API")
    parser.add_argument("--source-sheet-id", default=SOURCE_SHEET_ID, help="Google Sheet ID of the source (tiered media list)")
    parser.add_argument("--source-gid", default=SOURCE_GID, help="Tab GID within the source sheet")
    parser.add_argument("--dest-sheet-id", default=DEST_SHEET_ID, help="Google Sheet ID of the destination (PR tracker)")
    args = parser.parse_args()

    if not args.source_sheet_id or not args.dest_sheet_id:
        parser.error("--source-sheet-id and --dest-sheet-id are required (or set SOURCE_SHEET_ID/DEST_SHEET_ID in the script)")

    print("Fetching destination sheet...")
    dest_rows = fetch_csv(args.dest_sheet_id)
    existing_emails, existing_names = load_destination(dest_rows)
    print(f"  {len(dest_rows)} existing contacts ({len(existing_emails)} with email)")

    print("Fetching source sheet...")
    source_rows = fetch_csv(args.source_sheet_id, args.source_gid)
    print(f"  {len(source_rows)} rows (including section headers)")

    new_rows = build_new_rows(source_rows, existing_emails, existing_names)
    print(f"\n{len(new_rows)} new contacts to add\n")

    if not new_rows:
        print("Nothing to add.")
        return

    fieldnames = [k for k in new_rows[0].keys() if not k.startswith("_")]
    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(new_rows)
    print(f"Review CSV written to: {OUTPUT_CSV}\n")

    for r in new_rows:
        signal_note = f" [Signal: {r['signal_handle']}]" if r["signal_handle"] else ""
        print(f"  [{r['_tier']}] {r['author_name']} — {r['publication']} <{r['email'] or 'no email'}>{signal_note}")

    if args.push:
        push_to_sheet(new_rows, args.dest_sheet_id)


def push_to_sheet(new_rows: list[dict], dest_sheet_id: str) -> None:
    """Append new rows to the destination sheet via the Google Sheets API."""
    try:
        import google.auth
        from googleapiclient.discovery import build
    except ImportError:
        print("ERROR: google-auth and google-api-python-client are required for --push.")
        print("  pip install google-auth google-api-python-client")
        sys.exit(1)

    creds, _ = google.auth.default(
        scopes=["https://www.googleapis.com/auth/spreadsheets"]
    )
    service = build("sheets", "v4", credentials=creds)

    push_cols = [c for c in DEST_COLUMNS]
    values = [[row.get(col, "") for col in push_cols] for row in new_rows]
    body = {"values": values}
    result = (
        service.spreadsheets()
        .values()
        .append(
            spreadsheetId=dest_sheet_id,
            range="media_contacts_ai_news!A1",
            valueInputOption="USER_ENTERED",
            insertDataOption="INSERT_ROWS",
            body=body,
        )
        .execute()
    )
    updated = result.get("updates", {}).get("updatedRows", 0)
    print(f"Appended {updated} rows to destination sheet.")


if __name__ == "__main__":
    main()

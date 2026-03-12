"""Enrich media_contacts tables with contact info from publication author pages
and Muck Rack profiles.

Two enrichment passes, selected with --source:

  author_page (default)
    For each unenriched journalist:
      1. Extracts domain from article_url
      2. Tries common author page URL patterns (e.g. /author/jane-smith)
      3. Falls back to an Exa search if no direct URL hits
      4. Verifies the author's name appears in the fetched text (guards against
         wrong-author pages from the search fallback)
      5. Uses Gemini to extract email, Twitter handle, LinkedIn URL, bio
      6. Writes to all profile tables the journalist appears in

  muckrack
    For journalists already enriched but missing twitter_handle or muck_rack_url:
      1. Constructs https://muckrack.com/{first-last}
      2. Falls back to an Exa search for their Muck Rack page
      3. Verifies name appears in page text
      4. Uses Gemini to extract contact fields
      5. Updates only NULL fields (never overwrites existing data)

  hunter
    For journalists missing email, ordered by Tranco rank (top-tier outlets first):
      1. Calls Hunter.io email-finder API with first_name, last_name, domain
      2. Accepts results with confidence score >= 70
      3. Updates email only via COALESCE (never overwrites existing)

Deduplicates across profiles: each journalist is fetched once and written
to every table they appear in.

Usage:
    python scripts/enrich_media_contacts.py
    python scripts/enrich_media_contacts.py --source muckrack
    python scripts/enrich_media_contacts.py --source hunter
    python scripts/enrich_media_contacts.py --source hunter --limit 50
    python scripts/enrich_media_contacts.py --source author_page --limit 50
    python scripts/enrich_media_contacts.py --profile ai_companies --dry-run
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import re
import sys
import time
from pathlib import Path
from urllib.parse import urlparse

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from exa_py import Exa
from google.cloud import bigquery, secretmanager
from google import genai
from google.genai import types

from scripts.news_analytics import GEMINI_FLASH_MODEL, GEMINI_LOCATION

PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "news-alerts-486922")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")

ALL_PROFILES = ["ai_news", "ai_companies", "ai_safety"]

# Skip publications where author pages are typically gated or non-English.
SKIP_PUBLICATIONS = {
    "Navbharat Times", "财联社", "日経ビジネス", "Mint", "Livemint", "livemint.com",
    "Moneycontrol", "moneycontrol.com", "The Economic Times", "News18",
    "EL PAÍS", "EL PAÍS Chile", "Le Figaro Magazine", "경향신문", "朝日新聞",
    "経済観察報", "Nikkei", "BBC News Hindi",
}

AUTHOR_URL_PATTERNS = [
    "https://{domain}/author/{slug}",
    "https://{domain}/authors/{slug}",
    "https://{domain}/staff/{slug}",
    "https://{domain}/writer/{slug}",
    "https://{domain}/people/{slug}",
    "https://{domain}/byline/{slug}",
    "https://{domain}/profile/{slug}",
    "https://{domain}/contributor/{slug}",
]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _get_secret(secret_id: str) -> str:
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{PROJECT_ID}/secrets/{secret_id}/versions/latest"
    return client.access_secret_version(request={"name": name}).payload.data.decode()


def _name_to_slug(name: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")


def _domain_from_url(url: str | None) -> str | None:
    if not url:
        return None
    host = urlparse(url).netloc
    return re.sub(r"^www\.", "", host) if host else None


def _author_name_in_text(name: str, text: str) -> bool:
    """Return True if the author's first and last name both appear in the text.
    Uses a loose check (case-insensitive) to avoid rejecting pages that
    abbreviate names slightly."""
    parts = name.lower().split()
    if not parts:
        return False
    text_lower = text.lower()
    # Require at least the last name; if there's a first name, require that too
    last = parts[-1]
    first = parts[0] if len(parts) > 1 else None
    if last not in text_lower:
        return False
    if first and first not in text_lower:
        return False
    return True


# ---------------------------------------------------------------------------
# BigQuery helpers
# ---------------------------------------------------------------------------

def load_unenriched(
    bq: bigquery.Client,
    profiles: list[str],
    limit: int | None,
) -> list[dict]:
    """Journalists where enriched_at IS NULL, deduplicated across profiles."""
    union_parts = [f"""
        SELECT author_name, publication, article_url, '{p}' AS profile
        FROM `{PROJECT_ID}.{DATASET_ID}.media_contacts_{p}`
        WHERE enriched_at IS NULL AND author_name IS NOT NULL
    """ for p in profiles]
    limit_clause = f"LIMIT {limit}" if limit else ""
    sql = f"""
    WITH unioned AS ({" UNION ALL ".join(union_parts)})
    SELECT author_name, publication,
           ANY_VALUE(article_url) AS article_url,
           ARRAY_AGG(DISTINCT profile) AS profiles
    FROM unioned
    GROUP BY author_name, publication
    ORDER BY author_name
    {limit_clause}
    """
    return [
        {"author_name": r.author_name, "publication": r.publication,
         "article_url": r.article_url, "profiles": list(r.profiles)}
        for r in bq.query(sql).result()
    ]


def load_hunter_candidates(
    bq: bigquery.Client,
    profiles: list[str],
    limit: int | None,
) -> list[dict]:
    """Journalists missing email, ordered by Tranco rank (lower = more prominent)."""
    union_parts = [f"""
        SELECT author_name, publication, article_url, '{p}' AS profile
        FROM `{PROJECT_ID}.{DATASET_ID}.media_contacts_{p}`
        WHERE email IS NULL AND author_name IS NOT NULL
    """ for p in profiles]
    limit_clause = f"LIMIT {limit}" if limit else ""
    sql = f"""
    WITH unioned AS ({" UNION ALL ".join(union_parts)}),
    deduped AS (
        SELECT author_name, publication,
               ANY_VALUE(article_url) AS article_url,
               ARRAY_AGG(DISTINCT profile) AS profiles
        FROM unioned
        GROUP BY author_name, publication
    )
    SELECT d.author_name, d.publication, d.article_url, d.profiles,
           COALESCE(t.rank, 999999) AS tranco_rank
    FROM deduped d
    LEFT JOIN `{PROJECT_ID}.{DATASET_ID}.tranco_top1m` t
      ON REGEXP_EXTRACT(d.article_url, r'https?://(?:www\\.)?([^/]+)') = t.domain
    ORDER BY tranco_rank ASC, d.author_name
    {limit_clause}
    """
    return [
        {"author_name": r.author_name, "publication": r.publication,
         "article_url": r.article_url, "profiles": list(r.profiles),
         "tranco_rank": r.tranco_rank}
        for r in bq.query(sql).result()
    ]


def load_muckrack_candidates(
    bq: bigquery.Client,
    profiles: list[str],
    limit: int | None,
) -> list[dict]:
    """Journalists already enriched but missing twitter_handle or muck_rack_url."""
    union_parts = [f"""
        SELECT author_name, publication, article_url, '{p}' AS profile
        FROM `{PROJECT_ID}.{DATASET_ID}.media_contacts_{p}`
        WHERE enriched_at IS NOT NULL
          AND author_name IS NOT NULL
          AND (twitter_handle IS NULL OR muck_rack_url IS NULL)
    """ for p in profiles]
    limit_clause = f"LIMIT {limit}" if limit else ""
    sql = f"""
    WITH unioned AS ({" UNION ALL ".join(union_parts)})
    SELECT author_name, publication,
           ANY_VALUE(article_url) AS article_url,
           ARRAY_AGG(DISTINCT profile) AS profiles
    FROM unioned
    GROUP BY author_name, publication
    ORDER BY author_name
    {limit_clause}
    """
    return [
        {"author_name": r.author_name, "publication": r.publication,
         "article_url": r.article_url, "profiles": list(r.profiles)}
        for r in bq.query(sql).result()
    ]


# ---------------------------------------------------------------------------
# Page fetching
# ---------------------------------------------------------------------------

def fetch_author_page(
    exa: Exa,
    author_name: str,
    domain: str | None,
    publication: str | None,
) -> tuple[str | None, str | None]:
    """Fetch a publication author page. Returns (url, text) or (None, None).

    Verifies the author's name appears in the returned text to guard against
    the search fallback landing on a different author's page.
    """
    if domain:
        slug = _name_to_slug(author_name)
        candidates = [p.format(domain=domain, slug=slug) for p in AUTHOR_URL_PATTERNS]
        try:
            resp = exa.get_contents(candidates[:5], text=True)
            for r in resp.results:
                if r.text and len(r.text) > 200 and _author_name_in_text(author_name, r.text):
                    return r.url, r.text[:3000]
        except Exception as exc:
            print(f"    get_contents error: {exc}")

    # Search fallback — name check is especially important here
    query = f'"{author_name}"'
    if publication:
        query += f" {publication}"
    query += " journalist author bio"
    try:
        resp = exa.search_and_contents(query, num_results=3, text=True)
        for r in resp.results:
            if r.text and len(r.text) > 200 and _author_name_in_text(author_name, r.text):
                return r.url, r.text[:3000]
    except Exception as exc:
        print(f"    search error: {exc}")

    return None, None


def fetch_muckrack_page(
    exa: Exa,
    author_name: str,
) -> tuple[str | None, str | None]:
    """Try muckrack.com/{first-last}, then Exa search. Returns (url, text)."""
    slug = _name_to_slug(author_name)
    # Also try first-last only (drop middle names)
    parts = author_name.lower().split()
    slug_first_last = f"{parts[0]}-{parts[-1]}" if len(parts) >= 2 else slug
    candidates = list(dict.fromkeys([  # deduplicate while preserving order
        f"https://muckrack.com/{slug_first_last}",
        f"https://muckrack.com/{slug}",
    ]))
    try:
        resp = exa.get_contents(candidates, text=True)
        for r in resp.results:
            if r.text and len(r.text) > 200 and _author_name_in_text(author_name, r.text):
                return r.url, r.text[:3000]
    except Exception as exc:
        print(f"    muckrack get_contents error: {exc}")

    # Search fallback
    try:
        resp = exa.search_and_contents(
            f'"{author_name}" site:muckrack.com', num_results=2, text=True
        )
        for r in resp.results:
            if r.text and len(r.text) > 200 and _author_name_in_text(author_name, r.text):
                return r.url, r.text[:3000]
    except Exception as exc:
        print(f"    muckrack search error: {exc}")

    return None, None


# ---------------------------------------------------------------------------
# Gemini extraction
# ---------------------------------------------------------------------------

def extract_contact_info(gemini: genai.Client, batch: list[dict]) -> list[dict]:
    items = [
        f"{i+1}. JOURNALIST: {e['author_name']} ({e.get('publication', '')})\n"
        f"PAGE URL: {e['page_url']}\nPAGE TEXT:\n{e['page_text']}"
        for i, e in enumerate(batch)
    ]
    prompt = (
        "Extract contact and profile information for each journalist from their page.\n\n"
        "For each return:\n"
        "- email: work email address if present, or null\n"
        "- twitter_handle: Twitter/X handle including the @, or null\n"
        "- linkedin_url: full LinkedIn profile URL if present, or null\n"
        "- muck_rack_url: full Muck Rack profile URL if present, or null\n"
        "- bio: 1-2 sentence bio summary of their beat and background, or null\n\n"
        "Return a JSON array:\n"
        '[{"index": 1, "email": null, "twitter_handle": "@jane", '
        '"linkedin_url": null, "muck_rack_url": null, "bio": "Jane covers AI..."}, ...]\n\n'
        "Pages:\n\n" + "\n\n---\n\n".join(items)
    )
    try:
        response = gemini.models.generate_content(
            model=GEMINI_FLASH_MODEL,
            contents=prompt,
            config=types.GenerateContentConfig(
                max_output_tokens=4096,
                temperature=0.0,
                response_mime_type="application/json",
                thinking_config=types.ThinkingConfig(thinking_budget=0),
            ),
        )
        return json.loads(response.text)
    except Exception as exc:
        print(f"  Gemini extraction error: {exc}")
        return []


# ---------------------------------------------------------------------------
# BigQuery writes
# ---------------------------------------------------------------------------

# Author page pass: overwrites all fields
AUTHOR_PAGE_UPDATE_SQL = """
UPDATE `{project}.{dataset}.media_contacts_{profile}`
SET email          = @email,
    twitter_handle = @twitter_handle,
    linkedin_url   = @linkedin_url,
    muck_rack_url  = @muck_rack_url,
    bio            = @bio,
    enriched_at    = @enriched_at
WHERE author_name = @author_name
  AND COALESCE(publication, '') = COALESCE(@publication, '')
"""

# Hunter pass: only writes email, never overwrites existing
HUNTER_UPDATE_SQL = """
UPDATE `{project}.{dataset}.media_contacts_{profile}`
SET email = COALESCE(email, @email)
WHERE author_name = @author_name
  AND COALESCE(publication, '') = COALESCE(@publication, '')
"""

# Muck Rack pass: never overwrites existing non-null values
MUCKRACK_UPDATE_SQL = """
UPDATE `{project}.{dataset}.media_contacts_{profile}`
SET twitter_handle = COALESCE(twitter_handle, @twitter_handle),
    muck_rack_url  = COALESCE(muck_rack_url,  @muck_rack_url),
    email          = COALESCE(email,          @email),
    linkedin_url   = COALESCE(linkedin_url,   @linkedin_url),
    bio            = COALESCE(bio,            @bio)
WHERE author_name = @author_name
  AND COALESCE(publication, '') = COALESCE(@publication, '')
"""


def _run_update(bq: bigquery.Client, sql_template: str, journalist: dict, contact: dict, profiles: list[str]) -> None:
    enriched_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
    for profile in profiles:
        sql = sql_template.format(project=PROJECT_ID, dataset=DATASET_ID, profile=profile)
        params = [
            bigquery.ScalarQueryParameter("author_name", "STRING", journalist["author_name"]),
            bigquery.ScalarQueryParameter("publication", "STRING", journalist.get("publication")),
            bigquery.ScalarQueryParameter("email", "STRING", contact.get("email")),
            bigquery.ScalarQueryParameter("twitter_handle", "STRING", contact.get("twitter_handle")),
            bigquery.ScalarQueryParameter("linkedin_url", "STRING", contact.get("linkedin_url")),
            bigquery.ScalarQueryParameter("muck_rack_url", "STRING", contact.get("muck_rack_url")),
            bigquery.ScalarQueryParameter("bio", "STRING", contact.get("bio")),
        ]
        if "@enriched_at" in sql:
            params.append(bigquery.ScalarQueryParameter("enriched_at", "TIMESTAMP", enriched_at))
        try:
            bq.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=params)).result()
        except Exception as exc:
            print(f"    UPDATE error for '{journalist['author_name']}' in {profile}: {exc}")


def write_enrichment(bq, journalist, contact, profiles, dry_run, sql_template):
    print(
        f"    email={contact.get('email')}  twitter={contact.get('twitter_handle')}  "
        f"muckrack={'yes' if contact.get('muck_rack_url') else 'no'}  "
        f"bio={'yes' if contact.get('bio') else 'no'}"
    )
    if not dry_run:
        _run_update(bq, sql_template, journalist, contact, profiles)


# ---------------------------------------------------------------------------
# Passes
# ---------------------------------------------------------------------------

def run_author_page_pass(bq, exa, gemini, profiles, limit, dry_run):
    journalists = load_unenriched(bq, profiles, limit)
    print(f"Found {len(journalists)} unenriched journalists")

    skipped = fetched = enriched = 0
    BATCH = 10
    pending = []

    def flush():
        nonlocal enriched
        if not pending:
            return
        contacts = extract_contact_info(gemini, [p for _, p in pending])
        cmap = {c["index"] - 1: c for c in contacts}
        for i, (j, page_info) in enumerate(pending):
            write_enrichment(bq, j, cmap.get(i, {}), j["profiles"], dry_run, AUTHOR_PAGE_UPDATE_SQL)
            enriched += 1
        pending.clear()

    for i, j in enumerate(journalists):
        name, pub = j["author_name"], j.get("publication") or ""
        domain = _domain_from_url(j.get("article_url"))

        if pub in SKIP_PUBLICATIONS:
            print(f"[{i+1}/{len(journalists)}] SKIP {name} ({pub})")
            skipped += 1
            if not dry_run:
                write_enrichment(bq, j, {}, j["profiles"], False, AUTHOR_PAGE_UPDATE_SQL)
            continue

        print(f"[{i+1}/{len(journalists)}] {name} ({pub})")
        page_url, page_text = fetch_author_page(exa, name, domain, pub)

        if not page_text:
            print(f"    No author page found")
            if not dry_run:
                write_enrichment(bq, j, {}, j["profiles"], False, AUTHOR_PAGE_UPDATE_SQL)
            skipped += 1
            continue

        fetched += 1
        print(f"    Page: {page_url}")
        pending.append((j, {"author_name": name, "publication": pub, "page_url": page_url, "page_text": page_text}))

        if len(pending) >= BATCH:
            flush()
        time.sleep(0.3)

    flush()
    print(f"\nDone. {len(journalists)} total — {fetched} fetched, {enriched} enriched, {skipped} skipped")


def run_muckrack_pass(bq, exa, gemini, profiles, limit, dry_run):
    journalists = load_muckrack_candidates(bq, profiles, limit)
    print(f"Found {len(journalists)} journalists missing twitter/muckrack")

    found = skipped = enriched = 0
    BATCH = 10
    pending = []

    def flush():
        nonlocal enriched
        if not pending:
            return
        contacts = extract_contact_info(gemini, [p for _, p in pending])
        cmap = {c["index"] - 1: c for c in contacts}
        for i, (j, page_info) in enumerate(pending):
            write_enrichment(bq, j, cmap.get(i, {}), j["profiles"], dry_run, MUCKRACK_UPDATE_SQL)
            enriched += 1
        pending.clear()

    for i, j in enumerate(journalists):
        name, pub = j["author_name"], j.get("publication") or ""

        print(f"[{i+1}/{len(journalists)}] {name} ({pub})")
        page_url, page_text = fetch_muckrack_page(exa, name)

        if not page_text:
            print(f"    No Muck Rack page found")
            skipped += 1
            continue

        found += 1
        print(f"    Page: {page_url}")
        pending.append((j, {"author_name": name, "publication": pub, "page_url": page_url, "page_text": page_text}))

        if len(pending) >= BATCH:
            flush()
        time.sleep(0.3)

    flush()
    print(f"\nDone. {len(journalists)} total — {found} pages found, {enriched} updated, {skipped} not found")


HUNTER_MIN_SCORE = 70

# Syndication/aggregator platforms — the article URL domain doesn't reflect
# where the journalist actually works; we need the publication domain instead.
AGGREGATOR_DOMAINS = {
    "yahoo.com", "msn.com", "apple.news", "news.google.com", "flipboard.com",
    "feedly.com", "smartnews.com", "ground.news", "github.com",
}

# Words to strip when converting a publication name to a guessed domain
_PUB_STRIP = re.compile(
    r"\b(the|a|an|news|media|digital|online|magazine|weekly|daily|times|post|"
    r"journal|review|report|business|technology|tech|global|world|national|"
    r"international|morning|evening|network|channel)\b",
    re.IGNORECASE,
)


def _publication_to_domain(publication: str | None) -> str | None:
    """Best-effort: convert a publication name to a domain for Hunter.io lookup.

    Returns a lowercase domain string like 'reuters.com', or None if we can't
    make a reasonable guess.
    """
    if not publication:
        return None
    pub = publication.strip()

    # Hard-coded for common outlets where guessing would fail
    KNOWN = {
        "reuters": "reuters.com",
        "ap": "apnews.com", "associated press": "apnews.com",
        "cnn": "cnn.com", "cnn business": "cnn.com",
        "bbc": "bbc.com", "bbc news": "bbc.com",
        "the new york times": "nytimes.com", "new york times": "nytimes.com",
        "the washington post": "washingtonpost.com", "washington post": "washingtonpost.com",
        "the wall street journal": "wsj.com", "wall street journal": "wsj.com",
        "the verge": "theverge.com",
        "techcrunch": "techcrunch.com",
        "the information": "theinformation.com",
        "wired": "wired.com",
        "ars technica": "arstechnica.com",
        "mit technology review": "technologyreview.com",
        "politico": "politico.com",
        "bloomberg": "bloomberg.com",
        "fortune": "fortune.com",
        "fast company": "fastcompany.com",
        "axios": "axios.com",
        "semafor": "semafor.com",
        "the atlantic": "theatlantic.com",
        "foreign policy": "foreignpolicy.com",
        "scientific american": "scientificamerican.com",
        "nature": "nature.com",
        "science": "science.org",
        "business insider": "businessinsider.com",
        "insider": "businessinsider.com",
        "engadget": "engadget.com",
        "the guardian": "theguardian.com",
        "financial times": "ft.com",
        "nbc news": "nbcnews.com",
        "abc news": "abcnews.go.com",
        "cbs news": "cbsnews.com",
        "time": "time.com",
        "newsweek": "newsweek.com",
        "slate": "slate.com",
        "vox": "vox.com",
        "yahoo news": None, "yahoo": None, "yahoo.com": None,  # aggregator — no useful domain
    }
    key = pub.lower()
    if key in KNOWN:
        return KNOWN[key]

    # Generic fallback: strip noise words, collapse to one token, append .com
    slug = _PUB_STRIP.sub("", pub).strip()
    slug = re.sub(r"[^a-z0-9]+", "", slug.lower())
    if len(slug) >= 3:
        return f"{slug}.com"
    return None


def run_hunter_pass(bq, profiles, limit, dry_run, api_key):
    journalists = load_hunter_candidates(bq, profiles, limit)
    print(f"Found {len(journalists)} journalists missing email (ordered by Tranco rank)")

    found = skipped = 0
    for i, j in enumerate(journalists):
        name = j["author_name"]
        pub = j.get("publication") or ""
        domain = _domain_from_url(j.get("article_url"))
        rank = j.get("tranco_rank", 999999)
        rank_str = str(rank) if rank < 999999 else "unranked"

        if not domain or domain in AGGREGATOR_DOMAINS:
            # Try to derive domain from the publication name instead
            domain = _publication_to_domain(pub) or domain

        if not domain or domain in AGGREGATOR_DOMAINS:
            print(f"[{i+1}/{len(journalists)}] SKIP {name} ({pub}) — aggregator or no domain")
            skipped += 1
            continue

        parts = name.strip().split()
        first = parts[0] if parts else ""
        last = parts[-1] if len(parts) > 1 else ""
        if not first or not last:
            print(f"[{i+1}/{len(journalists)}] SKIP {name} — can't parse first/last")
            skipped += 1
            continue

        print(f"[{i+1}/{len(journalists)}] {name} ({pub}) domain={domain} rank={rank_str}")

        if dry_run:
            print(f"    [dry-run] would query Hunter: {first} {last} @ {domain}")
            continue

        try:
            resp = requests.get(
                "https://api.hunter.io/v2/email-finder",
                params={
                    "first_name": first,
                    "last_name": last,
                    "domain": domain,
                    "api_key": api_key,
                },
                timeout=10,
            )
            if resp.status_code != 200:
                print(f"    Hunter HTTP {resp.status_code}: {resp.text[:200]}")
                skipped += 1
                continue
            data = resp.json().get("data", {}) or {}
            email = data.get("email")
            score = data.get("score", 0)
        except Exception as exc:
            print(f"    Hunter error: {exc}")
            skipped += 1
            continue

        if email and score >= HUNTER_MIN_SCORE:
            print(f"    email={email} score={score}")
            found += 1
            if not dry_run:
                for profile in j["profiles"]:
                    sql = HUNTER_UPDATE_SQL.format(
                        project=PROJECT_ID, dataset=DATASET_ID, profile=profile
                    )
                    params = [
                        bigquery.ScalarQueryParameter("author_name", "STRING", name),
                        bigquery.ScalarQueryParameter("publication", "STRING", pub or None),
                        bigquery.ScalarQueryParameter("email", "STRING", email),
                    ]
                    try:
                        bq.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=params)).result()
                    except Exception as exc:
                        print(f"    BQ error for {name} in {profile}: {exc}")
        else:
            score_str = f"score={score}" if email else "no match"
            print(f"    No email ({score_str})")
            skipped += 1

        time.sleep(0.2)

    print(f"\nDone. {len(journalists)} total — {found} emails found, {skipped} skipped/not found")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Enrich media_contacts tables")
    parser.add_argument("--source", default="author_page", choices=["author_page", "muckrack", "hunter"],
                        help="Enrichment source (default: author_page)")
    parser.add_argument("--profile", default=None, help="Single profile (default: all)")
    parser.add_argument("--limit", type=int, default=None, help="Max journalists to process")
    parser.add_argument("--dry-run", action="store_true", help="Fetch and extract but don't write back")
    args = parser.parse_args()

    profiles = [args.profile] if args.profile else ALL_PROFILES

    bq = bigquery.Client(project=PROJECT_ID)

    if args.source == "hunter":
        api_key = _get_secret("hunter_api_key")
        run_hunter_pass(bq, profiles, args.limit, args.dry_run, api_key)
    else:
        exa = Exa(_get_secret("exa_api_key"))
        gemini = genai.Client(vertexai=True, project=PROJECT_ID, location=GEMINI_LOCATION)
        if args.source == "author_page":
            run_author_page_pass(bq, exa, gemini, profiles, args.limit, args.dry_run)
        else:
            run_muckrack_pass(bq, exa, gemini, profiles, args.limit, args.dry_run)


if __name__ == "__main__":
    main()

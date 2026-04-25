"""Google News RSS source for daily report Top Stories + the original trial harness.

Two roles:
  1. Production source for Top Stories on profiles listed in PROFILE_GNEWS_QUERIES
     (daily_report.py calls fetch_top_stories_for_profile).
  2. Trial harness that writes GDELT/GNews top-N side-by-side to
     `news_alerts.gnews_trial_results` for offline comparison.

Design decisions:
- Title-only classification. Google News RSS returns wrapper URLs that need
  JavaScript to dereference, so Exa can't fetch real article text. We rely on:
    1. Google News' editorial ranking, which already filters most false
       positives that GDELT keyword matching catches (celebrity-Claude,
       horoscope-Gemini, etc.)
    2. Publisher domain extracted from feedparser's <source> element
    3. Gemini classifying is_about_ai (and primarily_about, for entity profiles)
       from the title alone
- Trust Google News native ranking — no curated-domain rerank.
- Time-filter entries to the last 24h via pubDate.
- Apply blocked_domains.BLOCKED_URLS for parity with GDELT ingestion.
  Path-prefix entries (e.g. "forbes.com/councils") are skipped because
  <source> only exposes the publisher domain.

Public API:
    fetch_gnews_rss(query, limit) -> list[dict]
    select_gnews_top_stories(articles, k=7, entity_config=None) -> list[dict]
    fetch_top_stories_for_profile(profile_name, entity_config, k=7) -> list[dict] | None
    write_trial_results(report_date, gdelt_top, gnews_top) -> None
    run_trial(report_date, gdelt_top) -> list[dict]
    run_trial_for_ai_news(report_date, bq_client) -> None  # called from function/main.py

Run standalone:
    python scripts/news_rss_compare.py --query "artificial intelligence" --limit 100
"""

from __future__ import annotations

import argparse
import datetime
import os
import re
import sys
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urlparse

import feedparser
import requests
from google.cloud import bigquery

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from blocked_domains import BLOCKED_URLS
from scripts.article_classifier import classify_articles

PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")
TRIAL_TABLE = "gnews_trial_results"

GNEWS_RSS_URL = "https://news.google.com/rss/search"
DEFAULT_QUERY = "artificial intelligence"
TOP_N = 7
MAX_AGE_HOURS = 24

# Per-profile Google News RSS queries. Profiles not in this mapping fall back
# to the GDELT-based Top Stories list in daily_report.py (ai_safety currently
# stays on GDELT — the broad "AI safety" query under-indexes long-tail orgs
# like Apollo Research, METR, PauseAI that the GDELT keyword pipeline catches).
PROFILE_GNEWS_QUERIES: dict[str, str] = {
    "ai_news": "artificial intelligence",
    "ai_companies": '"OpenAI" OR "Anthropic" OR "Google DeepMind" OR "xAI"',
}

# For parity with the GDELT side's domain blocklist (applied at ingestion in
# function/main.py), we apply BLOCKED_URLS on the GNews side too. The GDELT
# filter is a substring match against the full DocumentIdentifier URL, so
# entries like "forbes.com/councils" can target a specific URL path. On the
# GNews side we only have the publisher *domain* from feedparser's <source>
# element, so path-prefix entries can't be enforced — we'd have to either
# over-block (drop all of forbes.com) or skip them. We skip path-prefix
# entries to keep the trial fair to GNews; only simple-domain entries are
# enforced. There's currently one path-prefix entry (forbes.com/councils).
_BLOCKED_DOMAINS: tuple[str, ...] = tuple(d for d in BLOCKED_URLS if "/" not in d)

# Stock-pump headlines ("AI stocks to buy", "(NASDAQ:INOD)", Motley-Fool-style
# "Artificial Intelligence (AI) Stock" framing, etc.) sneak past the domain
# blocklist when they're syndicated through legit publishers (theglobeandmail
# reprinting fool.com, for example). These patterns are intentionally narrow
# — they must NOT catch real business news like "Allbirds stock explodes 300%
# after AI pivot" or "Stellantis inks AI deal with Microsoft".
_STOCK_SPAM_TITLE_PATTERNS = (
    # Ticker symbol in parentheses: (NYSE:INOD), (NASDAQ:NVDA), (AMEX:XYZ)
    r"\((?:NYSE|NASDAQ|AMEX|OTC|NYSEARCA|NYSEMKT|TSX|TSXV|LSE|ASX|ETR|FRA):\s*[A-Z]{1,6}\)",
    # "AI stocks to buy / watch / own / consider / hold / avoid"
    # "AI stocks that can / could / should / will / must"
    # "AI stocks set to / poised to / worth buying"
    r"\b(?:AI|artificial\s+intelligence)\s+stocks?\s+(?:to\s+(?:buy|watch|own|consider|hold|avoid)|(?:that|you)\s+(?:can|could|should|will|must)|set\s+to|poised\s+to|worth\s+buying)",
    # Motley-Fool signature: "Artificial Intelligence (AI) Stock" disambiguation
    r"\bartificial\s+intelligence\s*\(AI\)\s*stocks?\b",
    # "best / top / next N AI stocks"
    r"\b(?:next|best|top)\s+\d*\s*ai\s+stocks?\b",
    # Hype markers
    r"\bbuy\s+rating\b",
    r"\bprice\s+target\b",
    r"\bmillionaire[- ]maker\b",
    r"\bcould\s+make\s+you\s+(?:a\s+)?millionaire\b",
)
_STOCK_SPAM_TITLE_RE = re.compile("|".join(_STOCK_SPAM_TITLE_PATTERNS), re.IGNORECASE)


def _is_stock_spam_title(title: str) -> bool:
    """True if the title matches a known stock-pump template.

    Catches Motley-Fool / fool.com-style "AI stocks to buy" pieces and
    ticker-tagged headlines (e.g. "(NASDAQ:INOD)"). Intentionally conservative
    — legit business stories like "Allbirds stock explodes 300% after AI
    pivot" or "Stellantis inks AI deal with Microsoft" must NOT match.
    """
    if not title:
        return False
    return bool(_STOCK_SPAM_TITLE_RE.search(title))


# ---------------------------------------------------------------------------
# RSS fetch + parse
# ---------------------------------------------------------------------------

def fetch_gnews_rss(
    query: str = DEFAULT_QUERY,
    limit: int = 100,
    *,
    fetcher=None,
) -> list[dict]:
    """Fetch the Google News RSS feed for `query` and return ranked articles.

    Returns a list of dicts in feed order (Google's native rank), each with:
        rank: 1-indexed position in the feed
        title: article headline
        url: Google News wrapper URL (clickable; JS-redirects to publisher)
        domain: publisher domain extracted from the <source> element
        published_at: RFC822 string from the feed (or "" if absent)

    `fetcher` is an injection point for tests; if None, uses requests.get.
    """
    params = {
        "q": query,
        "hl": "en-US",
        "gl": "US",
        "ceid": "US:en",
    }
    if fetcher is None:
        resp = requests.get(GNEWS_RSS_URL, params=params, timeout=15)
        resp.raise_for_status()
        body = resp.content
    else:
        body = fetcher(GNEWS_RSS_URL, params)

    parsed = feedparser.parse(body)
    articles: list[dict] = []
    for i, entry in enumerate(parsed.entries[:limit], start=1):
        # The <source> element carries the publisher domain in feedparser
        # as entry.source.href and entry.source.title.
        source_href = ""
        source_title = ""
        src = getattr(entry, "source", None)
        if src is not None:
            source_href = getattr(src, "href", "") or ""
            source_title = getattr(src, "title", "") or ""

        domain = _extract_domain(source_href) or _extract_domain(
            getattr(entry, "link", "")
        )

        articles.append({
            "rank": i,
            "title": getattr(entry, "title", "") or "",
            "url": getattr(entry, "link", "") or "",
            "domain": domain,
            "source_title": source_title,
            "published_at": getattr(entry, "published", "") or "",
        })
    return articles


def _extract_domain(url: str) -> str:
    if not url:
        return ""
    try:
        host = urlparse(url).hostname or ""
        return host.removeprefix("www.")
    except Exception:
        return ""


def _parse_pubdate(s: str) -> datetime.datetime | None:
    """Parse an RFC822 pubDate string into a UTC datetime, or None on failure."""
    if not s:
        return None
    try:
        dt = parsedate_to_datetime(s)
    except (TypeError, ValueError):
        return None
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    return dt.astimezone(datetime.timezone.utc)


def _is_blocked_domain(domain: str) -> bool:
    """True if `domain` matches any simple-domain entry in BLOCKED_URLS.
    Uses substring match to mirror the GDELT side's `LIKE '%entry%'` filter
    (so e.g. 'yahoo.com' blocks 'finance.yahoo.com')."""
    if not domain:
        return False
    return any(b in domain for b in _BLOCKED_DOMAINS)


def _prefilter_articles(
    articles: list[dict],
    *,
    now: datetime.datetime,
    max_age_hours: int = MAX_AGE_HOURS,
) -> list[dict]:
    """Drop articles that fail any of: age > max_age_hours, publisher domain
    matches BLOCKED_URLS, or title matches a stock-pump template.

    Applied before the Gemini classifier so we don't spend tokens on entries
    we're going to throw away.

    Articles with a missing or unparseable pubDate are kept (conservative —
    if Google News surfaced it, we trust the editorial signal even if the
    timestamp is junk)."""
    cutoff = now - datetime.timedelta(hours=max_age_hours)
    out: list[dict] = []
    for a in articles:
        if _is_blocked_domain(a.get("domain", "") or ""):
            continue
        if _is_stock_spam_title(a.get("title", "") or ""):
            continue
        pub = _parse_pubdate(a.get("published_at", "") or "")
        if pub is not None and pub < cutoff:
            continue
        out.append(a)
    return out


# ---------------------------------------------------------------------------
# Top-N selection (title-only is_about_ai filter)
# ---------------------------------------------------------------------------

def select_gnews_top_stories(
    articles: list[dict],
    k: int = TOP_N,
    *,
    classifications: dict[str, dict] | None = None,
    now: datetime.datetime | None = None,
    entity_config: dict[str, list[str]] | None = None,
) -> list[dict]:
    """Filter to the last 24h + unblocked publishers, run title-only Gemini
    is_about_ai classification, drop false matches, and return the first `k`
    survivors in Google News feed order.

    No Exa fetch: Google News wrapper URLs return only "Google News" placeholder
    text from Exa, so there's no body to classify against. Title-only is
    sufficient because Google News' editorial ranking already filters out the
    bulk of false positives that GDELT keyword matching catches.

    When `entity_config` is provided, also requires `primarily_about` to be a
    listed entity — used by entity-filtered profiles (ai_companies) so Top
    Stories only contain articles Gemini judges to be primarily about one of
    the tracked entities.

    `classifications` and `now` are injection points for tests; when None they
    default to a live classify_articles call and the current UTC time.
    """
    if not articles:
        return []

    if now is None:
        now = datetime.datetime.now(datetime.timezone.utc)

    filtered = _prefilter_articles(articles, now=now)
    if not filtered:
        return []

    if classifications is None:
        classifications = classify_articles(filtered, exa_texts={}, entities=entity_config)

    survivors: list[dict] = []
    for a in filtered:
        c = classifications.get(a["url"])
        if c is not None:
            if not c.get("is_about_ai", True):
                continue
            if entity_config and c.get("primarily_about") is None:
                continue
        # Classifier returned no verdict → include (conservative — matches
        # classify_articles' own semantics).
        survivors.append(a)
        if len(survivors) >= k:
            break
    return survivors[:k]


# ---------------------------------------------------------------------------
# Production entry point for daily_report.py
# ---------------------------------------------------------------------------

def fetch_top_stories_for_profile(
    profile_name: str,
    entity_config: dict[str, list[str]] | None = None,
    *,
    k: int = TOP_N,
    limit: int = 100,
) -> list[dict] | None:
    """Return Google News top-k for this profile, or None if not GNews-backed.

    Profiles opt in by appearing in PROFILE_GNEWS_QUERIES. For entity-filtered
    profiles, pass entity_config to also require primarily_about classification.

    Returns None for profiles not configured for GNews (daily_report.py falls
    back to the GDELT-ranked list in that case). On fetch failure, also returns
    None so the caller falls back rather than producing an empty report.
    """
    query = PROFILE_GNEWS_QUERIES.get(profile_name)
    if query is None:
        return None
    try:
        articles = fetch_gnews_rss(query=query, limit=limit)
    except Exception as exc:
        print(f"[gnews] fetch failed for profile={profile_name}: {exc} — falling back to GDELT")
        return None
    return select_gnews_top_stories(articles, k=k, entity_config=entity_config)


# ---------------------------------------------------------------------------
# BigQuery write
# ---------------------------------------------------------------------------

def write_trial_results(
    report_date: datetime.date,
    gdelt_top: list[dict],
    gnews_top: list[dict],
    *,
    bq_client: bigquery.Client | None = None,
) -> None:
    """Append today's GDELT and GNews top stories side-by-side to the trial
    table for offline tally. Each article becomes one row tagged with source.
    """
    if bq_client is None:
        bq_client = bigquery.Client(project=PROJECT_ID)

    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    rows: list[dict] = []
    for source_label, top in (("gdelt", gdelt_top), ("gnews_rss", gnews_top)):
        for i, a in enumerate(top, start=1):
            rows.append({
                "report_date": report_date.isoformat(),
                "source": source_label,
                "rank": i,
                "title": a.get("title") or "",
                "url": a.get("url") or "",
                "domain": a.get("domain") or "",
                "created_at": now_iso,
            })
    if not rows:
        print("[gnews_trial] no rows to write")
        return

    table_ref = f"{PROJECT_ID}.{DATASET_ID}.{TRIAL_TABLE}"
    errors = bq_client.insert_rows_json(table_ref, rows)
    if errors:
        print(f"[gnews_trial] WARNING: BigQuery insert errors: {errors}")
    else:
        print(f"[gnews_trial] wrote {len(rows)} rows to {TRIAL_TABLE}")


# ---------------------------------------------------------------------------
# Daily-report integration entry point
# ---------------------------------------------------------------------------

def run_trial(
    report_date: datetime.date,
    gdelt_top: list[dict],
    *,
    query: str = DEFAULT_QUERY,
    limit: int = 100,
    k: int = TOP_N,
    bq_client: bigquery.Client | None = None,
) -> list[dict]:
    """End-to-end: fetch GNews RSS, classify by title, select top-k, write
    both lists to BigQuery, and return the GNews top-k for logging."""
    print(f"[gnews_trial] fetching RSS for query={query!r}")
    articles = fetch_gnews_rss(query=query, limit=limit)
    print(f"[gnews_trial] {len(articles)} RSS entries")

    gnews_top = select_gnews_top_stories(articles, k=k)
    print(f"[gnews_trial] {len(gnews_top)} top stories after is_about_ai filter")

    write_trial_results(report_date, gdelt_top, gnews_top, bq_client=bq_client)
    return gnews_top


def run_trial_for_ai_news(
    report_date: datetime.date,
    bq_client: bigquery.Client,
    *,
    k: int = TOP_N,
) -> None:
    """Self-contained trial entry point for the daily report dispatch.

    Re-queries today's ai_news articles from article_log, ranks them with the
    same curated-domain ranking the user-facing report uses, takes the top-k
    as the GDELT side, then runs the GNews RSS trial and writes both lists to
    BigQuery.

    Designed to be called from function/main.py::_run_daily_report AFTER the
    profile loop completes — that way no user-facing email or Slack delivery
    is delayed by the trial's network work.
    """
    # Local imports avoid pulling daily_report into news_rss_compare's import
    # graph for tests / standalone CLI use.
    from scripts.daily_report import _rank_articles, load_articles_from_log

    articles = load_articles_from_log(
        bq_client, "ai_news", report_date, entity_filter=False
    )
    if not articles:
        print(f"[gnews_trial] no ai_news articles for {report_date}; skipping trial")
        return

    ranked = _rank_articles(articles)
    gdelt_top = [a for a in ranked[:k] if a.get("title")]
    print(f"[gnews_trial] gdelt top: {len(gdelt_top)} stories")

    run_trial(report_date, gdelt_top, k=k, bq_client=bq_client)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Run the Google News RSS trial harness standalone."
    )
    parser.add_argument("--query", default=DEFAULT_QUERY)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--top", type=int, default=TOP_N)
    parser.add_argument(
        "--no-write", action="store_true",
        help="Skip the BigQuery write — just print the top stories.",
    )
    args = parser.parse_args()

    articles = fetch_gnews_rss(query=args.query, limit=args.limit)
    print(f"Fetched {len(articles)} RSS entries")
    top = select_gnews_top_stories(articles, k=args.top)
    print(f"\nTop {len(top)} (is_about_ai filtered):")
    for a in top:
        print(f"  {a['rank']:>3}. {a['title']}  —  {a['domain']}")
        print(f"       {a['url']}")

    if not args.no_write:
        write_trial_results(datetime.date.today(), [], top)


if __name__ == "__main__":
    main()

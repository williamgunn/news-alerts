# Canonical blocklists for all news ingest pipelines.
# Used by: function/main.py (GDELT spike detection — SQL filter at query time),
#          scripts/feed_ingest.py (RSS/GNews ingest — Python filter at fetch time),
#          scripts/daily_report.py, scripts/news_analytics.py (battle cards).

BLOCKED_URLS = [
    "finance.yahoo.com",
    "fool.com",
    "tickerreport.com",
    "themarketsdaily.com",
    "dailypolitical.com",
    "finanznachrichten.de",
    "investorplace.com",
    "insidermonkey.com",
    "247wallst.com",
    "stocknews.com",
    "stocktitan.net",
    "marketbeat.com",
    "zacks.com",
    "gurufocus.com",
    "quiverquant.com",
    "aol.com",
    "prnewswire.com",
    "openpr.com",
    "digg.com",
    "forbes.com/councils",
]


def build_blocked_title_filter_sql(keywords: list[str] = ()) -> str:
    """Return a SQL AND clause that excludes articles whose title contains
    any of the given keywords. Case-insensitive match against the Extras field
    (which contains the GDELT PAGE_TITLE).

    Keywords come from each profile's blocked_title_keywords config field.
    Returns an empty string if no keywords are provided.
    """
    if not keywords:
        return ""
    pattern = "|".join(keywords)
    return f"AND NOT REGEXP_CONTAINS(LOWER(Extras), r'{pattern}')"


def build_blocked_url_filter_sql(column: str = "DocumentIdentifier"):
    """Return a SQL AND clause that excludes all blocked domains.

    `column` is the URL-bearing column to match against — defaults to GDELT's
    `DocumentIdentifier`; digest queries pass `a.url` (article_log). Suitable
    for inserting into a BigQuery WHERE clause, e.g.:
        WHERE _PARTITIONTIME = ...
          {domain_filter}
    Returns an empty string when the blocklist is empty.
    """
    if not BLOCKED_URLS:
        return ""
    conditions = " AND ".join(
        f"{column} NOT LIKE '%{d}%'" for d in BLOCKED_URLS
    )
    return f"AND {conditions}"


def is_blocked_url(url: str) -> bool:
    """Python equivalent of build_blocked_url_filter_sql's match.

    Uses the same substring semantics as the SQL filter (`url LIKE '%X%'`),
    so the GDELT and RSS ingest paths agree on what counts as blocked. Used
    by ingest paths that don't go through BigQuery (e.g. scripts/feed_ingest.py)
    to drop articles before they're written to article_log.
    """
    if not url:
        return False
    return any(pattern in url for pattern in BLOCKED_URLS)

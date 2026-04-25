# Canonical blocklists for all GDELT pipelines.
# Used by: function/main.py (spike detection), scripts/daily_report.py,
#          scripts/news_analytics.py (battle cards).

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


def build_blocked_url_filter_sql():
    """Return a SQL AND clause that excludes all blocked domains.

    Suitable for inserting into a BigQuery WHERE clause, e.g.:
        WHERE _PARTITIONTIME = ...
          {domain_filter}
    """
    if not BLOCKED_URLS:
        return ""
    conditions = " AND ".join(
        f"DocumentIdentifier NOT LIKE '%{d}%'" for d in BLOCKED_URLS
    )
    return f"AND {conditions}"

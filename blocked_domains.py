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
    "marketbeat.com",
    "zacks.com",
    "gurufocus.com",
    "aol.com",
    "prnewswire.com",
    "digg.com",
    "forbes.com/councils",
]


# Title keywords that indicate non-news content to exclude.
# Matched case-insensitively against the GDELT Extras field (contains PAGE_TITLE).
BLOCKED_TITLE_KEYWORDS = [
    "horoscope",
    "horóscopo",
    "zodiac sign",
    "astrology",
]


def build_blocked_title_filter_sql():
    """Return a SQL AND clause that excludes articles whose title contains
    any blocked keyword. Case-insensitive match against the Extras field.

    Suitable for inserting into a BigQuery WHERE clause alongside
    build_blocked_url_filter_sql().
    """
    if not BLOCKED_TITLE_KEYWORDS:
        return ""
    pattern = "|".join(BLOCKED_TITLE_KEYWORDS)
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

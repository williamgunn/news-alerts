# Canonical list of domains to exclude from all GDELT pipelines.
# Used by: function/main.py (spike detection), scripts/daily_report.py,
#          scripts/news_analytics.py (battle cards).

BLOCKED_DOMAINS = [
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


def build_domain_filter_sql():
    """Return a SQL AND clause that excludes all blocked domains.

    Suitable for inserting into a BigQuery WHERE clause, e.g.:
        WHERE _PARTITIONTIME = ...
          {domain_filter}
    """
    if not BLOCKED_DOMAINS:
        return ""
    conditions = " AND ".join(
        f"DocumentIdentifier NOT LIKE '%{d}%'" for d in BLOCKED_DOMAINS
    )
    return f"AND {conditions}"

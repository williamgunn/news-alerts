"""Offline tests for scripts/news_rss_compare.

All network access (Google News RSS, redirect resolution, Exa, Gemini) and the
BigQuery client are mocked, so this runs without credentials.

Run with: pytest tests/test_news_rss_compare.py
"""

from __future__ import annotations

import datetime
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts import news_rss_compare
from scripts.news_rss_compare import (
    MAX_AGE_HOURS,
    TOP_N,
    _is_stock_spam_title,
    _prefilter_articles,
    fetch_gnews_rss,
    select_gnews_top_stories,
    write_trial_results,
)


# ---------------------------------------------------------------------------
# Fixture: a tiny Google News-style RSS document
# ---------------------------------------------------------------------------

GNEWS_RSS_FIXTURE = b"""<?xml version="1.0" encoding="UTF-8"?>
<rss xmlns:media="http://search.yahoo.com/mrss/" version="2.0">
<channel>
<title>"artificial intelligence" - Google News</title>
<link>https://news.google.com/search?q=artificial+intelligence</link>
<description>Google News</description>
<item>
  <title>OpenAI ships new model</title>
  <link>https://news.google.com/rss/articles/CBM1ABCDE</link>
  <pubDate>Fri, 10 Apr 2026 14:00:00 GMT</pubDate>
  <source url="https://www.theverge.com">The Verge</source>
</item>
<item>
  <title>Anthropic launches Claude update</title>
  <link>https://news.google.com/rss/articles/CBM2FGHIJ</link>
  <pubDate>Fri, 10 Apr 2026 13:30:00 GMT</pubDate>
  <source url="https://techcrunch.com">TechCrunch</source>
</item>
<item>
  <title>Celebrity Claude Van Damme spotted at premiere</title>
  <link>https://news.google.com/rss/articles/CBM3KLMNO</link>
  <pubDate>Fri, 10 Apr 2026 12:00:00 GMT</pubDate>
  <source url="https://tmz.com">TMZ</source>
</item>
<item>
  <title>Google announces Gemini 4 preview</title>
  <link>https://news.google.com/rss/articles/CBM4PQRST</link>
  <pubDate>Fri, 10 Apr 2026 11:00:00 GMT</pubDate>
  <source url="https://www.wired.com">Wired</source>
</item>
</channel>
</rss>
"""


# ---------------------------------------------------------------------------
# fetch_gnews_rss
# ---------------------------------------------------------------------------

def _fake_fetcher(_url, _params):
    return GNEWS_RSS_FIXTURE


def test_fetch_gnews_rss_parses_in_feed_order():
    articles = fetch_gnews_rss(fetcher=_fake_fetcher)
    assert len(articles) == 4
    assert [a["rank"] for a in articles] == [1, 2, 3, 4]
    assert articles[0]["title"] == "OpenAI ships new model"
    assert articles[3]["title"] == "Google announces Gemini 4 preview"


def test_fetch_gnews_rss_extracts_domain_from_source():
    articles = fetch_gnews_rss(fetcher=_fake_fetcher)
    assert articles[0]["domain"] == "theverge.com"
    assert articles[1]["domain"] == "techcrunch.com"
    assert articles[2]["domain"] == "tmz.com"
    assert articles[3]["domain"] == "wired.com"


def test_fetch_gnews_rss_returns_wrapper_url():
    """Before resolve_all() runs, link should be the Google News wrapper."""
    articles = fetch_gnews_rss(fetcher=_fake_fetcher)
    for a in articles:
        assert a["url"].startswith("https://news.google.com/rss/articles/")


def test_fetch_gnews_rss_respects_limit():
    articles = fetch_gnews_rss(fetcher=_fake_fetcher, limit=2)
    assert len(articles) == 2
    assert articles[-1]["rank"] == 2


# ---------------------------------------------------------------------------
# select_gnews_top_stories
# ---------------------------------------------------------------------------

def _articles_for_selection():
    """Articles use Google News wrapper URLs (we no longer resolve them)."""
    return [
        {"rank": 1, "title": "OpenAI ships new model",
         "url": "https://news.google.com/rss/articles/A", "domain": "theverge.com"},
        {"rank": 2, "title": "Anthropic launches Claude update",
         "url": "https://news.google.com/rss/articles/B", "domain": "techcrunch.com"},
        {"rank": 3, "title": "Celebrity Claude Van Damme spotted",
         "url": "https://news.google.com/rss/articles/C", "domain": "tmz.com"},
        {"rank": 4, "title": "Google announces Gemini 4 preview",
         "url": "https://news.google.com/rss/articles/D", "domain": "wired.com"},
    ]


def test_select_top_stories_drops_non_ai_articles():
    """Articles classified is_about_ai==False are dropped from the top-N cut."""
    articles = _articles_for_selection()
    classifications = {
        "https://news.google.com/rss/articles/A":
            {"is_about_ai": True, "primarily_about": None, "entities_mentioned": []},
        "https://news.google.com/rss/articles/B":
            {"is_about_ai": True, "primarily_about": None, "entities_mentioned": []},
        "https://news.google.com/rss/articles/C":
            {"is_about_ai": False, "primarily_about": None, "entities_mentioned": []},
        "https://news.google.com/rss/articles/D":
            {"is_about_ai": True, "primarily_about": None, "entities_mentioned": []},
    }
    top = select_gnews_top_stories(articles, k=7, classifications=classifications)
    titles = [a["title"] for a in top]
    assert "Celebrity Claude Van Damme spotted" not in titles
    assert len(top) == 3


def test_select_top_stories_preserves_feed_order():
    """Survivors must come back in the order Google News ranked them."""
    articles = _articles_for_selection()
    classifications = {
        a["url"]: {"is_about_ai": True, "primarily_about": None, "entities_mentioned": []}
        for a in articles
    }
    top = select_gnews_top_stories(articles, k=7, classifications=classifications)
    assert [a["rank"] for a in top] == [1, 2, 3, 4]


def test_select_top_stories_respects_k():
    articles = _articles_for_selection()
    classifications = {
        a["url"]: {"is_about_ai": True, "primarily_about": None, "entities_mentioned": []}
        for a in articles
    }
    top = select_gnews_top_stories(articles, k=2, classifications=classifications)
    assert len(top) == 2
    assert [a["rank"] for a in top] == [1, 2]


def test_select_top_stories_keeps_unclassified_articles():
    """If the classifier returned no verdict for an article, keep it
    (matches the conservative default in classify_articles)."""
    articles = _articles_for_selection()
    classifications = {}  # nothing classified
    top = select_gnews_top_stories(articles, k=7, classifications=classifications)
    assert len(top) == 4


def test_select_top_stories_empty_input():
    assert select_gnews_top_stories([], k=7) == []


def test_select_top_stories_classifies_with_empty_exa_texts(monkeypatch):
    """Live path should call classify_articles with exa_texts={} (title-only)."""
    articles = _articles_for_selection()
    captured = {}

    def fake_classify(arts, exa_texts, entities=None):
        captured["exa_texts"] = exa_texts
        captured["entities"] = entities
        return {a["url"]: {"is_about_ai": True} for a in arts}

    monkeypatch.setattr(news_rss_compare, "classify_articles", fake_classify)

    top = select_gnews_top_stories(articles, k=7)
    assert captured["exa_texts"] == {}
    assert captured["entities"] is None
    assert len(top) == 4


def test_select_top_stories_entity_filter_drops_unassigned(monkeypatch):
    """When entity_config is provided, articles with primarily_about=None
    must be dropped even if is_about_ai=True."""
    articles = _articles_for_selection()

    def fake_classify(arts, exa_texts, entities=None):
        # First half gets assigned to OpenAI; second half is_about_ai=True
        # but primarily_about=None (generic AI article, not about a tracked entity).
        out = {}
        for i, a in enumerate(arts):
            if i < 2:
                out[a["url"]] = {"is_about_ai": True, "primarily_about": "OpenAI"}
            else:
                out[a["url"]] = {"is_about_ai": True, "primarily_about": None}
        return out

    monkeypatch.setattr(news_rss_compare, "classify_articles", fake_classify)

    top = select_gnews_top_stories(
        articles, k=7, entity_config={"OpenAI": ["openai"]}
    )
    assert len(top) == 2
    assert all(a["url"] in {arts["url"] for arts in articles[:2]} for a in top)


# ---------------------------------------------------------------------------
# fetch_top_stories_for_profile (production dispatch)
# ---------------------------------------------------------------------------

def test_fetch_top_stories_for_profile_returns_none_for_unconfigured():
    """Profiles not in PROFILE_GNEWS_QUERIES (e.g. ai_safety) return None so
    daily_report falls back to GDELT."""
    assert news_rss_compare.fetch_top_stories_for_profile("ai_safety") is None
    assert news_rss_compare.fetch_top_stories_for_profile("nonexistent") is None


def test_fetch_top_stories_for_profile_dispatches_configured_profile(monkeypatch):
    """Configured profiles should hit fetch_gnews_rss with the profile's query
    and pass entity_config through to select_gnews_top_stories."""
    captured = {}

    def fake_fetch(query, limit=100, **kw):
        captured["query"] = query
        return [
            {"rank": 1, "title": "OpenAI drops GPT-6",
             "url": "https://news.google.com/x", "domain": "theverge.com",
             "source_title": "The Verge",
             "published_at": _rfc822(datetime.datetime.now(datetime.timezone.utc))},
        ]

    def fake_select(articles, k=7, *, entity_config=None, **kw):
        captured["k"] = k
        captured["entity_config"] = entity_config
        return articles[:k]

    monkeypatch.setattr(news_rss_compare, "fetch_gnews_rss", fake_fetch)
    monkeypatch.setattr(news_rss_compare, "select_gnews_top_stories", fake_select)

    entities = {"OpenAI": ["openai"]}
    top = news_rss_compare.fetch_top_stories_for_profile(
        "ai_companies", entities, k=5,
    )
    assert captured["query"] == news_rss_compare.PROFILE_GNEWS_QUERIES["ai_companies"]
    assert captured["k"] == 5
    assert captured["entity_config"] is entities
    assert len(top) == 1


def test_fetch_top_stories_for_profile_returns_none_on_fetch_failure(monkeypatch):
    """If fetch_gnews_rss raises, return None so daily_report falls back to GDELT."""
    def boom(query, limit=100, **kw):
        raise RuntimeError("network down")

    monkeypatch.setattr(news_rss_compare, "fetch_gnews_rss", boom)

    result = news_rss_compare.fetch_top_stories_for_profile("ai_news")
    assert result is None


def test_top_n_constant_guard():
    """Guard against accidental change to the trial Top Stories cut."""
    assert TOP_N == 7


def test_max_age_hours_guard():
    """Guard against accidental change to the trial freshness window."""
    assert MAX_AGE_HOURS == 24


# ---------------------------------------------------------------------------
# _prefilter_articles (age + domain + stock-spam title)
# ---------------------------------------------------------------------------

NOW = datetime.datetime(2026, 4, 10, 18, 0, 0, tzinfo=datetime.timezone.utc)


def _rfc822(dt: datetime.datetime) -> str:
    """Format dt as an RFC822 string the way Google News does."""
    return dt.strftime("%a, %d %b %Y %H:%M:%S GMT")


def test_filter_drops_articles_older_than_24h():
    articles = [
        {"url": "u1", "domain": "theverge.com",
         "published_at": _rfc822(NOW - datetime.timedelta(hours=2))},
        {"url": "u2", "domain": "techcrunch.com",
         "published_at": _rfc822(NOW - datetime.timedelta(hours=25))},
        {"url": "u3", "domain": "wired.com",
         "published_at": _rfc822(NOW - datetime.timedelta(hours=72))},
    ]
    out = _prefilter_articles(articles, now=NOW)
    urls = [a["url"] for a in out]
    assert urls == ["u1"]


def test_filter_keeps_boundary_24h():
    """An article at exactly 23h59m old is kept; 24h01m is dropped."""
    articles = [
        {"url": "young", "domain": "x.com",
         "published_at": _rfc822(NOW - datetime.timedelta(hours=23, minutes=59))},
        {"url": "old", "domain": "x.com",
         "published_at": _rfc822(NOW - datetime.timedelta(hours=24, minutes=1))},
    ]
    out = _prefilter_articles(articles, now=NOW)
    assert [a["url"] for a in out] == ["young"]


def test_filter_keeps_articles_with_missing_pubdate():
    """Conservative: if Google News surfaced it but the timestamp is junk,
    we trust the editorial signal rather than dropping the entry."""
    articles = [
        {"url": "u1", "domain": "theverge.com", "published_at": ""},
        {"url": "u2", "domain": "techcrunch.com"},  # no key at all
        {"url": "u3", "domain": "wired.com", "published_at": "garbage"},
    ]
    out = _prefilter_articles(articles, now=NOW)
    assert [a["url"] for a in out] == ["u1", "u2", "u3"]


def test_filter_drops_blocked_simple_domains():
    """Articles whose publisher domain matches a simple-domain BLOCKED_URLS
    entry must be dropped (parity with the GDELT-side ingest filter)."""
    articles = [
        {"url": "ok", "domain": "theverge.com",
         "published_at": _rfc822(NOW - datetime.timedelta(hours=1))},
        {"url": "fool", "domain": "fool.com",
         "published_at": _rfc822(NOW - datetime.timedelta(hours=1))},
        {"url": "yahoo", "domain": "finance.yahoo.com",
         "published_at": _rfc822(NOW - datetime.timedelta(hours=1))},
    ]
    out = _prefilter_articles(articles, now=NOW)
    assert [a["url"] for a in out] == ["ok"]


def test_filter_does_not_block_path_prefix_domains():
    """forbes.com/councils is a path-prefix entry; we can't enforce it on
    GNews (no publisher URL), so plain forbes.com must NOT be dropped."""
    articles = [
        {"url": "f", "domain": "forbes.com",
         "published_at": _rfc822(NOW - datetime.timedelta(hours=1))},
    ]
    out = _prefilter_articles(articles, now=NOW)
    assert [a["url"] for a in out] == ["f"]


# ---------------------------------------------------------------------------
# _is_stock_spam_title
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("title", [
    # Ticker symbol in parens
    "Innodata (NASDAQ:INOD) Soars on AI Data Boom News",
    "Nvidia (NYSE:NVDA) Hits New All-Time High",
    "Penny Stock Alert: Company (AMEX:XYZ) Reports AI Growth",
    "Palantir (NYSEARCA:PLTR) Price Action",
    # Pumping templates
    "3 AI Stocks to Buy Right Now",
    "Best AI Stocks to Watch in 2026",
    "AI Stocks That Could Soar 100% This Year",
    "AI stocks you should own for the long term",
    "Artificial Intelligence Stocks Set to Explode",
    "2 AI stocks poised to double by 2030",
    "The 5 AI stocks worth buying this month",
    # Motley-Fool-style disambiguation
    "Prediction: 1 Artificial Intelligence (AI) Stock That Will Be Worth More Than Palantir",
    "Nvidia Has 74% of Its Portfolio Invested in 2 Artificial Intelligence (AI) Stocks",
    # best/top/next N AI stocks
    "The Next Millionaire-Maker AI Stock",
    "Top 3 AI Stocks for Aggressive Growth",
    "Best AI Stock in the S&P 500",
    # Hype markers
    "Palantir Gets Buy Rating from Morgan Stanley",
    "Microsoft Price Target Raised to $600 on AI Boom",
    "This Could Make You a Millionaire by 2030",
])
def test_is_stock_spam_title_catches_pump_templates(title):
    assert _is_stock_spam_title(title), f"should flag spam: {title!r}"


@pytest.mark.parametrize("title", [
    # Legit business news about a stock that moved — NOT a pump piece
    "Struggling shoe retailer Allbirds makes bizarre pivot to AI, stock explodes more than 300%",
    "Allbirds shares soar 580% after pivot from shoes to AI",
    # Legit business/deal news
    "Stellantis Inks Artificial Intelligence Deal With Microsoft",
    "OpenAI focuses on business users amid competition with rival Anthropic",
    "Wegovy-maker Novo Nordisk partners with OpenAI to speed drug development",
    # General reporting with "stock" in it, not a pick
    "Stock Market Rally as AI Optimism Grows",
    "AI ruling prompts warnings from US lawyers: Your chats could be used against you",
    # Policy / analysis
    "Opinion: What most predictions miss about AI job loss",
    "Why It's Crucial We Understand How A.I. 'Thinks'",
    # Empty / junk
    "",
])
def test_is_stock_spam_title_keeps_legit(title):
    assert not _is_stock_spam_title(title), f"should NOT flag: {title!r}"


def test_prefilter_drops_stock_spam_titles():
    """Stock-pump titles must be dropped even when the publisher domain is
    not in BLOCKED_URLS (syndication through legit outlets)."""
    one_hour_ago = _rfc822(NOW - datetime.timedelta(hours=1))
    articles = [
        {"url": "ok", "title": "OpenAI ships new model",
         "domain": "theverge.com", "published_at": one_hour_ago},
        {"url": "pump", "title": "3 AI Stocks to Buy Right Now",
         "domain": "theglobeandmail.com", "published_at": one_hour_ago},
        {"url": "ticker", "title": "Innodata (NASDAQ:INOD) Soars on AI News",
         "domain": "example.com", "published_at": one_hour_ago},
        {"url": "allbirds", "title": "Allbirds shares soar 580% after pivot to AI",
         "domain": "bbc.com", "published_at": one_hour_ago},
    ]
    out = _prefilter_articles(articles, now=NOW)
    assert [a["url"] for a in out] == ["ok", "allbirds"]


def test_select_top_stories_drops_old_and_blocked_before_classifying(monkeypatch):
    """select_gnews_top_stories must filter old/blocked articles BEFORE the
    Gemini call so we don't waste tokens classifying entries we'll drop."""
    articles = [
        {"rank": 1, "title": "Recent verge story", "url": "a",
         "domain": "theverge.com",
         "published_at": _rfc822(NOW - datetime.timedelta(hours=1))},
        {"rank": 2, "title": "Stale wired story", "url": "b",
         "domain": "wired.com",
         "published_at": _rfc822(NOW - datetime.timedelta(hours=48))},
        {"rank": 3, "title": "Blocked yahoo finance", "url": "c",
         "domain": "finance.yahoo.com",
         "published_at": _rfc822(NOW - datetime.timedelta(hours=1))},
    ]

    seen = {}

    def fake_classify(arts, exa_texts, entities=None):
        seen["urls"] = [a["url"] for a in arts]
        return {a["url"]: {"is_about_ai": True} for a in arts}

    monkeypatch.setattr(news_rss_compare, "classify_articles", fake_classify)

    top = select_gnews_top_stories(articles, k=7, now=NOW)
    assert [a["url"] for a in top] == ["a"]
    # The classifier should only have seen the survivor — not the stale or
    # blocked entries.
    assert seen["urls"] == ["a"]


# ---------------------------------------------------------------------------
# write_trial_results
# ---------------------------------------------------------------------------

def test_write_trial_results_emits_rows_for_both_sources():
    bq = MagicMock()
    bq.insert_rows_json.return_value = []

    gdelt = [
        {"title": "GDELT story 1", "url": "https://a.example/1", "domain": "a.example"},
        {"title": "GDELT story 2", "url": "https://b.example/2", "domain": "b.example"},
    ]
    gnews = [
        {"title": "GNews story 1", "url": "https://c.example/1", "domain": "c.example"},
    ]

    write_trial_results(
        datetime.date(2026, 4, 10), gdelt, gnews, bq_client=bq,
    )

    assert bq.insert_rows_json.call_count == 1
    table_ref, rows = bq.insert_rows_json.call_args[0]
    assert table_ref.endswith(".gnews_trial_results")
    assert len(rows) == 3

    by_source = {}
    for r in rows:
        by_source.setdefault(r["source"], []).append(r)
    assert len(by_source["gdelt"]) == 2
    assert len(by_source["gnews_rss"]) == 1
    assert by_source["gdelt"][0]["rank"] == 1
    assert by_source["gdelt"][1]["rank"] == 2
    assert by_source["gnews_rss"][0]["rank"] == 1
    for r in rows:
        assert r["report_date"] == "2026-04-10"
        assert "created_at" in r and r["created_at"]


def test_write_trial_results_handles_empty():
    """Both lists empty → no insert call, no crash."""
    bq = MagicMock()
    write_trial_results(datetime.date(2026, 4, 10), [], [], bq_client=bq)
    bq.insert_rows_json.assert_not_called()


def test_write_trial_results_logs_insert_errors(capsys):
    bq = MagicMock()
    bq.insert_rows_json.return_value = [{"index": 0, "errors": ["bad row"]}]

    write_trial_results(
        datetime.date(2026, 4, 10),
        [{"title": "x", "url": "u", "domain": "d"}],
        [],
        bq_client=bq,
    )
    captured = capsys.readouterr()
    assert "WARNING" in captured.out


# ---------------------------------------------------------------------------
# run_trial_for_ai_news (the daily-report dispatch entry point)
# ---------------------------------------------------------------------------

def test_run_trial_for_ai_news_loads_ranks_and_invokes_run_trial(monkeypatch):
    """The dispatch wrapper should load ai_news articles, rank them via the
    daily_report helper, take the top-N for the GDELT side, and forward to
    run_trial."""
    fake_articles = [
        {"title": f"Article {i}", "url": f"https://e.example/{i}",
         "domain": "e.example"}
        for i in range(20)
    ]
    seen_load_args = {}

    def fake_load(bq, profile, date, *, entity_filter):
        seen_load_args.update(profile=profile, date=date, entity_filter=entity_filter)
        return fake_articles

    def fake_rank(articles):
        # Identity sort — preserve order, just verify it's called with the
        # loaded articles.
        return list(articles)

    monkeypatch.setattr(
        "scripts.daily_report.load_articles_from_log", fake_load,
    )
    monkeypatch.setattr(
        "scripts.daily_report._rank_articles", fake_rank,
    )

    captured = {}

    def fake_run_trial(report_date, gdelt_top, *, k, bq_client):
        captured["report_date"] = report_date
        captured["gdelt_top"] = gdelt_top
        captured["k"] = k
        captured["bq_client"] = bq_client

    monkeypatch.setattr(news_rss_compare, "run_trial", fake_run_trial)

    fake_bq = MagicMock()
    news_rss_compare.run_trial_for_ai_news(
        datetime.date(2026, 4, 10), fake_bq,
    )

    # Loaded the right profile with entity_filter=False
    assert seen_load_args == {
        "profile": "ai_news",
        "date": datetime.date(2026, 4, 10),
        "entity_filter": False,
    }
    # Forwarded the top-N (TOP_N=7) to run_trial
    assert captured["k"] == TOP_N
    assert len(captured["gdelt_top"]) == TOP_N
    assert captured["gdelt_top"][0]["title"] == "Article 0"
    assert captured["report_date"] == datetime.date(2026, 4, 10)
    assert captured["bq_client"] is fake_bq


def test_run_trial_for_ai_news_skips_when_no_articles(monkeypatch):
    """When article_log returns nothing for the day, the trial should bail
    out before touching the network."""
    monkeypatch.setattr(
        "scripts.daily_report.load_articles_from_log",
        lambda *a, **kw: [],
    )
    fake_run_trial = MagicMock()
    monkeypatch.setattr(news_rss_compare, "run_trial", fake_run_trial)

    news_rss_compare.run_trial_for_ai_news(
        datetime.date(2026, 4, 10), MagicMock(),
    )

    fake_run_trial.assert_not_called()

"""Tests for blocked_domains.is_blocked_url.

Mirrors the semantics of build_blocked_url_filter_sql (substring match on
the full URL), so the SQL and Python paths agree on which URLs count as
blocked.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from blocked_domains import BLOCKED_URLS, is_blocked_url


def test_blocked_domain_is_rejected():
    assert is_blocked_url("https://finance.yahoo.com/news/some-story")


def test_unblocked_domain_passes():
    assert not is_blocked_url("https://anthropic.com/news/launch")
    assert not is_blocked_url("https://nytimes.com/2026/04/27/ai-policy.html")


def test_path_prefix_pattern_matches():
    """forbes.com/councils is a path-prefix entry — substring match means
    forbes.com/news (not councils) should pass."""
    assert is_blocked_url("https://www.forbes.com/councils/forbestechcouncil/foo")
    assert not is_blocked_url("https://www.forbes.com/news/something-real")


def test_empty_url_returns_false():
    """Defensive: don't false-flag missing/empty URLs."""
    assert not is_blocked_url("")
    assert not is_blocked_url(None)


def test_substring_anywhere_in_url_blocks():
    """SQL helper uses LIKE '%pattern%' — any-position substring. The
    Python helper must agree."""
    # Domain in path (shouldn't normally happen but the SQL path matches it)
    assert is_blocked_url("https://wrapper.example/?ref=fool.com")


def test_every_blocklist_entry_is_caught_when_present():
    """Sanity sweep: each pattern in BLOCKED_URLS triggers a match when
    embedded in a URL. Catches typos that would silently disable an entry."""
    for pattern in BLOCKED_URLS:
        assert is_blocked_url(f"https://example.com/redir?to={pattern}/x"), (
            f"Pattern {pattern!r} did not match a URL containing it"
        )

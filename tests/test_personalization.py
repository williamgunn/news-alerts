"""Tests for scripts/personalization.

These run offline with no GCP creds. Run with:
    pytest tests/test_personalization.py
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.personalization import (
    make_token,
    story_id_for_url,
    verify_token,
)


# ---------------------------------------------------------------------------
# story_id_for_url
# ---------------------------------------------------------------------------

def test_story_id_is_deterministic():
    url = "https://example.com/article-1"
    assert story_id_for_url(url) == story_id_for_url(url)


def test_story_id_is_12_hex_chars():
    sid = story_id_for_url("https://example.com/x")
    assert len(sid) == 12
    assert all(c in "0123456789abcdef" for c in sid)


def test_story_id_differs_for_different_urls():
    a = story_id_for_url("https://example.com/a")
    b = story_id_for_url("https://example.com/b")
    assert a != b


def test_story_id_distinguishes_query_strings():
    """No URL normalization — different query strings yield different IDs."""
    a = story_id_for_url("https://example.com/x")
    b = story_id_for_url("https://example.com/x?utm=foo")
    assert a != b


# ---------------------------------------------------------------------------
# make_token / verify_token
# ---------------------------------------------------------------------------

SECRET = "test-secret"
USER = "u_8a3f"
STORY = "abc123def456"
DIGEST = "training-2026-04-27"


def test_token_round_trips():
    t = make_token(SECRET, USER, STORY, DIGEST, "rate", "positive")
    assert verify_token(SECRET, USER, STORY, DIGEST, "rate", "positive", t)


def test_token_is_24_hex_chars():
    t = make_token(SECRET, USER, STORY, DIGEST, "rate", "positive")
    assert len(t) == 24
    assert all(c in "0123456789abcdef" for c in t)


def test_token_rejects_wrong_user():
    t = make_token(SECRET, USER, STORY, DIGEST, "rate", "positive")
    assert not verify_token(SECRET, "u_other", STORY, DIGEST, "rate", "positive", t)


def test_token_rejects_wrong_story():
    t = make_token(SECRET, USER, STORY, DIGEST, "rate", "positive")
    assert not verify_token(SECRET, USER, "different_id", DIGEST, "rate", "positive", t)


def test_token_rejects_wrong_digest():
    t = make_token(SECRET, USER, STORY, DIGEST, "rate", "positive")
    assert not verify_token(SECRET, USER, STORY, "daily-2026-04-28", "rate", "positive", t)


def test_token_rejects_wrong_action():
    t = make_token(SECRET, USER, STORY, DIGEST, "rate", "positive")
    assert not verify_token(SECRET, USER, STORY, DIGEST, "click", "positive", t)


def test_token_rejects_wrong_value():
    """Critical — prevents someone bumping their rating from neutral to positive."""
    t = make_token(SECRET, USER, STORY, DIGEST, "rate", "neutral")
    assert not verify_token(SECRET, USER, STORY, DIGEST, "rate", "positive", t)


def test_token_rejects_wrong_secret():
    t = make_token(SECRET, USER, STORY, DIGEST, "rate", "positive")
    assert not verify_token(
        "different-secret", USER, STORY, DIGEST, "rate", "positive", t
    )


def test_token_accepts_bytes_secret():
    """Both str and bytes should work — caller may pass either form."""
    t1 = make_token(SECRET, USER, STORY, DIGEST, "rate", "positive")
    t2 = make_token(SECRET.encode("utf-8"), USER, STORY, DIGEST, "rate", "positive")
    assert t1 == t2


def test_token_rejects_garbage_string():
    assert not verify_token(SECRET, USER, STORY, DIGEST, "rate", "positive", "not-a-token")


def test_token_rejects_empty():
    assert not verify_token(SECRET, USER, STORY, DIGEST, "rate", "positive", "")

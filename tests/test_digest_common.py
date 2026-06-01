"""Tests for scripts/digest_common (rating-link construction, render_email).

Live BigQuery / Postmark / Secret Manager paths aren't covered here;
this file exercises the deterministic pieces that are easiest to break
and most painful to debug in production.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.digest_common import build_rating_link, render_email
from scripts.personalization import story_id_for_url, verify_token


SECRET = "test-secret-not-real"
REDIRECTOR = "https://redirector.example/r"
INTRO_HTML = "<p>Hi friend.</p>"
INTRO_TEXT = "Hi friend.\n"


def test_rating_link_contains_all_params_and_token_verifies():
    user_id = "u_8a3f"
    story_id = "abc123def456"
    digest_id = "training-2026-04-27"
    link = build_rating_link(REDIRECTOR, SECRET, user_id, story_id, digest_id, "positive")

    parsed = urlparse(link)
    qs = {k: v[0] for k, v in parse_qs(parsed.query).items()}
    assert qs["u"] == user_id
    assert qs["s"] == story_id
    assert qs["d"] == digest_id
    assert qs["a"] == "rate"
    assert qs["v"] == "positive"
    assert verify_token(SECRET, user_id, story_id, digest_id, "rate", "positive", qs["t"])


def test_rating_link_strips_trailing_slash_on_base():
    a = build_rating_link("https://x.example", SECRET, "u", "s", "d", "positive")
    b = build_rating_link("https://x.example/", SECRET, "u", "s", "d", "positive")
    assert a == b


def test_render_email_includes_each_story_with_three_rating_links():
    sub = {"user_id": "u_test", "email": "t@example.com", "display_name": "Test"}
    by_bucket = {
        "policy": [
            {"url": "https://a.example/p1", "title": "Policy story 1",
             "domain": "a.example", "topic_bucket": "policy"},
        ],
        "product": [
            {"url": "https://b.example/p2", "title": "Product story 1",
             "domain": "b.example", "topic_bucket": "product"},
            {"url": "https://b.example/p3", "title": "Product story 2",
             "domain": "b.example", "topic_bucket": "product"},
        ],
    }
    html, text = render_email(
        sub, by_bucket, "training-2026-04-27", REDIRECTOR, SECRET,
        INTRO_HTML, INTRO_TEXT,
    )
    assert "Policy story 1" in html
    assert "Product story 1" in html
    assert "Product story 2" in html
    assert "Policy story 1" in text
    assert INTRO_HTML in html
    assert INTRO_TEXT in text

    pos_links = re.findall(r"v=positive", html)
    neu_links = re.findall(r"v=neutral", html)
    neg_links = re.findall(r"v=negative", html)
    assert len(pos_links) == 3
    assert len(neu_links) == 3
    assert len(neg_links) == 3

    # Bucket headers render in canonical TOPIC_BUCKETS order
    assert html.index("Policy") < html.index("Product")


def test_render_email_uses_per_user_tokens():
    by_bucket = {
        "policy": [
            {"url": "https://a.example/p1", "title": "Story",
             "domain": "a.example", "topic_bucket": "policy"},
        ],
    }
    html_a, _ = render_email(
        {"user_id": "u_alice", "email": "a@x", "display_name": None},
        by_bucket, "d1", REDIRECTOR, SECRET, INTRO_HTML, INTRO_TEXT,
    )
    html_b, _ = render_email(
        {"user_id": "u_bob", "email": "b@x", "display_name": None},
        by_bucket, "d1", REDIRECTOR, SECRET, INTRO_HTML, INTRO_TEXT,
    )
    sid = story_id_for_url("https://a.example/p1")
    assert sid in html_a and sid in html_b
    assert "u=u_alice" in html_a
    assert "u=u_bob" in html_b
    a_tokens = set(re.findall(r"t=([0-9a-f]{24})", html_a))
    b_tokens = set(re.findall(r"t=([0-9a-f]{24})", html_b))
    assert a_tokens and b_tokens
    assert a_tokens.isdisjoint(b_tokens)


def test_render_email_includes_per_domain_fewer_link():
    """Each story renders a 'fewer from {domain}' link with a verifiable
    HMAC token over action='domain', value=domain. Without this, the
    redirector would refuse the click and the user's negative-domain
    signal would be silently lost."""
    sub = {"user_id": "u_dom", "email": "x@x", "display_name": None}
    by_bucket = {
        "policy": [
            {"url": "https://news.example/x", "title": "S",
             "domain": "news.example", "topic_bucket": "policy"},
        ],
    }
    html, text = render_email(
        sub, by_bucket, "d1", REDIRECTOR, SECRET, INTRO_HTML, INTRO_TEXT,
    )
    assert "fewer from news.example" in html
    assert "fewer from news.example" in text
    # The link should carry a=domain and v={domain} with a token that
    # verify_token accepts.
    # & is HTML-escaped to &amp; inside an href attribute.
    m = re.search(r"a=domain&amp;v=news\.example&amp;t=([0-9a-f]{24})", html)
    assert m, "domain link not found or missing token"
    sid = story_id_for_url("https://news.example/x")
    assert verify_token(SECRET, "u_dom", sid, "d1", "domain", "news.example", m.group(1))


def test_render_email_skips_fewer_link_when_domain_missing():
    """No domain => no fewer-from link. Otherwise we'd emit an empty
    'fewer from ()' link that the redirector would reject as invalid."""
    sub = {"user_id": "u_x", "email": "x@x", "display_name": None}
    by_bucket = {
        "policy": [
            {"url": "https://a.example/x", "title": "S",
             "domain": None, "topic_bucket": "policy"},
        ],
    }
    html, _ = render_email(
        sub, by_bucket, "d1", REDIRECTOR, SECRET, INTRO_HTML, INTRO_TEXT,
    )
    assert "fewer from" not in html
    assert "a=domain" not in html


def test_render_email_omits_empty_buckets():
    sub = {"user_id": "u_x", "email": "x@x", "display_name": None}
    by_bucket = {
        "policy": [
            {"url": "https://a.example/x", "title": "Only policy story",
             "domain": "a.example", "topic_bucket": "policy"},
        ],
    }
    html, _ = render_email(
        sub, by_bucket, "d1", REDIRECTOR, SECRET, INTRO_HTML, INTRO_TEXT,
    )
    assert "Policy" in html
    assert "Product" not in html
    assert "Hardware" not in html

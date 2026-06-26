"""Offline tests for scripts/article_classifier.

Mocks Gemini and Exa entirely; runs without GCP credentials or network access.
Run with: pytest tests/test_article_classifier.py
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts import article_classifier
from scripts.article_classifier import (
    CLASSIFY_CHUNK_SIZE,
    TOPIC_BUCKETS,
    _build_classification_prompt,
    classify_articles,
    fetch_exa_texts,
)


# ---------------------------------------------------------------------------
# classify_articles
# ---------------------------------------------------------------------------

def _make_gemini_mock(json_payloads: list[str]) -> MagicMock:
    """Build a fake Gemini client whose generate_content returns the next
    JSON payload from the list on each call (one payload per chunk)."""
    client = MagicMock()
    responses = [SimpleNamespace(text=p) for p in json_payloads]
    client.models.generate_content.side_effect = responses
    return client


def _make_counting_gemini_mock(fail_if_contains: str | None = None) -> MagicMock:
    """Gemini mock that returns a payload sized to the chunk it is called with
    (by counting the numbered article lines in the prompt). This keeps multi-
    chunk assertions deterministic even though chunks are classified
    concurrently, where call order is not guaranteed. When `fail_if_contains`
    is set, a call whose prompt contains that marker raises — simulating a
    single failing chunk regardless of which thread runs it."""
    client = MagicMock()

    def generate(*, model, contents, config):
        body = contents.split("Articles:\n", 1)[-1]
        if fail_if_contains is not None and fail_if_contains in body:
            raise RuntimeError("simulated chunk failure")
        n = sum(1 for line in body.splitlines() if re.match(r"\d+\. ", line))
        payload = json.dumps([{"index": i + 1, "is_about_ai": True} for i in range(n)])
        return SimpleNamespace(text=payload)

    client.models.generate_content.side_effect = generate
    return client


def test_empty_articles_returns_empty():
    assert classify_articles([], {}, gemini_client=MagicMock()) == {}


def test_single_chunk_no_entities():
    articles = [
        {"url": "https://a.example/1", "title": "OpenAI launches new model"},
        {"url": "https://b.example/2", "title": "Chuck Norris movie marathon"},
    ]
    payload = json.dumps([
        {"index": 1, "is_about_ai": True, "topic_bucket": "product"},
        {"index": 2, "is_about_ai": False, "topic_bucket": None},
    ])
    gemini = _make_gemini_mock([payload])

    result = classify_articles(articles, exa_texts={}, gemini_client=gemini)

    assert result == {
        "https://a.example/1": {
            "is_about_ai": True, "primarily_about": None,
            "entities_mentioned": [], "topic_bucket": "product",
        },
        "https://b.example/2": {
            "is_about_ai": False, "primarily_about": None,
            "entities_mentioned": [], "topic_bucket": None,
        },
    }
    assert gemini.models.generate_content.call_count == 1


def test_with_entities_filters_unknown_primarily_about():
    articles = [
        {"url": "https://a.example/1", "title": "OpenAI ships new model"},
        {"url": "https://b.example/2", "title": "Anthropic updates Claude"},
    ]
    payload = json.dumps([
        {"index": 1, "is_about_ai": True, "primarily_about": "OpenAI",
         "entities_mentioned": ["OpenAI", "NotAnEntity"]},
        {"index": 2, "is_about_ai": True, "primarily_about": "Mistral",
         "entities_mentioned": ["Anthropic"]},
    ])
    gemini = _make_gemini_mock([payload])

    result = classify_articles(
        articles, exa_texts={},
        entities={"OpenAI": ["openai"], "Anthropic": ["anthropic"]},
        gemini_client=gemini,
    )

    # First article: known primary, unknown entity dropped
    assert result["https://a.example/1"]["primarily_about"] == "OpenAI"
    assert result["https://a.example/1"]["entities_mentioned"] == ["OpenAI"]
    # Second article: unknown primary coerced to None
    assert result["https://b.example/2"]["primarily_about"] is None
    assert result["https://b.example/2"]["entities_mentioned"] == ["Anthropic"]


def test_batches_at_chunk_size():
    """60 articles → 2 Gemini calls of 30 articles each."""
    articles = [
        {"url": f"https://example.com/{i}", "title": f"Article {i}"}
        for i in range(60)
    ]
    gemini = _make_counting_gemini_mock()

    result = classify_articles(articles, exa_texts={}, gemini_client=gemini)

    assert len(result) == 60
    assert gemini.models.generate_content.call_count == 2
    assert CLASSIFY_CHUNK_SIZE == 30  # guard against accidental change


def test_batches_at_partial_chunk():
    """45 articles → 2 calls (30 + 15)."""
    articles = [
        {"url": f"https://example.com/{i}", "title": f"Article {i}"}
        for i in range(45)
    ]
    gemini = _make_counting_gemini_mock()

    result = classify_articles(articles, exa_texts={}, gemini_client=gemini)
    assert len(result) == 45
    assert gemini.models.generate_content.call_count == 2


def test_missing_is_about_ai_defaults_true():
    """Per the original semantics, an article with no is_about_ai key defaults
    to True so we don't accidentally drop articles when the model is sloppy."""
    articles = [{"url": "https://a.example/1", "title": "Some headline"}]
    payload = json.dumps([{"index": 1}])  # no is_about_ai key
    gemini = _make_gemini_mock([payload])

    result = classify_articles(articles, exa_texts={}, gemini_client=gemini)
    assert result["https://a.example/1"]["is_about_ai"] is True


def test_malformed_json_response_returns_empty():
    """A chunk that throws (e.g. JSON decode error) should be silently skipped,
    not crash the whole call. Other chunks must still process normally."""
    articles = [{"url": "https://a.example/1", "title": "Headline"}]
    bad = SimpleNamespace(text="not json at all")
    gemini = MagicMock()
    gemini.models.generate_content.return_value = bad

    result = classify_articles(articles, exa_texts={}, gemini_client=gemini)
    assert result == {}


def test_one_bad_chunk_does_not_break_others():
    articles = [
        {"url": f"https://example.com/{i}", "title": f"Article {i}"}
        for i in range(45)
    ]
    # Fail the first chunk only — "Article 0" appears in no other chunk — so the
    # assertion holds no matter which thread processes which chunk.
    gemini = _make_counting_gemini_mock(fail_if_contains="Article 0")

    result = classify_articles(articles, exa_texts={}, gemini_client=gemini)
    # First 30 articles lost; last 15 should still be classified
    assert len(result) == 15
    for i in range(30, 45):
        assert f"https://example.com/{i}" in result


def test_exa_text_appears_in_prompt():
    """exa_texts should be included in the prompt snippet for each article."""
    articles = [{"url": "https://a.example/1", "title": "Title"}]
    exa_texts = {"https://a.example/1": "Body text about AI safety"}
    prompt = _build_classification_prompt(articles, exa_texts, entities={})
    assert "Title" in prompt
    assert "Body text about AI safety" in prompt


def test_topic_bucket_unknown_coerced_to_none():
    """Gemini returning a bucket name we don't recognize should land as None,
    not propagate an arbitrary string into the stories table."""
    articles = [
        {"url": "https://a.example/1", "title": "Headline A"},
        {"url": "https://b.example/2", "title": "Headline B"},
    ]
    payload = json.dumps([
        {"index": 1, "is_about_ai": True, "topic_bucket": "policy"},
        {"index": 2, "is_about_ai": True, "topic_bucket": "geopolitics"},  # not in taxonomy
    ])
    gemini = _make_gemini_mock([payload])

    result = classify_articles(articles, exa_texts={}, gemini_client=gemini)
    assert result["https://a.example/1"]["topic_bucket"] == "policy"
    assert result["https://b.example/2"]["topic_bucket"] is None


def test_topic_bucket_missing_defaults_to_none():
    """Missing topic_bucket key should land as None (not raise, not default
    to an arbitrary bucket)."""
    articles = [{"url": "https://a.example/1", "title": "Headline"}]
    payload = json.dumps([{"index": 1, "is_about_ai": True}])
    gemini = _make_gemini_mock([payload])

    result = classify_articles(articles, exa_texts={}, gemini_client=gemini)
    assert result["https://a.example/1"]["topic_bucket"] is None


def test_topic_bucket_descriptions_in_prompt():
    """The prompt should list every bucket name and its description so the
    model has guidance on how to choose."""
    articles = [{"url": "https://a.example/1", "title": "Headline"}]
    prompt = _build_classification_prompt(articles, exa_texts={}, entities={})
    for name, desc in TOPIC_BUCKETS.items():
        assert f'"{name}"' in prompt
        assert desc in prompt


def test_index_out_of_bounds_silently_dropped():
    """If Gemini returns an index outside the chunk range, drop that entry."""
    articles = [{"url": "https://a.example/1", "title": "Headline"}]
    payload = json.dumps([
        {"index": 1, "is_about_ai": True},
        {"index": 99, "is_about_ai": False},  # bogus
    ])
    gemini = _make_gemini_mock([payload])

    result = classify_articles(articles, exa_texts={}, gemini_client=gemini)
    assert len(result) == 1
    assert "https://a.example/1" in result


# ---------------------------------------------------------------------------
# fetch_exa_texts
# ---------------------------------------------------------------------------

def _make_exa_mock(returned_texts: dict[str, str]) -> MagicMock:
    """Fake Exa client whose get_contents returns SimpleNamespace results."""
    client = MagicMock()
    def get_contents(urls, text=True):
        results = [
            SimpleNamespace(url=u, text=returned_texts.get(u))
            for u in urls
        ]
        return SimpleNamespace(results=results)
    client.get_contents.side_effect = get_contents
    return client


def test_fetch_exa_texts_empty():
    assert fetch_exa_texts([]) == {}


def test_fetch_exa_texts_basic(monkeypatch):
    articles = [
        {"url": "https://a.example/1"},
        {"url": "https://b.example/2"},
        {"url": "https://c.example/3"},
    ]
    fake_exa = _make_exa_mock({
        "https://a.example/1": "first body",
        "https://b.example/2": "second body",
        # third has no text — should be omitted
    })
    monkeypatch.setattr(article_classifier, "get_exa_client", lambda: fake_exa)

    texts = fetch_exa_texts(articles)
    assert texts == {
        "https://a.example/1": "first body",
        "https://b.example/2": "second body",
    }


def test_fetch_exa_texts_batches_at_50(monkeypatch):
    """101 URLs → 3 batches (50 + 50 + 1)."""
    articles = [{"url": f"https://example.com/{i}"} for i in range(101)]
    fake_exa = _make_exa_mock({a["url"]: "body" for a in articles})
    monkeypatch.setattr(article_classifier, "get_exa_client", lambda: fake_exa)

    texts = fetch_exa_texts(articles)
    assert len(texts) == 101
    assert fake_exa.get_contents.call_count == 3


def test_fetch_exa_texts_handles_errors(monkeypatch):
    """If a batch raises, subsequent batches still run."""
    articles = [{"url": f"https://example.com/{i}"} for i in range(60)]

    fake_exa = MagicMock()
    call_state = {"n": 0}

    def get_contents(urls, text=True):
        call_state["n"] += 1
        if call_state["n"] == 1:
            raise RuntimeError("simulated upstream failure")
        return SimpleNamespace(results=[
            SimpleNamespace(url=u, text="body") for u in urls
        ])

    fake_exa.get_contents.side_effect = get_contents
    monkeypatch.setattr(article_classifier, "get_exa_client", lambda: fake_exa)

    texts = fetch_exa_texts(articles)
    # First batch (50 urls) failed; second batch (10 urls) succeeded
    assert len(texts) == 10


# ---------------------------------------------------------------------------
# Smoke test: function/main.py still imports cleanly after the refactor.
# Catches accidental orphan references that ast.parse alone wouldn't.
# ---------------------------------------------------------------------------

def test_function_main_imports_cleanly(monkeypatch):
    """Importing function.main should resolve all symbols, including the
    refactored helpers from scripts.article_classifier."""
    # Module-level code in function/main.py constructs a BigQuery client and
    # loads profile TOML files; we don't need to mock those because the
    # refactor doesn't change what runs at import time. The import will fail
    # if any classifier symbol is missing.
    monkeypatch.setenv("GCP_PROJECT_ID", "news-alerts-486922")
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "function"))
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    if "function.main" in sys.modules:
        del sys.modules["function.main"]
    import function.main as m
    expected = ["classify_articles", "fetch_exa_texts", "get_gemini_client",
                "get_secret", "get_exa_client"]
    for name in expected:
        assert hasattr(m, name), f"function.main missing {name} after refactor"

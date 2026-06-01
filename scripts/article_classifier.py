"""Shared classifier helpers for the news alerts pipeline.

Provides:
- Singleton client accessors for Secret Manager, Exa, and Gemini.
- fetch_exa_texts: batched article-text retrieval from Exa.
- classify_articles: batched Gemini classification (is_about_ai,
  topic_bucket, and optional primarily_about / entities_mentioned).

Used by both function/main.py (15-min ingest pipeline) and
scripts/news_rss_compare.py (the GNews trial harness).
"""

from __future__ import annotations

import concurrent.futures
import json
import os
import sys
from pathlib import Path

from exa_py import Exa
from google import genai
from google.cloud import secretmanager
from google.genai import types

# Allow importing shared config — works both in local dev and Cloud Functions
# (where staging/scripts is on sys.path via function/main.py's bootstrap).
_here = Path(__file__).resolve().parent
sys.path.insert(0, str(_here.parent))
from scripts.news_analytics import GEMINI_FLASH_MODEL, GEMINI_LOCATION

PROJECT_ID = os.environ.get("GCP_PROJECT_ID")

# ---------------------------------------------------------------------------
# Singleton clients (initialized once per process)
# ---------------------------------------------------------------------------
_secrets_client: secretmanager.SecretManagerServiceClient | None = None
_gemini_client: genai.Client | None = None
_exa_client: Exa | None = None


def get_secret(secret_id: str) -> str:
    global _secrets_client
    if _secrets_client is None:
        _secrets_client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{PROJECT_ID}/secrets/{secret_id}/versions/latest"
    response = _secrets_client.access_secret_version(request={"name": name})
    return response.payload.data.decode("UTF-8")


def get_gemini_client() -> genai.Client:
    global _gemini_client
    if _gemini_client is None:
        _gemini_client = genai.Client(
            vertexai=True, project=PROJECT_ID, location=GEMINI_LOCATION
        )
    return _gemini_client


def get_exa_client() -> Exa:
    global _exa_client
    if _exa_client is None:
        api_key = os.environ.get("EXA_API_KEY") or get_secret("exa_api_key")
        _exa_client = Exa(api_key)
    return _exa_client


# ---------------------------------------------------------------------------
# Exa text fetch
# ---------------------------------------------------------------------------

def fetch_exa_texts(articles: list[dict]) -> dict[str, str]:
    """Fetch full article text from Exa in 50-URL batches.
    Each batch runs with a 60s timeout in a worker thread."""
    urls = [a["url"] for a in articles]
    if not urls:
        return {}

    texts: dict[str, str] = {}
    chunk_size = 50
    for i in range(0, len(urls), chunk_size):
        chunk = urls[i:i + chunk_size]
        batch_num = i // chunk_size + 1

        def _exa_call(c, b=batch_num):
            print(f"Exa batch {b}: step 1 — fetching API key from Secret Manager")
            client = get_exa_client()
            print(f"Exa batch {b}: step 2 — client ready, calling get_contents for {len(c)} URLs")
            result = client.get_contents(c, text=True)
            print(f"Exa batch {b}: step 3 — get_contents returned {len(result.results)} results")
            return result

        executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            future = executor.submit(_exa_call, chunk)
            response = future.result(timeout=60)
            for r in response.results:
                if r.text:
                    texts[r.url] = r.text
        except concurrent.futures.TimeoutError:
            print(f"Exa batch {batch_num}: TIMEOUT after 60s — last step logged above")
        except Exception as exc:
            print(f"Exa batch {batch_num}: ERROR — {exc}")
        finally:
            executor.shutdown(wait=False)

    print(f"Exa: fetched text for {len(texts)}/{len(urls)} articles")
    return texts


# ---------------------------------------------------------------------------
# Gemini classification
# ---------------------------------------------------------------------------

CLASSIFY_CHUNK_SIZE = 30

# Vertex AI embedding model used by the centroid scorer. 768-dim; well-suited
# to short English news titles. gemini-embedding-001 would be the upgrade path
# but currently has tighter per-project quota.
EMBED_MODEL = "text-embedding-005"
EMBED_DIM = 768
EMBED_CHUNK_SIZE = 100
EMBED_MODEL_ID = f"{EMBED_MODEL}@{EMBED_DIM}"


def embed_texts(
    texts: list[str],
    *,
    task_type: str = "SEMANTIC_SIMILARITY",
    gemini_client: genai.Client | None = None,
) -> list[list[float]]:
    """Embed a list of texts via Vertex AI; preserves input order.

    Chunks at EMBED_CHUNK_SIZE to stay under per-request quota. Raises on
    API errors so callers can decide retry policy (the digest pipeline
    treats a missing embedding as "skip this candidate" rather than fail).
    """
    if not texts:
        return []
    if gemini_client is None:
        gemini_client = get_gemini_client()
    out: list[list[float]] = []
    for i in range(0, len(texts), EMBED_CHUNK_SIZE):
        chunk = texts[i:i + EMBED_CHUNK_SIZE]
        response = gemini_client.models.embed_content(
            model=EMBED_MODEL,
            contents=chunk,
            config=types.EmbedContentConfig(task_type=task_type),
        )
        out.extend(e.values for e in response.embeddings)
    return out

# Topic taxonomy used for stratified sampling (onboarding survey),
# coverage-based explore slots, and per-user preference modeling.
TOPIC_BUCKETS: dict[str, str] = {
    "policy": "laws, regulation, government action, geopolitics, antitrust",
    "product": "model releases, feature launches, product updates",
    "research": "papers, benchmarks, scientific findings",
    "business": "funding, deals, partnerships, earnings, executive moves",
    "safety": "alignment, AI risk, misuse, ethics",
    "hardware": "chips, datacenters, compute infrastructure",
    "applications": "specific industry use cases (healthcare, education, creative, etc.)",
    "social": "cultural impact, public discourse, labor/jobs",
}


def _topic_bucket_block() -> str:
    lines = [f'  - "{name}": {desc}' for name, desc in TOPIC_BUCKETS.items()]
    return "\n".join(lines)


def _build_classification_prompt(
    chunk: list[dict],
    exa_texts: dict[str, str],
    entities: dict[str, list[str]],
) -> str:
    """Build the Gemini prompt for one chunk of articles."""
    items = []
    for i, a in enumerate(chunk):
        text = exa_texts.get(a["url"], "")
        snippet = ((a.get("title") or "") + " " + text)[:800].strip()
        items.append(f"{i + 1}. {snippet}")

    bucket_block = _topic_bucket_block()
    has_entities = bool(entities)
    if has_entities:
        entity_names = list(entities.keys())
        entity_descriptions = "\n".join(
            f"- {name} (also referred to as: {', '.join(terms)})"
            for name, terms in entities.items()
        )
        return (
            "You are classifying news articles for an AI monitoring system.\n\n"
            f"Entities to track:\n{entity_descriptions}\n\n"
            "For each article determine:\n"
            "1. is_about_ai: true if this article is genuinely about artificial "
            "intelligence, ML, or AI products/policy. False if it merely contains "
            "an AI-related word in a different context (e.g. 'copilot' meaning "
            "aviation co-pilot, 'Gemini' meaning the horoscope or NASA mission, "
            "'Claude' meaning a person's name unrelated to AI).\n"
            "2. primarily_about: the ONE entity this article is primarily about, "
            f"or null if not primarily about any listed entity. Must be one of: {entity_names}\n"
            "3. entities_mentioned: list of entities mentioned (even briefly). "
            f"Each must be one of: {entity_names}\n"
            "4. topic_bucket: the ONE category that best describes this story. "
            "Must be one of:\n"
            f"{bucket_block}\n"
            "Return null if none clearly fit.\n\n"
            "Return a JSON array, one entry per article:\n"
            '[{"index": 1, "is_about_ai": true, "primarily_about": "OpenAI", "entities_mentioned": ["OpenAI", "Anthropic"], "topic_bucket": "product"}, '
            '{"index": 2, "is_about_ai": false, "primarily_about": null, "entities_mentioned": [], "topic_bucket": null}, ...]\n\n'
            "Articles:\n" + "\n".join(items)
        )
    return (
        "You are classifying news articles for an AI monitoring system.\n\n"
        "For each article determine:\n"
        "1. is_about_ai: true if this article is genuinely about artificial "
        "intelligence, ML, or AI products/policy. False if it merely contains "
        "an AI-related word in a different context (e.g. 'copilot' meaning "
        "aviation co-pilot, 'Gemini' meaning the horoscope or NASA mission, "
        "'Claude' meaning a person's name unrelated to AI).\n"
        "2. topic_bucket: the ONE category that best describes this story. "
        "Must be one of:\n"
        f"{bucket_block}\n"
        "Return null if none clearly fit.\n\n"
        "Return a JSON array, one entry per article:\n"
        '[{"index": 1, "is_about_ai": true, "topic_bucket": "policy"}, '
        '{"index": 2, "is_about_ai": false, "topic_bucket": null}, ...]\n\n'
        "Articles:\n" + "\n".join(items)
    )


def classify_articles(
    articles: list[dict],
    exa_texts: dict[str, str],
    entities: dict[str, list[str]] | None = None,
    gemini_client: genai.Client | None = None,
) -> dict[str, dict]:
    """Classify each article using Gemini.

    Always asks is_about_ai (genuine AI topic, not a false keyword match)
    and topic_bucket (one of TOPIC_BUCKETS, or None if nothing fits).
    When entities are provided, also asks primarily_about and entities_mentioned.

    Returns:
        {url: {"is_about_ai": bool, "primarily_about": str|None,
               "entities_mentioned": [str], "topic_bucket": str|None}}

    Runs synchronously. Caller is responsible for thread/timeout wrapping.
    """
    if not articles:
        return {}

    if gemini_client is None:
        gemini_client = get_gemini_client()

    entities = entities or {}
    entity_names = list(entities.keys())

    result: dict[str, dict] = {}

    for chunk_start in range(0, len(articles), CLASSIFY_CHUNK_SIZE):
        chunk = articles[chunk_start:chunk_start + CLASSIFY_CHUNK_SIZE]
        prompt = _build_classification_prompt(chunk, exa_texts, entities)

        try:
            response = gemini_client.models.generate_content(
                model=GEMINI_FLASH_MODEL,
                contents=prompt,
                config=types.GenerateContentConfig(
                    max_output_tokens=4096,
                    temperature=0.0,
                    response_mime_type="application/json",
                    thinking_config=types.ThinkingConfig(thinking_budget=0),
                ),
            )
            classifications = json.loads(response.text)
            for item in classifications:
                idx = item.get("index", 0) - 1
                if 0 <= idx < len(chunk):
                    url = chunk[idx]["url"]
                    is_about_ai = bool(item.get("is_about_ai", True))
                    primarily_about = item.get("primarily_about")
                    if primarily_about not in entity_names:
                        primarily_about = None
                    entities_mentioned = [
                        e for e in item.get("entities_mentioned", [])
                        if e in entity_names
                    ]
                    topic_bucket = item.get("topic_bucket")
                    if topic_bucket not in TOPIC_BUCKETS:
                        topic_bucket = None
                    result[url] = {
                        "is_about_ai": is_about_ai,
                        "primarily_about": primarily_about,
                        "entities_mentioned": entities_mentioned,
                        "topic_bucket": topic_bucket,
                    }
        except Exception as exc:
            print(f"Entity classification error for chunk (non-fatal): {exc}")

    return result

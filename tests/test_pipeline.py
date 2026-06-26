"""One-off test: run collected article windows through Exa + Gemini pipeline.
Prints results instead of sending to Slack.

Usage:
    EXA_API_KEY=your_key GCP_PROJECT_ID=your-gcp-project-id python tests/test_pipeline.py
"""

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from exa_py import Exa
from google import genai
from google.genai import types

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from scripts.news_analytics import GEMINI_NARRATIVE_MODEL, GEMINI_FLASH_MODEL, GEMINI_LOCATION

KEYWORD = "artificial intelligence"
MODELS = [GEMINI_NARRATIVE_MODEL, GEMINI_FLASH_MODEL]

# Clients are constructed lazily inside main() so importing this module has no
# side effects (pytest collects the file but finds no test_* functions).
exa: "Exa | None" = None
client: "genai.Client | None" = None

SYSTEM_INSTRUCTION = """You are an expert senior news editor. A specific keyword \
has just seen a statistical spike in news coverage. Your job is to read the provided \
full-text articles published during this spike window and synthesize a single, \
accurate, declarative sentence explaining WHY this is trending.

Guidelines:
1. Start your sentence with "News is trending because..."
2. Focus on the specific actions, announcements, or events driving the coverage.
3. Avoid vague attribution like "various outlets report".
4. Synthesize facts across multiple articles if they are reporting the same event.
5. If the articles are mere opinion pieces or lack a clear news event driver, state \
that the trend appears driven by commentary rather than a specific new event."""


def search_exa(start_iso: str, end_iso: str):
    """Search Exa for articles in the given time window."""
    try:
        response = exa.search_and_contents(
            query=f'news about "{KEYWORD}"',
            num_results=5,
            start_published_date=start_iso,
            end_published_date=end_iso,
            text=True,
            category="news",
        )
        return response.results
    except Exception as exc:
        print(f"  Exa error: {exc}")
        return []


def summarize_with_gemini(model_name, results):
    """Send article texts to a Gemini model for summarization."""
    context_block = ""
    for i, res in enumerate(results):
        text = (res.text[:3000] + "...") if res.text else "No text available"
        context_block += (
            f"--- ARTICLE {i + 1} ---\n"
            f"TITLE: {res.title}\n"
            f"SOURCE: {res.url}\n"
            f"TEXT:\n{text}\n\n"
        )

    user_prompt = (
        f'KEYWORD DRIVING TREND: "{KEYWORD}"\n\n'
        f"AVAILABLE ARTICLES (Full Text):\n{context_block}\n"
        "Explain the trend in one sentence based on the text above."
    )

    try:
        response = client.models.generate_content(
            model=model_name,
            contents=[SYSTEM_INSTRUCTION, user_prompt],
            config=types.GenerateContentConfig(
                max_output_tokens=1024,
                temperature=0.2,
            ),
        )
        return response.text.strip()
    except Exception as exc:
        print(f"  Gemini error: {exc}")
        return None


def main():
    global exa, client
    project_id = os.environ.get("GCP_PROJECT_ID")
    exa_api_key = os.environ.get("EXA_API_KEY")
    region = os.environ.get("GCP_REGION", GEMINI_LOCATION)
    if not project_id or not exa_api_key:
        print("Set GCP_PROJECT_ID and EXA_API_KEY environment variables.")
        sys.exit(1)
    exa = Exa(exa_api_key)
    client = genai.Client(vertexai=True, project=project_id, location=region)

    # Use the full collection window: earliest record to now
    start = datetime(2026, 2, 9, 22, 30, 0, tzinfo=timezone.utc)
    end = datetime.now(timezone.utc)

    start_iso = start.strftime("%Y-%m-%dT%H:%M:%S.000Z")
    end_iso = end.strftime("%Y-%m-%dT%H:%M:%S.000Z")

    print(f"Searching Exa for '{KEYWORD}' from {start_iso} to {end_iso}\n")

    results = search_exa(start_iso, end_iso)

    if not results:
        print("No articles found.")
        return

    print(f"Found {len(results)} articles:\n")
    for i, r in enumerate(results, 1):
        text_preview = (r.text or "")[:150].replace("\n", " ")
        print(f"  {i}. {r.title}")
        print(f"     {r.url}")
        print(f"     {text_preview}...\n")

    for model_name in MODELS:
        print(f"--- {model_name} ---")
        summary = summarize_with_gemini(model_name, results)
        if summary:
            print(f"SUMMARY: {summary}\n")
        else:
            print("Summarization failed.\n")


if __name__ == "__main__":
    main()


import os
import sys
import argparse
from pathlib import Path

# Allow importing from project root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from google.cloud import bigquery
from google import genai
from scripts import news_analytics

# --- Configuration ---
PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "news-alerts-486922")
REGION = os.environ.get("GCP_REGION", "us-central1")

# Map display name -> list of regex search terms (case-insensitive)
# Terms should be specific to avoid false positives (e.g. 'google gemini' vs 'gemini')
COMPETITOR_CONFIG = {
    "OpenAI": [
        "openai", "chatgpt", "gpt-4", "gpt-4o", "gpt-5", "dall-e 3"
    ],
    "Anthropic": [
        "anthropic", "claude 3", "claude 3.5", "claude 4", "claude opus", "claude sonnet", "claude haiku"
    ],
    "Google": [
        "google deepmind", "google gemini", "gemini 1.5", "gemini 2", "gemini 3", 
        "gemma", "imagen 3", "imagen 4", "veo"
    ],
    "xAI": [
        "xai", "grok", "grok 2", "grok 3", "grok 4"
    ]
}

def main():
    parser = argparse.ArgumentParser(description="Generate an AI Competitor Battle Card")
    parser.add_argument("--days", type=int, default=1, help="Lookback window in days")
    args = parser.parse_args()

    entities = list(COMPETITOR_CONFIG.keys())
    print(f"Generating Battle Card for: {', '.join(entities)} (Last {args.days} days)")

    # Init Clients
    bq_client = bigquery.Client(project=PROJECT_ID)
    client = genai.Client(vertexai=True, project=PROJECT_ID, location=REGION)

    # 1. Get Metrics
    print("Fetching metrics from GDELT...")
    # We pass the config dict instead of just the list names
    df = news_analytics.get_entity_metrics(bq_client, COMPETITOR_CONFIG, days=args.days)
    
    if df.empty:
        print("No news found for these entities.")
        return

    # 2. Calculate Stats
    df = news_analytics.calculate_share_of_voice(df)
    df = news_analytics.calculate_sentiment_gap(df) # Gap vs Average

    # 3. Display Data Table
    print("\n--- BATTLE CARD STATS ---")
    # Display main metrics
    summary_cols = ['entity', 'article_count', 'tier1_count', 'share_of_voice', 'avg_tone', 'sentiment_gap', 'top_theme']
    print(df[summary_cols].to_markdown(index=False, floatfmt=".2f"))

    # 4. Generate Narrative
    print("\n--- ANALYST BRIEFING ---")
    try:
        narrative = news_analytics.generate_battle_narrative(client, df, days=args.days)
        print(narrative)
    except Exception as e:
        print(f"Error generating narrative: {e}")

    print("\n--- TOP STORY PER ENTITY ---")
    for _, row in df.iterrows():
        print(f"\n**{row['entity']}**")
        articles = row['top_articles']
        # Check if list/array has content safely
        if articles is not None and len(articles) > 0:
            art = articles[0]
            # Handle missing titles
            raw_title = art.get('title') or "No Title"
            # Translate if needed
            translated = news_analytics.batch_translate_titles(client, [raw_title])
            title = translated[0]
            
            url = art.get('url') or ""
            tone = art.get('tone') or 0.0
            source_count = row.get('top_story_source_count') or 0
            print(f"- {title} (Tone: {tone:.1f}, Sources: {source_count})")
            print(f"  {url}")
        else:
            print("No articles found.")

if __name__ == "__main__":
    main()

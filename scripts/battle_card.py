
import os
import sys
import argparse
from pathlib import Path

# Allow importing from project root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from google.cloud import bigquery
from google import genai
from scripts import news_analytics
from scripts.slack_notify import post_slack_blocks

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
    narrative = ""
    try:
        narrative = news_analytics.generate_battle_narrative(client, df, days=args.days)
        print(narrative)
    except Exception as e:
        print(f"Error generating narrative: {e}")

    # 5. Collect top stories per entity (for both stdout and Slack)
    print("\n--- TOP STORY PER ENTITY ---")
    top_stories = {}  # entity -> {title, url, tone, source_count}
    for _, row in df.iterrows():
        print(f"\n**{row['entity']}**")
        articles = row['top_articles']
        if articles is not None and len(articles) > 0:
            art = articles[0]
            raw_title = art.get('title') or "No Title"
            translated = news_analytics.batch_translate_titles(client, [raw_title])
            title = translated[0]

            url = art.get('url') or ""
            tone = art.get('tone') or 0.0
            source_count = row.get('top_story_source_count') or 0
            top_stories[row['entity']] = {
                "title": title, "url": url,
                "tone": tone, "source_count": source_count,
            }
            print(f"- {title} (Tone: {tone:.1f}, Sources: {source_count})")
            print(f"  {url}")
        else:
            print("No articles found.")

    # 6. Send Slack notification
    print("\nSending Slack notification...")
    send_battle_card_slack(df, narrative, top_stories, args.days)


def send_battle_card_slack(df, narrative: str, top_stories: dict, days: int) -> None:
    """Post a rich battle card to Slack."""
    blocks = [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": f":crossed_swords: AI Battle Card — Last {days} day{'s' if days != 1 else ''}",
            },
        },
        {
            "type": "section",
            "text": {"type": "mrkdwn", "text": narrative},
        },
    ]

    # Per-entity metrics as fields (two columns)
    for _, row in df.iterrows():
        entity = row['entity']
        sov = row.get('share_of_voice', 0)
        tone = row.get('avg_tone', 0)
        count = row.get('article_count', 0)
        tier1 = row.get('tier1_count', 0)

        story = top_stories.get(entity)
        story_line = ""
        if story:
            story_line = f"\n<{story['url']}|{story['title']}>"

        blocks.append({
            "type": "section",
            "fields": [
                {"type": "mrkdwn", "text": f"*{entity}*\n{count} articles ({tier1} Tier 1)"},
                {"type": "mrkdwn", "text": f"*SoV:* {sov:.1f}%  |  *Tone:* {tone:+.1f}"},
            ],
        })
        if story_line:
            blocks.append({
                "type": "context",
                "elements": [{"type": "mrkdwn", "text": f"Top story: {story_line}"}],
            })

    blocks.append({"type": "divider"})
    blocks.append({
        "type": "context",
        "elements": [{"type": "mrkdwn", "text": "Powered by News Alert Bot"}],
    })

    post_slack_blocks(blocks)


if __name__ == "__main__":
    main()

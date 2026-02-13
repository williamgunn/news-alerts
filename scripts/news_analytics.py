import os
import html
from google.cloud import bigquery
import pandas as pd
from google import genai
from google.genai import types

# --- Configuration ---
PROJECT_ID = "news-alerts-486922"
DATASET_ID = "news_alerts"

def get_entity_metrics(bq_client, entity_config, days=1):
    """
    Fetches metrics for entities defined in entity_config.
    entity_config: dict { 'DisplayName': ['term1', 'term2', ...], ... }
    """
    entity_conditions = []
    
    # Context terms to validate ambiguous matches
    context_regex = r"(artificial intelligence|ai|machine learning|llm|generative ai|neural network|algorithm|chatbot|tech|software|model|tool|app)"
    
    for display_name, terms in entity_config.items():
        term_conditions = []
        for term in terms:
            safe_term = term.lower()
            # Basic check: Term exists in Extras or URL (strict word boundary)
            base_check = f"(REGEXP_CONTAINS(LOWER(Extras), r'\\b{safe_term}\\b') OR REGEXP_CONTAINS(LOWER(DocumentIdentifier), r'\\b{safe_term}\\b'))"
            
            # Context check for ambiguous terms
            if safe_term in ['gemini', 'claude', 'grok', 'gemma', 'veo', 'codex', 'sora']:
                context_check = f"(REGEXP_CONTAINS(LOWER(Extras), r'{context_regex}') OR REGEXP_CONTAINS(LOWER(DocumentIdentifier), r'{context_regex}'))"
                term_conditions.append(f"({base_check} AND {context_check})")
            else:
                term_conditions.append(base_check)
            
        # Combine all term checks with OR
        full_condition = " OR ".join(term_conditions)
        entity_conditions.append(f"IF({full_condition}, '{display_name}', NULL)")

    # Join conditions into a single array-like selection to unnest later
    cases_sql = ", ".join(entity_conditions)
    
    query = f"""
    WITH raw_data AS (
        SELECT 
            DATE,
            V2Tone,
            V2Themes,
            Extras,
            DocumentIdentifier,
            -- Create an array of matched entities for this row
            [{cases_sql}] as matched_entities
        FROM `gdelt-bq.gdeltv2.gkg_partitioned`
        WHERE _PARTITIONTIME >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {days} DAY)
    ),
    exploded AS (
        SELECT 
            entity,
            V2Tone,
            V2Themes,
            Extras,
            DocumentIdentifier
        FROM raw_data, UNNEST(matched_entities) as entity
        WHERE entity IS NOT NULL
    )
    SELECT
        entity,
        COUNT(*) as article_count,
        AVG(CAST(SPLIT(V2Tone, ',')[OFFSET(0)] AS FLOAT64)) as avg_tone,
        -- Approximate top theme
        APPROX_TOP_COUNT(SPLIT(V2Themes, ';')[OFFSET(0)], 1)[OFFSET(0)].value as top_theme,
        -- Get top 1 article by tone (most positive/significant) or just any 1
        -- ARRAY_AGG(STRUCT(title, url, tone)) would be ideal but hard to sort inside aggregation
        -- We'll take ANY_VALUE for simplicity in this prototype, or use ARRAY_AGG limit
        ARRAY_AGG(
            STRUCT(
                REGEXP_EXTRACT(Extras, r'<PAGE_TITLE>(.*?)</PAGE_TITLE>') as title, 
                DocumentIdentifier as url,
                CAST(SPLIT(V2Tone, ',')[OFFSET(0)] AS FLOAT64) as tone
            ) LIMIT 1
        ) as top_articles
    FROM exploded
    GROUP BY entity
    ORDER BY article_count DESC
    """
    
    return bq_client.query(query).to_dataframe()

def format_top_articles(articles_list):
    """Format list of article structs into a readable string."""
    if not articles_list:
        return ""
    # Filter out None titles
    valid = [a for a in articles_list if a['title']]
    return "\\n".join([f"- {a['title'][:50]}... (Tone: {a['tone']:.1f})" for a in valid])

def calculate_share_of_voice(df):
    """Adds a 'share_of_voice' column to the DataFrame."""
    if df.empty:
        return df
    total_vol = df['article_count'].sum()
    df['share_of_voice'] = (df['article_count'] / total_vol) * 100
    return df

def calculate_sentiment_gap(df, baseline_entity=None):
    """
    Calculates the sentiment gap relative to a baseline entity (or the average if None).
    Adds 'sentiment_gap' column.
    """
    if df.empty:
        return df
        
    if baseline_entity and baseline_entity in df['entity'].values:
        base_score = df.loc[df['entity'] == baseline_entity, 'avg_tone'].iloc[0]
    else:
        base_score = df['avg_tone'].mean()
        
    df['sentiment_gap'] = df['avg_tone'] - base_score
    return df

def translate_title_if_needed(client: genai.Client, title: str):
    """
    Uses Gemini to translate a title to English if it appears to be non-English.
    Simple heuristic: if > 20% of chars are non-ASCII, translate.
    """
    if not title:
        return title
        
    # First, decode HTML entities (e.g. &#xBF; -> ¿, &#x9A6C; -> Chinese char)
    decoded_title = html.unescape(title)
        
    non_ascii = sum(1 for c in decoded_title if ord(c) > 127)
    
    # If more than 20% are non-ASCII, assume foreign language
    if non_ascii / len(decoded_title) < 0.2:
        return decoded_title
        
    try:
        response = client.models.generate_content(
            model="gemini-2.5-pro",
            contents=f"Translate the following news headline to English. Return ONLY the translation, nothing else.\n\nHeadline: {decoded_title}"
        )
        return response.text.strip()
    except:
        return decoded_title

def generate_battle_narrative(client: genai.Client, df, days=1):
    """
    Uses Gemini to narrate the "battle" based on the metrics.
    """
    if df.empty:
        return "No data available for comparison."
        
    # Convert DF to a text summary for the prompt
    stats_text = df.to_markdown(index=False)
    
    prompt = f"""
    You are an AI industry analyst. Analyze the following "Battle Card" data for key AI labs over the last {days} days.
    
    METRICS:
    {stats_text}
    
    Task:
    Write a concise, punchy "Battle Report" (3-4 sentences).
    1. Declare a "winner" of the news cycle based on Share of Voice (Volume).
    2. Highlight who is winning the "hearts and minds" (highest Sentiment/Tone).
    3. Speculate briefly on why based on the 'top_theme' visible (or general knowledge if themes are generic).
    4. Use business-casual, analyst tone.
    """
    
    response = client.models.generate_content(
        model="gemini-2.5-pro",
        contents=prompt
    )
    return response.text.strip()

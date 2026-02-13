import os
import html
import sys
from pathlib import Path

from google.cloud import bigquery
import pandas as pd
from google import genai
from google.genai import types

# Allow importing shared config from project root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from blocked_domains import build_domain_filter_sql

# --- Configuration ---
PROJECT_ID = "news-alerts-486922"
DATASET_ID = "news_alerts"

def get_entity_metrics(bq_client, entity_config, days=1):
    """
    Fetches metrics for entities defined in entity_config.
    entity_config: dict { 'DisplayName': ['term1', 'term2', ...], ... }
    """
    entity_conditions = []
    
    # Context terms to validate ambiguous matches (strict — avoid celebrity/finance noise)
    context_regex = r"(artificial intelligence|machine learning|deep learning|llm|generative ai|neural network|chatbot|openai|anthropic|google deepmind|large language model)"
    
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
    domain_filter = build_domain_filter_sql()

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
          {domain_filter}
    ),
    exploded AS (
        SELECT
            entity,
            V2Tone,
            V2Themes,
            Extras,
            DocumentIdentifier,
            REGEXP_REPLACE(NET.HOST(DocumentIdentifier), r'^www\\.', '') as domain
        FROM raw_data, UNNEST(matched_entities) as entity
        WHERE entity IS NOT NULL
    ),
    with_ranks AS (
        SELECT 
            e.*,
            COALESCE(t1.rank, t2.rank) as tranco_rank
        FROM exploded e
        LEFT JOIN `{PROJECT_ID}.{DATASET_ID}.tranco_top1m` t1
          ON t1.domain = e.domain
        LEFT JOIN `{PROJECT_ID}.{DATASET_ID}.tranco_top1m` t2
          ON t2.domain = REGEXP_EXTRACT(e.domain, r'[^.]+\\.[^.]+$')
          AND t1.rank IS NULL
    ),
    entity_metrics AS (
        SELECT
            entity,
            COUNT(*) as article_count,
            COUNTIF(tranco_rank <= 1000) as tier1_count,
            AVG(CAST(SPLIT(V2Tone, ',')[OFFSET(0)] AS FLOAT64)) as avg_tone
        FROM with_ranks
        GROUP BY entity
    ),
    -- Find the biggest story per entity by counting distinct sources per title
    titled AS (
        SELECT
            entity,
            REGEXP_EXTRACT(Extras, r'<PAGE_TITLE>(.*?)</PAGE_TITLE>') as title,
            DocumentIdentifier as url,
            domain,
            CAST(SPLIT(V2Tone, ',')[OFFSET(0)] AS FLOAT64) as tone,
            COALESCE(tranco_rank, 999999) as tranco_rank,
            -- Normalize title for clustering: lowercase, strip non-alpha, take first 8 words
            ARRAY_TO_STRING(
                ARRAY(SELECT x FROM UNNEST(
                    SPLIT(LOWER(REGEXP_REPLACE(
                        REGEXP_EXTRACT(Extras, r'<PAGE_TITLE>(.*?)</PAGE_TITLE>'),
                        r'[^a-z0-9 ]', ''
                    )), ' ')
                ) AS x WITH OFFSET WHERE x != '' ORDER BY OFFSET LIMIT 8),
                ' '
            ) as title_key
        FROM with_ranks
        WHERE REGEXP_EXTRACT(Extras, r'<PAGE_TITLE>(.*?)</PAGE_TITLE>') IS NOT NULL
    ),
    story_reach AS (
        SELECT
            entity,
            title_key,
            COUNT(DISTINCT domain) as source_count,
            MIN(tranco_rank) as best_rank
        FROM titled
        WHERE title_key != ''
        GROUP BY entity, title_key
    ),
    top_story_per_entity AS (
        SELECT entity, title_key, source_count, best_rank,
               ROW_NUMBER() OVER (PARTITION BY entity ORDER BY source_count DESC, best_rank ASC) as rn
        FROM story_reach
    ),
    top_story_url AS (
        SELECT t.entity,
               ARRAY_AGG(
                   STRUCT(t2.title, t2.url, t2.tone)
                   ORDER BY t2.tranco_rank ASC LIMIT 1
               ) as top_articles,
               t.source_count as top_story_source_count
        FROM top_story_per_entity t
        JOIN titled t2 ON t2.entity = t.entity AND t2.title_key = t.title_key
        WHERE t.rn = 1
        GROUP BY t.entity, t.source_count
    ),
    top_themes AS (
        SELECT entity, SPLIT(theme_entry, ',')[OFFSET(0)] as theme_name
        FROM with_ranks, UNNEST(SPLIT(V2Themes, ';')) as theme_entry
        WHERE theme_entry != ''
    ),
    top_theme_per_entity AS (
        SELECT entity, theme_name as top_theme
        FROM (
            SELECT entity, theme_name, COUNT(*) as cnt,
                   ROW_NUMBER() OVER (PARTITION BY entity ORDER BY COUNT(*) DESC) as rn
            FROM top_themes
            GROUP BY entity, theme_name
        )
        WHERE rn = 1
    )
    SELECT m.*, t.top_theme, s.top_articles, s.top_story_source_count
    FROM entity_metrics m
    LEFT JOIN top_theme_per_entity t USING (entity)
    LEFT JOIN top_story_url s USING (entity)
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

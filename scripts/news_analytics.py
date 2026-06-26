import csv
import os
import html
import sys
from pathlib import Path

from google.cloud import bigquery
import pandas as pd
from google import genai
from google.genai import types

# Canonical model constants — update here to roll all callers at once.
GEMINI_NARRATIVE_MODEL = "gemini-3.5-flash"  # narratives (battle report, spike summary)
GEMINI_FLASH_MODEL = "gemini-3-flash-preview"  # bulk classification / extraction
# Both models run on the global Vertex AI endpoint.
GEMINI_LOCATION = "global"

# Allow importing shared config from project root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from blocked_domains import build_blocked_url_filter_sql, build_blocked_title_filter_sql

# Curated domain rankings for top-story URL selection.
_DOMAIN_RANKS_FILE = Path(__file__).resolve().parent.parent / "deduplicated_domains.csv"
CURATED_DOMAIN_RANKS: dict[str, int] = {}
if _DOMAIN_RANKS_FILE.exists():
    with open(_DOMAIN_RANKS_FILE) as f:
        for row in csv.DictReader(f):
            CURATED_DOMAIN_RANKS[row["domain"]] = int(row["rank"])

# --- Configuration ---
PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
DATASET_ID = os.environ.get("BIGQUERY_DATASET_ID", "news_alerts")

def _build_curated_domain_sql():
    """Build SQL fragments for filtering and ranking by curated domains."""
    if not CURATED_DOMAIN_RANKS:
        return "", "t2.tranco_rank ASC"
    domains_list = ", ".join(f"'{d}'" for d in CURATED_DOMAIN_RANKS)
    filter_clause = f"AND t2.domain IN ({domains_list})"
    case_lines = "\n".join(
        f"            WHEN t2.domain = '{d}' THEN {r}"
        for d, r in sorted(CURATED_DOMAIN_RANKS.items(), key=lambda x: x[1])
    )
    rank_expr = f"CASE\n{case_lines}\n            ELSE 9999 END ASC"
    return filter_clause, rank_expr


def build_tranco_rank_sql(
    domain_alias: str, table_ref: str, fallback_levels: int = 2
) -> tuple[str, str]:
    """Return (rank_select_expr, join_clauses) that add a `tranco_rank` column
    to a query whose `domain_alias` table exposes a `domain` column.

    Ranking takes the most-specific match present in Tranco: the exact host
    first, then the host with its leftmost label(s) progressively stripped.
    Because Tranco lists *registered* domains, the longest candidate that
    actually exists in it is the registered domain — so this needs no public-
    suffix list and handles multi-part TLDs correctly
    (news.bbc.co.uk -> bbc.co.uk, not co.uk). `fallback_levels` is how many
    subdomain levels to strip (2 covers essentially all real news hosts);
    `table_ref` is the fully-qualified Tranco table, e.g. `proj.ds.tranco_top1m`.

    Defined once so the two call sites (the 15-min ingest gate in function/main
    and the daily-report share-of-voice query below) can't drift.
    """
    a = domain_alias
    aliases = [f"t{i}" for i in range(fallback_levels + 1)]
    rank_expr = "COALESCE(" + ", ".join(f"{al}.rank" for al in aliases) + ") AS tranco_rank"

    lines = [f"LEFT JOIN `{table_ref}` t0\n          ON t0.domain = {a}.domain"]
    for i in range(1, fallback_levels + 1):
        # Strip the leftmost i labels off the host to form the next candidate.
        strip_re = "^" + r"[^.]+\." * i
        candidate = rf"REGEXP_REPLACE({a}.domain, r'{strip_re}', '')"
        # Only consult this fallback when every more-specific candidate missed,
        # so at most one tN matches and COALESCE returns the most specific.
        prior_null = " AND ".join(f"t{j}.rank IS NULL" for j in range(i))
        lines.append(
            f"LEFT JOIN `{table_ref}` t{i}\n"
            f"          ON t{i}.domain = {candidate}\n"
            f"          AND {prior_null}"
        )
    joins = "\n        ".join(lines)
    return rank_expr, joins


def get_entity_metrics(bq_client, entity_config, days=1):
    """
    Fetches metrics for entities defined in entity_config from GDELT.
    entity_config: dict { 'DisplayName': ['term1', 'term2', ...], ... }

    Entity disambiguation is handled upstream by Gemini at ingest time.
    This GDELT-based query is used for the daily report's share-of-voice
    table (broad coverage, not limited to ingested articles).
    """
    entity_conditions = []

    # Context terms to validate ambiguous matches (strict — avoid celebrity/finance noise)
    _ai_context_regex = r"(artificial intelligence|machine learning|deep learning|llm|generative ai|neural network|chatbot|openai|anthropic|google deepmind|large language model)"

    for display_name, terms in entity_config.items():
        term_conditions = []
        for term in terms:
            safe_term = term.lower()
            title_expr = "LOWER(COALESCE(REGEXP_EXTRACT(Extras, r'<PAGE_TITLE>(.*?)</PAGE_TITLE>'), ''))"
            base_check = f"(REGEXP_CONTAINS({title_expr}, r'\\b{safe_term}\\b') OR REGEXP_CONTAINS(LOWER(DocumentIdentifier), r'\\b{safe_term}\\b'))"

            # Disambiguate inherently ambiguous terms with a strict AI context check
            if safe_term in ['gemini', 'claude', 'grok', 'gemma', 'veo', 'codex', 'sora']:
                context_check = f"(REGEXP_CONTAINS({title_expr}, r'{_ai_context_regex}') OR REGEXP_CONTAINS(LOWER(DocumentIdentifier), r'{_ai_context_regex}'))"
                term_conditions.append(f"({base_check} AND {context_check})")
            else:
                term_conditions.append(base_check)

        full_condition = " OR ".join(term_conditions)
        entity_conditions.append(f"IF({full_condition}, '{display_name}', NULL)")

    # Join conditions into a single array-like selection to unnest later
    cases_sql = ", ".join(entity_conditions)
    domain_filter = build_blocked_url_filter_sql()
    title_filter = build_blocked_title_filter_sql([])
    curated_filter, curated_rank = _build_curated_domain_sql()
    tranco_rank_expr, tranco_joins = build_tranco_rank_sql(
        "e", f"{PROJECT_ID}.{DATASET_ID}.tranco_top1m"
    )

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
          {title_filter}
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
            {tranco_rank_expr}
        FROM exploded e
        {tranco_joins}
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
            -- Normalize title for clustering: lowercase, strip non-alpha, filter stop words, trunc to 5 chars, sort
            ARRAY_TO_STRING(
                ARRAY(
                    SELECT x FROM (
                        SELECT SUBSTR(x, 1, 5) as x FROM UNNEST(
                            SPLIT(REGEXP_REPLACE(
                                LOWER(REGEXP_EXTRACT(Extras, r'<PAGE_TITLE>(.*?)</PAGE_TITLE>')),
                                r'[^a-z0-9 ]', ''
                            ), ' ')
                        ) AS x 
                        WHERE x NOT IN ('the', 'a', 'an', 'and', 'or', 'of', 'to', 'in', 'on', 'with', 'by', 'is', 'at', 'it', 'for', 'from', 'new', 'what', 'you', 'need', 'know', 'here', 'are', 'was', 'were', 'has', 'have', 'had', 'be', 'been', 'this', 'that', 'these', 'those')
                        AND LENGTH(x) > 1
                    ) ORDER BY x LIMIT 6
                ),
                ' '
            ) as title_key
        FROM with_ranks
        WHERE REGEXP_EXTRACT(Extras, r'<PAGE_TITLE>(.*?)</PAGE_TITLE>') IS NOT NULL
    ),
    domain_reach AS (
        SELECT
            entity,
            title_key,
            domain,
            MIN(tranco_rank) as rank
        FROM titled
        WHERE title_key != ''
        GROUP BY entity, title_key, domain
    ),
    story_reach AS (
        SELECT
            entity,
            title_key,
            COUNT(*) as source_count,
            SUM(CASE 
                WHEN rank <= 1000 THEN 10 
                WHEN rank <= 20000 THEN 3
                ELSE 1 
            END) as weighted_count,
            MIN(rank) as best_rank
        FROM domain_reach
        GROUP BY entity, title_key
    ),
    top_story_per_entity AS (
        SELECT entity, title_key, source_count, best_rank,
               ROW_NUMBER() OVER (PARTITION BY entity ORDER BY weighted_count DESC, best_rank ASC) as rn
        FROM story_reach
    ),
    top_story_url AS (
        SELECT t.entity,
               ARRAY_AGG(
                   STRUCT(t2.title, t2.url, t2.tone)
                   ORDER BY {curated_rank}
                   LIMIT 1
               ) as top_articles,
               t.source_count as top_story_source_count
        FROM top_story_per_entity t
        JOIN titled t2 ON t2.entity = t.entity AND t2.title_key = t.title_key
        WHERE t.rn = 1
          {curated_filter}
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

def _needs_translation(title: str) -> bool:
    """Return True if the title appears non-English (>10% non-ASCII chars)."""
    if not title:
        return False
    decoded = html.unescape(title)
    non_ascii = sum(1 for c in decoded if ord(c) > 127)
    return non_ascii / len(decoded) >= 0.1


def batch_translate_titles(client: genai.Client, titles: list[str]) -> list[str]:
    """Translate a batch of non-English titles in a single Gemini call.

    Accepts raw titles, decodes HTML entities, filters for those actually
    needing translation, sends one batched request, and returns titles in
    the same order with translations applied where needed.
    """
    decoded = [html.unescape(t) if t else "" for t in titles]
    # Build list of (index, decoded_title) pairs that need translation
    to_translate = [(i, decoded[i]) for i in range(len(decoded)) if _needs_translation(decoded[i])]

    if not to_translate:
        return decoded

    # Process in chunks to stay within reasonable prompt sizes
    CHUNK_SIZE = 50
    for chunk_start in range(0, len(to_translate), CHUNK_SIZE):
        chunk = to_translate[chunk_start : chunk_start + CHUNK_SIZE]

        # Number each title so the model preserves ordering
        numbered = "\n".join(f"{j+1}. {t}" for j, (_, t) in enumerate(chunk))
        prompt = (
            "Translate each numbered headline below to English. "
            "Return ONLY the translations, one per line, keeping the same numbering.\n\n"
            + numbered
        )

        try:
            response = client.models.generate_content(
                model=GEMINI_FLASH_MODEL,
                contents=prompt,
                config=types.GenerateContentConfig(
                    max_output_tokens=2048,
                    temperature=0.0,
                    thinking_config=types.ThinkingConfig(thinking_budget=0),
                ),
            )
            lines = response.text.strip().splitlines()

            # Parse numbered responses back
            translations = {}
            for line in lines:
                line = line.strip()
                if not line:
                    continue
                for j in range(len(chunk)):
                    prefix = f"{j+1}. "
                    if line.startswith(prefix):
                        translations[j] = line[len(prefix):]
                        break

            # Apply translations back into decoded list
            for j, (orig_idx, _) in enumerate(chunk):
                if j in translations:
                    decoded[orig_idx] = translations[j]
        except Exception:
            pass  # Fall back to decoded (untranslated) titles for this chunk

    return decoded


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
    
    try:
        response = client.models.generate_content(
            model=GEMINI_NARRATIVE_MODEL,
            contents=prompt,
            config=types.GenerateContentConfig(
                max_output_tokens=2048,
                temperature=0.3,
                thinking_config=types.ThinkingConfig(thinking_budget=1024),
            ),
        )
        return response.text.strip()
    except Exception as exc:
        return f"Error generating battle narrative: {exc}"

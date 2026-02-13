
from google.cloud import bigquery
import datetime

client = bigquery.Client(project="news-alerts-486922")

# Keywords and Themes from daily_report.py
keyword_regex = r"\b(artificial intelligence|ai|genai|agi|openai|anthropic|deepmind|mistral|chatgpt|gpt-4|gpt-5|gemini|claude|llama|copilot|llm|large language model|generative ai|frontier model|ai safety|ai risk|ai policy)\b"
theme_regex = r"(COMPUTER_ARTIFICIAL_INTELLIGENCE|TECH_ARTIFICIAL_INTELLIGENCE)"

query = f"""
SELECT
  DocumentIdentifier AS url
FROM `gdelt-bq.gdeltv2.gkg_partitioned`
WHERE _PARTITIONTIME >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
  AND REGEXP_REPLACE(NET.HOST(DocumentIdentifier), r'^www\\.', '') = 'businessinsider.com'
  AND (
    REGEXP_CONTAINS(LOWER(Extras), r'{keyword_regex}')
    OR REGEXP_CONTAINS(LOWER(DocumentIdentifier), r'{keyword_regex}')
    OR REGEXP_CONTAINS(V2Themes, r'{theme_regex}')
  )
LIMIT 50
"""

print("Fetching AI article URLs from Business Insider (Last 24h)...")
results = list(client.query(query).result())

for row in results:
    print(row.url)

from google.cloud import bigquery
import sys

client = bigquery.Client(project="news-alerts-486922")

url_to_check = "https://www.sfgate.com/tech/article/alarm-openai-anthropic-21350218.html"

# Search for the URL pattern in the last few days
query = f"""
SELECT DATE, DocumentIdentifier, V2Themes, Extras
FROM `gdelt-bq.gdeltv2.gkg_partitioned`
WHERE _PARTITIONTIME >= TIMESTAMP('2026-02-11')
  AND DocumentIdentifier LIKE '%sfgate.com%openai-anthropic%'
LIMIT 10
"""

print(f"Checking GDELT for: {url_to_check}")
results = list(client.query(query).result())

if not results:
    print("Article NOT FOUND in GDELT.")
else:
    print("Article FOUND in GDELT:")
    for row in results:
        print(f"  Date: {row.DATE}")
        print(f"  URL: {row.DocumentIdentifier}")
        print(f"  Themes: {row.V2Themes[:100]}...")


import os
from google.cloud import bigquery, secretmanager
from exa_py import Exa
from urllib.parse import urlparse

import os; PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
DATASET_ID = "news_alerts"
TABLE_ID = "article_log"
TRANCO_TABLE = "tranco_top1m"

def get_secret(secret_id):
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{PROJECT_ID}/secrets/{secret_id}/versions/latest"
    response = client.access_secret_version(request={"name": name})
    return response.payload.data.decode("UTF-8")

def main():
    bq_client = bigquery.Client(project=PROJECT_ID)
    exa_client = Exa(get_secret("exa_api_key"))

    # 1. Find Tier 1 articles (Rank <= 1000) that are missing text
    query = f"""
    WITH ranked_articles AS (
        SELECT 
            a.url,
            a.keyword,
            a.discovered_at,
            t.rank
        FROM `{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}` a
        JOIN `{PROJECT_ID}.{DATASET_ID}.{TRANCO_TABLE}` t
        ON REGEXP_REPLACE(NET.HOST(a.url), r'^www\.', '') = t.domain
        WHERE a.exa_text IS NULL
    )
    SELECT * FROM ranked_articles
    WHERE rank <= 1000
    ORDER BY discovered_at DESC
    LIMIT 50
    """
    
    print("Finding missing Tier 1 texts...")
    rows = list(bq_client.query(query).result())
    
    if not rows:
        print("No Tier 1 articles found needing backfill.")
        return

    print(f"Found {len(rows)} articles to backfill.")
    urls = [row.url for row in rows]

    # 2. Fetch from Exa
    try:
        print("Calling Exa API...")
        response = exa_client.get_contents(urls, text=True)
        results = {r.url: r.text for r in response.results if r.text}
        print(f"Fetched text for {len(results)}/{len(urls)} articles.")
    except Exception as e:
        print(f"Exa Error: {e}")
        return

    # 3. Update BigQuery
    # Note: BQ updates are expensive/slow via DML. 
    # For a small backfill script, we'll do it iteratively or batch it.
    # Given the small scale (50), iterative UPDATEs are acceptable for a one-off.
    
    print("Updating BigQuery records...")
    updated_count = 0
    for url, text in results.items():
        # Escape text for SQL
        safe_text = text.replace("'", "'").replace('"', '"')
        
        update_sql = f"""
        UPDATE `{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}`
        SET exa_text = @text
        WHERE url = @url
        """
        
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("text", "STRING", text),
                bigquery.ScalarQueryParameter("url", "STRING", url)
            ]
        )
        
        try:
            bq_client.query(update_sql, job_config=job_config).result()
            updated_count += 1
            print(f"Updated: {url[:60]}...")
        except Exception as e:
            print(f"Failed to update {url}: {e}")

    print(f"Backfill complete. Updated {updated_count} records.")

if __name__ == "__main__":
    main()

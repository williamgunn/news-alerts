
from google.cloud import bigquery

PROJECT_ID = "news-alerts-486922"
DATASET_ID = "news_alerts"
TABLE_ID = "article_log"

def main():
    client = bigquery.Client(project=PROJECT_ID)
    
    query = f"""
    SELECT
        COUNT(*) as total_articles,
        COUNT(exa_text) as articles_with_text
    FROM `{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}`
    """
    
    print("Querying article counts...")
    results = list(client.query(query).result())
    
    if results:
        row = results[0]
        total = row.total_articles
        with_text = row.articles_with_text
        print(f"\n--- Article Log Stats ---")
        print(f"Total Articles Logged: {total}")
        print(f"Articles with Full Text: {with_text}")
        if total > 0:
             print(f"Full Text Coverage: {(with_text / total) * 100:.2f}%")
    else:
        print("No results returned.")

if __name__ == "__main__":
    main()

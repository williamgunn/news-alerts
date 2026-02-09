News Alerts Project

Objective: Build a near real-time alerting system that detects statistical anomalies in news volume (via GDELT) and provides a high-quality, full-text based explanation (via Exa.ai and Gemini) using an entirely serverless GCP architecture.

Architecture Stack (Revised):

Platform: Google Cloud Platform (Serverless)

Trigger: Cloud Scheduler -> Pub/Sub

Compute: Cloud Functions (2nd Gen, Python 3.11+)

Detection Data Source: BigQuery Public Dataset (GDELT GKG)

Analysis Data Source (Content): Exa.ai API

Summarization LLM: Vertex AI (Gemini 1.5 Pro)

Data Storage (Baselines): BigQuery Private Dataset

Secrets Management: Secret Manager (Slack Webhook, Exa API Key)

Alerting Channel: Slack Incoming Webhook.

Phase 0: Prerequisites & Environment Setup

Action: Ensure the GCP project and external accounts are ready.

GCP Project created with billing enabled.

APIs Enabled:

Cloud Functions API

Cloud Build API

Pub/Sub API

Cloud Scheduler API

BigQuery API

Secret Manager API

Vertex AI API (New)

External Accounts:

Slack: Create App, get Incoming Webhook URL.

Exa.ai: Create account, generate API Key (New).

Phase 1: Infrastructure as Code (Terraform Definition)

Action: Define GCP resources. Major changes here involve IAM roles for Vertex AI and managing the Exa secret.

Required Resources:

google_secret_manager_secret & google_secret_manager_secret_version:

Create secrets for: slack_webhook_url and exa_api_key.

google_pubsub_topic & google_cloud_scheduler_job: (No change from previous plan) Schedule every 15 mins.

google_bigquery_dataset & google_bigquery_table: (No change from previous plan) For storing baselines.

google_service_account (for the Cloud Function): (No change)

google_project_iam_member (Roles for the SA):

roles/bigquery.jobUser

roles/bigquery.dataEditor (Private dataset)

roles/bigquery.dataViewer (Public GDELT)

roles/secretmanager.secretAccessor

roles/logging.logWriter

roles/aiplatform.user (New: Required to call Vertex AI models)

google_cloudfunctions2_function:

Runtime: python311

Service Account: The SA created above.

Environment Variables needed:

GCP_PROJECT_ID

GCP_REGION (e.g., us-central1 - needed for Vertex init)

BIGQUERY_DATASET_ID

HISTORY_TABLE_ID

TARGET_KEYWORDS

Z_SCORE_THRESHOLD

Phase 2: Database Schema Design (BigQuery)

(No Change from previous plan. We still use BigQuery and GDELT for the statistical baseline.)

Table: keyword_history_15min
Partitioned by event_timestamp (DAY).

Field Name  Type    Description
event_timestamp TIMESTAMP   Start time of 15-min window (UTC).
keyword STRING  The keyword tracked.
article_count   INT64   Mentions in GDELT this window.
Phase 3: Cloud Function Logic Implementation (Python)

Action: Write the core logic. This section has significant changes to integrate Exa and Vertex AI.

Dependencies (requirements.txt):

code
Code
download
content_copy
expand_less
google-cloud-bigquery
google-cloud-secret-manager
google-cloud-aiplatform>=1.38.0
exa-py
pandas
numpy
requests

Pseudo-code Logic Flow (main.py):

code
Python
download
content_copy
expand_less
import os
import json
import datetime
import numpy as np
import requests
from google.cloud import bigquery, secretmanager
# New Imports
import vertexai
from vertexai.generative_models import GenerativeModel, SafetySetting
from exa_py import Exa

# --- Configuration & Clients ---
PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
REGION = os.environ.get("GCP_REGION")
KEYWORDS = os.environ.get("TARGET_KEYWORDS").split(",")
THRESHOLD = float(os.environ.get("Z_SCORE_THRESHOLD", 3.5))
# ... other BQ env vars ...

# Initialize GCP Clients
bq_client = bigquery.Client()
secrets_client = secretmanager.SecretManagerServiceClient()

# Initialize Vertex AI (No key needed, uses Service Account IAM)
vertexai.init(project=PROJECT_ID, location=REGION)
# Use Gemini 1.5 Pro (or 'gemini-1.5-flash' for speed/cost savings)
model = GenerativeModel("gemini-1.5-pro") 

# Fetch Exa Key from Secret Manager (Helper function assumed)
EXA_API_KEY = get_secret("exa_api_key")
exa = Exa(EXA_API_KEY)

def main(event, context):
    """Triggered by Pub/Sub every 15 minutes."""
    # Calculate time window boundaries for GDELT and Exa
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    window_start = now_utc - datetime.timedelta(minutes=15)
    # Format start time into ISO 8601 string for Exa API
    exa_start_time_iso = window_start.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    for keyword in KEYWORDS:
        process_keyword(keyword.strip(), window_start, exa_start_time_iso)

def process_keyword(keyword, window_start_dt, exa_start_iso):
    # --- STEP 1 & 2: DETECTION (GDELT/BigQuery) ---
    # (This logic remains unchanged. Query BQ for current volume 
    # vs historical baseline to calculate Z-Score.)
    # ... [See previous plan for SQL logic] ...
    # current_vol = ...
    # z_score = ...

    # --- STEP 3: DECISION ---
    if z_score > THRESHOLD and current_vol > 20: 
        print(f">>> SPIKE DETECTED FOR {keyword} <<<")
        # Pass the newly calculated ISO start time to the analysis function
        analyze_and_alert(keyword, current_vol, z_score, exa_start_iso)

    # --- STEP 4: HOUSEKEEPING ---
    # (Save current counts to BQ baseline table)


def analyze_and_alert(keyword, volume, z_score, start_time_iso):
    print(f"Analyzing spike with Exa.ai since: {start_time_iso}")
    
    # --- STEP A: FETCH FULL CONTENT (The Exa Upgrade) ---
    try:
        # Search Exa for news published only within the spike window.
        # We request full text content.
        search_response = exa.search_and_contents(
            query=f'news about "{keyword}"',
            num_results=5,
            use_autoprompt=True, # Let Exa optimize the query
            start_published_date=start_time_iso,
            text=True, # <--- Crucial: Requesting full text
            category="news"
        )
        results_list = search_response.results
        
        if not results_list:
             print("Exa returned no results for this window.")
             # Handle edge case: Send alert without summary or skip.
             return

    except Exception as e:
        print(f"Exa API Error: {e}")
        return

    # --- STEP B: LLM SUMMARIZATION (Vertex AI / Gemini) ---
    # Pass full results objects to summarization function
    summary_text = generate_summary_with_gemini(keyword, results_list)

    # --- STEP C: SEND ALERT (Slack) ---
    # (Fetch Slack URL from Secret Manager)
    # Construct blocks payload with summary, counts, and links to the Exa results.
    # requests.post(slack_url, json=payload)
Phase 4: Vertex AI Integration & Prompt Engineering

Action: Implement the generate_summary_with_gemini function.

This function now receives full article text, not just headlines. The prompt must be updated to leverage this capability.

code
Python
download
content_copy
expand_less
def generate_summary_with_gemini(keyword, results_list):
    """
    Takes Exa result objects (containing full text), formats a prompt,
    and calls Vertex AI Gemini model.
    """
    
    # 1. Prepare the context block from full text
    # We limit text length per article to fit context window comfortably if needed, 
    # though Gemini 1.5 has a huge window.
    context_block = ""
    for i, res in enumerate(results_list):
        # Grab first ~3000 chars of text to avoid massive payloads if articles are huge
        truncated_text = res.text[:3000] + "..." if res.text else "No Text Available"
        context_block += f"--- ARTICLE {i+1} ---\nTITLE: {res.title}\nSOURCE: {res.url}\nTEXT:\n{truncated_text}\n\n"

    # 2. Define the System Prompt for Gemini
    system_instruction = """
You are an expert senior news editor. A specific keyword has just seen a statistical spike in news coverage. 
Your job is to read the provided full-text articles published during this spike window and synthesize a single, accurate, declarative sentence explaining WHY this is trending.

Guidelines:
1. Start your sentence with "News is trending because..."
2. Focus on the specific actions, announcements, or events driving the coverage.
3. Avoid vague attribution like "various outlets report".
4. Synthesize facts across multiple articles if they are reporting the same event.
5. If the articles are mere opinion pieces or lack a clear news event driver, state that the trend appears driven by commentary rather than a specific new event.
"""

    # 3. Define the User Prompt
    user_prompt_content = f"""
KEYWORD DRIVING TREND: "{keyword}"

AVAILABLE ARTICLES (Full Text):
{context_block}

Explain the trend in one sentence based on the text above.
"""

    # 4. Call Vertex AI Gemini
    try:
        # Define safety settings (optional, but good practice for news)
        safety_settings = [
            SafetySetting(
                category=SafetySetting.HarmCategory.HARM_CATEGORY_HATE_SPEECH,
                threshold=SafetySetting.HarmBlockThreshold.BLOCK_MEDIUM_AND_ABOVE
            ),
            # Add others as needed
        ]

        generation_config = {
            "max_output_tokens": 150, # Keep it concise
            "temperature": 0.2, # Low temp for factual accuracy over creativity
        }

        response = model.generate_content(
            [system_instruction, user_prompt_content],
            generation_config=generation_config,
            safety_settings=safety_settings
        )
        
        return response.text.strip()

    except Exception as e:
        print(f"Vertex AI Generation Error: {e}")
        return f"Error generating summary for {keyword}."
Phase 5: Testing Strategy (Updated)

Exa Standalone Test: Write a small local Python script with your Exa API key to ensure exa.search_and_contents(text=True) works as expected and returns clean text data.

Vertex Standalone Test: Write a small script running locally (authenticated via gcloud auth application-default login) to ensure you can invoke the Gemini model successfully.

Integration Test (Dry Run): Deploy the Cloud Function with a very low threshold. Monitor logs to ensure:

BigQuery detects spike.

Exa API is called with the correct 15-minute ISO timestamp window.

Exa returns text payloads.

Vertex AI receives the large text payload and returns a summary.

Slack receives the final formatted alert.
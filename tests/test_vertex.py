"""Standalone smoke test for Vertex AI Gemini.

Requires local GCP auth:
    gcloud auth application-default login

Usage:
    GCP_PROJECT_ID=your_project GCP_REGION=us-central1 python tests/test_vertex.py
"""

import os
import sys

from google import genai
from google.genai import types


def main():
    project_id = os.environ.get("GCP_PROJECT_ID")
    region = os.environ.get("GCP_REGION", "us-central1")

    if not project_id:
        print("Set the GCP_PROJECT_ID environment variable first.")
        sys.exit(1)

    client = genai.Client(vertexai=True, project=project_id, location=region)

    prompt = (
        "You are a news editor. Given these headlines:\n"
        "1. Fed raises interest rates by 25 basis points\n"
        "2. Markets react to Federal Reserve rate decision\n"
        "3. Inflation data supports rate hike decision\n\n"
        "Explain in one sentence why 'federal reserve' is trending. "
        "Start with 'News is trending because...'"
    )

    print("Sending prompt to Gemini 1.5 Pro...")
    response = client.models.generate_content(
        model="gemini-1.5-pro",
        contents=prompt,
        config=types.GenerateContentConfig(
            max_output_tokens=150,
            temperature=0.2,
        ),
    )

    print(f"\nResponse:\n{response.text.strip()}")
    print("\nSuccess: Vertex AI Gemini responded.")


if __name__ == "__main__":
    main()

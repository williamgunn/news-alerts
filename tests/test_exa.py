"""Standalone smoke test for the Exa.ai API.

Usage:
    EXA_API_KEY=your_key python tests/test_exa.py
"""

import os
import sys

from exa_py import Exa


def main():
    api_key = os.environ.get("EXA_API_KEY")
    if not api_key:
        print("Set the EXA_API_KEY environment variable first.")
        sys.exit(1)

    exa = Exa(api_key)

    print("Searching Exa for recent news about 'inflation'...")
    response = exa.search_and_contents(
        query='news about "inflation"',
        num_results=3,
        use_autoprompt=True,
        text=True,
        category="news",
    )

    for i, result in enumerate(response.results, 1):
        print(f"\n--- Result {i} ---")
        print(f"Title: {result.title}")
        print(f"URL:   {result.url}")
        text_preview = (result.text or "")[:200]
        print(f"Text:  {text_preview}...")

    print(f"\nSuccess: {len(response.results)} results with full text returned.")


if __name__ == "__main__":
    main()

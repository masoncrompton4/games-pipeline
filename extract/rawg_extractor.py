"""
extract/rawg_extractor.py

Extracts video game data from the RAWG API and uploads raw JSON to GCS.

RAWG API Docs: https://rawg.io/apidocs
Free tier: 20,000 requests/month — more than enough for this pipeline.
"""

import json
import logging
import os
from datetime import datetime

import requests
from dotenv import load_dotenv
from google.cloud import storage

load_dotenv()

# ── Config ────────────────────────────────────────────────────────────────────
RAWG_API_KEY   = os.getenv("RAWG_API_KEY")
GCS_BUCKET     = os.getenv("GCS_BUCKET_NAME")
PAGE_SIZE      = int(os.getenv("RAWG_PAGE_SIZE", 40))
MAX_PAGES      = int(os.getenv("RAWG_MAX_PAGES", 25))
BASE_URL       = "https://api.rawg.io/api"

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)


# ── Extraction ─────────────────────────────────────────────────────────────────

def fetch_games_page(page: int) -> dict:
    """
    Fetch a single page of games from the RAWG /games endpoint.
    Returns the full JSON response dict.
    """
    url = f"{BASE_URL}/games"
    params = {
        "key":      RAWG_API_KEY,
        "page":     page,
        "page_size": PAGE_SIZE,
        "ordering": "-rating",       # Highest rated first
        "metacritic": "60,100",      # Only games with a Metacritic score
    }

    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()     # Raises HTTPError for 4xx/5xx responses

    log.info(f"Fetched page {page} — {len(response.json().get('results', []))} games")
    return response.json()


def extract_all_games() -> list[dict]:
    """
    Paginate through the RAWG API up to MAX_PAGES.
    Returns a flat list of all game records.
    """
    all_games = []

    for page in range(1, MAX_PAGES + 1):
        data = fetch_games_page(page)
        results = data.get("results", [])

        if not results:
            log.info(f"No more results at page {page}. Stopping early.")
            break

        all_games.extend(results)

        # RAWG returns a 'next' URL when more pages exist — stop if it's null
        if not data.get("next"):
            log.info("Reached last page of results.")
            break

    log.info(f"Total games extracted: {len(all_games)}")
    return all_games


# ── GCS Upload ─────────────────────────────────────────────────────────────────

def upload_to_gcs(games: list[dict], run_date: str) -> str:
    """
    Upload raw game data as a newline-delimited JSON file to GCS.

    Uses newline-delimited JSON (NDJSON) — one game per line.
    This format loads natively into BigQuery without any preprocessing.

    Returns the GCS URI of the uploaded file.
    """
    client = storage.Client()
    bucket = client.bucket(GCS_BUCKET)

    # Partition by date so reruns don't overwrite historical data
    gcs_path = f"raw/games/dt={run_date}/games.ndjson"
    blob = bucket.blob(gcs_path)

    # Convert list of dicts → newline-delimited JSON string
    ndjson_content = "\n".join(json.dumps(game) for game in games)
    blob.upload_from_string(ndjson_content, content_type="application/json")

    gcs_uri = f"gs://{GCS_BUCKET}/{gcs_path}"
    log.info(f"Uploaded {len(games)} records to {gcs_uri}")
    return gcs_uri


# ── Entrypoint ─────────────────────────────────────────────────────────────────

def run(run_date: str = None) -> str:
    """
    Main entrypoint. Extracts games and uploads to GCS.
    Returns the GCS URI for use by the next pipeline step.
    """
    run_date = run_date or datetime.utcnow().strftime("%Y-%m-%d")
    log.info(f"Starting extraction for run_date={run_date}")

    games = extract_all_games()

    if not games:
        raise ValueError("No games extracted — check your RAWG API key and quota.")

    gcs_uri = upload_to_gcs(games, run_date)
    return gcs_uri


if __name__ == "__main__":
    uri = run()
    print(f"Extraction complete. File at: {uri}")

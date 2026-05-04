"""
load/gcs_to_bigquery.py

Loads raw NDJSON from GCS into BigQuery raw table,
then triggers SQL transforms to populate staging and mart tables.
"""

import json
import logging
import os
from datetime import datetime

from dotenv import load_dotenv
from google.cloud import bigquery, storage

from schema.bigquery_schemas import RAW_GAMES_SCHEMA

load_dotenv()

# ── Config ─────────────────────────────────────────────────────────────────────
PROJECT_ID      = os.getenv("GCP_PROJECT_ID")
GCS_BUCKET      = os.getenv("GCS_BUCKET_NAME")
RAW_DATASET     = os.getenv("BQ_RAW_DATASET", "games_raw")
MART_DATASET    = os.getenv("BQ_MART_DATASET", "games_mart")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

bq_client = bigquery.Client(project=PROJECT_ID)


# ── Table helpers ──────────────────────────────────────────────────────────────

def ensure_table_exists(dataset: str, table_name: str, schema: list) -> str:
    """
    Creates the BigQuery table if it doesn't already exist.
    Returns the full table ID: project.dataset.table
    """
    table_id = f"{PROJECT_ID}.{dataset}.{table_name}"
    table = bigquery.Table(table_id, schema=schema)

    # Partition by _run_date so queries can filter cheaply by date
    table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field="_run_date",
    )

    bq_client.create_table(table, exists_ok=True)
    log.info(f"Table ready: {table_id}")
    return table_id


# ── Load raw ───────────────────────────────────────────────────────────────────

def load_gcs_to_raw(gcs_uri: str, run_date: str) -> int:
    """
    Loads the NDJSON file from GCS into the raw_games BigQuery table.

    Uses WRITE_APPEND so each daily run adds a new partition.
    The _run_date column lets you query a specific day's snapshot.

    Returns the number of rows loaded.
    """
    table_id = ensure_table_exists(RAW_DATASET, "raw_games", RAW_GAMES_SCHEMA)

    # Download the NDJSON, add pipeline metadata columns, re-upload enriched version
    storage_client = storage.Client()
    gcs_path = gcs_uri.replace(f"gs://{GCS_BUCKET}/", "")
    blob = storage_client.bucket(GCS_BUCKET).blob(gcs_path)
    raw_content = blob.download_as_text()

    ingested_at = datetime.utcnow().isoformat()
    enriched_rows = []

    for line in raw_content.strip().split("\n"):
        game = json.loads(line)

        # Flatten nested objects to JSON strings for raw layer
        enriched_rows.append({
            **game,
            "genres":    json.dumps(game.get("genres", [])),
            "platforms": json.dumps(game.get("platforms", [])),
            "tags":      json.dumps(game.get("tags", [])),
            "esrb_rating": json.dumps(game.get("esrb_rating")),
            "_ingested_at": ingested_at,
            "_run_date":    run_date,
        })

    # Upload enriched NDJSON back to a temp GCS path for BQ load
    enriched_path = gcs_path.replace("games.ndjson", "games_enriched.ndjson")
    enriched_blob = storage_client.bucket(GCS_BUCKET).blob(enriched_path)
    enriched_blob.upload_from_string(
        "\n".join(json.dumps(r) for r in enriched_rows),
        content_type="application/json"
    )

    # BigQuery load job
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        schema=RAW_GAMES_SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        ignore_unknown_values=True,   # Raw layer: don't fail on extra RAWG fields
    )

    enriched_uri = f"gs://{GCS_BUCKET}/{enriched_path}"
    load_job = bq_client.load_table_from_uri(enriched_uri, table_id, job_config=job_config)
    load_job.result()  # Wait for job to complete

    destination = bq_client.get_table(table_id)
    log.info(f"Loaded to {table_id}. Total rows in table: {destination.num_rows}")
    return load_job.output_rows


# ── Run SQL transform ──────────────────────────────────────────────────────────

def run_sql_transform(sql_path: str, params: dict = None) -> None:
    """
    Executes a SQL file against BigQuery.
    Supports simple {placeholder} substitution for dynamic values like run_date.
    """
    with open(sql_path) as f:
        sql = f.read()

    if params:
        for key, value in params.items():
            sql = sql.replace("{" + key + "}", value)

    log.info(f"Running transform: {sql_path}")
    query_job = bq_client.query(sql)
    query_job.result()
    log.info(f"Transform complete: {sql_path}")


# ── Data quality check ─────────────────────────────────────────────────────────

def assert_row_count(dataset: str, table: str, run_date: str, min_rows: int = 100) -> None:
    """
    Raises an error if the table has fewer than min_rows for today's run.
    This is a basic data quality gate — add more checks as you grow.
    """
    query = f"""
        SELECT COUNT(*) as row_count
        FROM `{PROJECT_ID}.{dataset}.{table}`
        WHERE _run_date = '{run_date}'
    """
    result = list(bq_client.query(query).result())
    row_count = result[0]["row_count"]

    if row_count < min_rows:
        raise ValueError(
            f"Data quality check FAILED: {dataset}.{table} has {row_count} rows "
            f"for {run_date}, expected >= {min_rows}."
        )

    log.info(f"Data quality check PASSED: {dataset}.{table} has {row_count} rows for {run_date}.")


# ── Entrypoint ─────────────────────────────────────────────────────────────────

def run(gcs_uri: str, run_date: str = None) -> None:
    """
    Full load + transform pipeline.
    Called directly or by Airflow.
    """
    run_date = run_date or datetime.utcnow().strftime("%Y-%m-%d")

    # Step 1: Load raw data from GCS → BigQuery
    rows_loaded = load_gcs_to_raw(gcs_uri, run_date)
    log.info(f"Rows loaded to raw: {rows_loaded}")

    # Step 2: Data quality check on raw
    assert_row_count(RAW_DATASET, "raw_games", run_date, min_rows=100)

    # Step 3: Transform raw → staging (SQL)
    run_sql_transform(
        "transform/transformations.sql",
        params={"project_id": PROJECT_ID, "run_date": run_date,
                "raw_dataset": RAW_DATASET, "mart_dataset": MART_DATASET}
    )

    log.info("Pipeline complete ✓")


if __name__ == "__main__":
    import sys
    if len(sys.argv) < 2:
        print("Usage: python gcs_to_bigquery.py <gcs_uri> [run_date]")
        sys.exit(1)
    gcs_uri  = sys.argv[1]
    run_date = sys.argv[2] if len(sys.argv) > 2 else None
    run(gcs_uri, run_date)

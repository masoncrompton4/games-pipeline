"""
dags/games_pipeline_dag.py

Airflow DAG: RAWG → GCS → BigQuery

Schedule: Daily at 06:00 UTC
Tasks:
  1. extract_games       — Call RAWG API, upload NDJSON to GCS
  2. load_to_bigquery    — Load GCS file into BigQuery raw table + run transforms
  3. data_quality_check  — Assert row counts in the mart table

The XCom pattern is used to pass the GCS URI between tasks
without hardcoding paths — this is a common ADE interview topic.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

# Import our pipeline modules
import sys
sys.path.insert(0, "/opt/airflow/dags")   # Adjust to your Airflow DAGs path

from extract.rawg_extractor import run as extract_run
from load.gcs_to_bigquery import run as load_run, assert_row_count
import os

# ── Default args ───────────────────────────────────────────────────────────────
# These apply to every task in the DAG unless overridden.

default_args = {
    "owner":            "data-engineering",
    "depends_on_past":  False,           # Don't wait for yesterday's run to succeed
    "email_on_failure": False,           # Set to True + add email when productionising
    "retries":          2,               # Retry twice before marking as failed
    "retry_delay":      timedelta(minutes=5),
}


# ── DAG definition ─────────────────────────────────────────────────────────────

with DAG(
    dag_id="games_pipeline",
    description="Extract games from RAWG API → GCS → BigQuery",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="0 6 * * *",       # Daily at 06:00 UTC
    catchup=False,                        # Don't backfill missed runs
    max_active_runs=1,                    # Prevent overlapping runs
    tags=["games", "rawg", "bigquery"],
) as dag:

    # ── Task 1: Extract ────────────────────────────────────────────────────────

    def extract_task(**context):
        """
        Calls the extractor and pushes the GCS URI to XCom.
        XCom (cross-communication) lets tasks share small values like file paths.
        """
        run_date = context["ds"]          # Airflow passes execution date as 'ds' (YYYY-MM-DD)
        gcs_uri = extract_run(run_date=run_date)

        # Push URI to XCom so the next task can pull it
        context["ti"].xcom_push(key="gcs_uri", value=gcs_uri)
        return gcs_uri

    extract = PythonOperator(
        task_id="extract_games",
        python_callable=extract_task,
        provide_context=True,
    )

    # ── Task 2: Load + Transform ───────────────────────────────────────────────

    def load_task(**context):
        """
        Pulls the GCS URI from XCom, loads to BigQuery, runs SQL transforms.
        """
        run_date = context["ds"]

        # Pull URI from the upstream task via XCom
        gcs_uri = context["ti"].xcom_pull(task_ids="extract_games", key="gcs_uri")

        if not gcs_uri:
            raise ValueError("No GCS URI received from extract task — check XCom.")

        load_run(gcs_uri=gcs_uri, run_date=run_date)

    load = PythonOperator(
        task_id="load_to_bigquery",
        python_callable=load_task,
        provide_context=True,
    )

    # ── Task 3: Data Quality Check ─────────────────────────────────────────────

    def quality_check_task(**context):
        """
        Asserts that the mart table has enough rows for today's run.
        Raises an error (failing the DAG) if the check doesn't pass.
        Having a quality check task is a green flag in DE interviews.
        """
        run_date = context["ds"]
        project_id   = os.getenv("GCP_PROJECT_ID")
        mart_dataset = os.getenv("BQ_MART_DATASET", "games_mart")

        assert_row_count(
            dataset=mart_dataset,
            table="fact_games",
            run_date=run_date,
            min_rows=500,              # Adjust based on expected volume
        )

    quality_check = PythonOperator(
        task_id="data_quality_check",
        python_callable=quality_check_task,
        provide_context=True,
    )

    # ── Task dependencies ──────────────────────────────────────────────────────
    # This defines the order: extract → load → quality check
    # In Airflow this is called the "DAG topology"

    extract >> load >> quality_check

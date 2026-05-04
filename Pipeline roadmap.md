# 🎮 Games Data Pipeline — RAWG → Airflow → BigQuery

A data engineering portfolio project that extracts video game data from the RAWG API,
stages it in Google Cloud Storage, and loads it into BigQuery for analysis.

## Architecture

```
RAWG API → Python Extractor → GCS (landing zone) → BigQuery Raw → BigQuery Mart
                ↑
         Apache Airflow DAG (orchestration + scheduling)
```

## Project Structure

```
games_pipeline/
├── dags/
│   └── games_pipeline_dag.py     # Airflow DAG definition
├── extract/
│   └── rawg_extractor.py         # RAWG API extraction logic
├── load/
│   └── gcs_to_bigquery.py        # GCS → BigQuery loader
├── transform/
│   └── transformations.sql       # SQL transforms (raw → staging → mart)
├── schema/
│   └── bigquery_schemas.py       # BigQuery table schemas
├── tests/
│   └── test_extractor.py         # Unit tests
├── .env.example                  # Environment variable template
├── requirements.txt
└── README.md
```

## Setup Instructions

### 1. Prerequisites
- Python 3.10+
- Google Cloud account (free tier is sufficient)
- RAWG API key (free at https://rawg.io/apidocs)
- Apache Airflow 2.x (local or via Docker)

### 2. Google Cloud Setup
```bash
# Create a GCS bucket
gsutil mb gs://your-games-pipeline-bucket

# Create a BigQuery dataset
bq mk --dataset your_project:games_raw
bq mk --dataset your_project:games_mart

# Create and download a service account key
# IAM → Service Accounts → Create → Grant BigQuery Admin + Storage Admin roles
```

### 3. Install Dependencies
```bash
pip install -r requirements.txt
```

### 4. Environment Variables
```bash
cp .env.example .env
# Fill in your values in .env
```

### 5. Run Locally (without Airflow)
```bash
python extract/rawg_extractor.py
python load/gcs_to_bigquery.py
```

### 6. Deploy to Airflow
Copy `dags/games_pipeline_dag.py` to your Airflow DAGs folder.
Set the environment variables as Airflow Variables or Connections.

## BigQuery Tables

| Table | Dataset | Description |
|-------|---------|-------------|
| `raw_games` | `games_raw` | Raw JSON from RAWG API |
| `stg_games` | `games_raw` | Cleaned, typed staging table |
| `fact_games` | `games_mart` | Analysis-ready mart table |

## Extending This Project (Ideas)
- Add a `dim_genres` and `dim_platforms` table for a proper star schema
- Connect Looker Studio to `games_mart.fact_games` for a dashboard
- Add incremental loading (only pull games added/updated since last run)
- Pull additional endpoints: `/games/{id}/screenshots`, `/games/{id}/movies`

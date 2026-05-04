"""
schema/bigquery_schemas.py

Defines BigQuery table schemas for all three layers:
  - raw_games:  mirrors the RAWG API response (loose typing, JSON friendly)
  - stg_games:  cleaned and typed columns
  - fact_games: analysis-ready mart table
"""

from google.cloud.bigquery import SchemaField

# ── Raw Layer ──────────────────────────────────────────────────────────────────
# Keep this loose — raw should be a faithful landing of the source data.
# Use STRING for anything uncertain; we'll cast properly in staging.

RAW_GAMES_SCHEMA = [
    SchemaField("id",                "INTEGER",  mode="REQUIRED"),
    SchemaField("name",              "STRING",   mode="NULLABLE"),
    SchemaField("slug",              "STRING",   mode="NULLABLE"),
    SchemaField("released",          "STRING",   mode="NULLABLE"),   # Cast to DATE in staging
    SchemaField("tba",               "BOOLEAN",  mode="NULLABLE"),
    SchemaField("background_image",  "STRING",   mode="NULLABLE"),
    SchemaField("rating",            "FLOAT64",  mode="NULLABLE"),
    SchemaField("rating_top",        "INTEGER",  mode="NULLABLE"),
    SchemaField("ratings_count",     "INTEGER",  mode="NULLABLE"),
    SchemaField("reviews_count",     "INTEGER",  mode="NULLABLE"),
    SchemaField("metacritic",        "INTEGER",  mode="NULLABLE"),
    SchemaField("playtime",          "INTEGER",  mode="NULLABLE"),   # Hours
    SchemaField("suggestions_count", "INTEGER",  mode="NULLABLE"),
    SchemaField("updated",           "STRING",   mode="NULLABLE"),   # Cast to TIMESTAMP in staging
    SchemaField("genres",            "STRING",   mode="NULLABLE"),   # JSON string — parsed in staging
    SchemaField("platforms",         "STRING",   mode="NULLABLE"),   # JSON string — parsed in staging
    SchemaField("tags",              "STRING",   mode="NULLABLE"),   # JSON string
    SchemaField("esrb_rating",       "STRING",   mode="NULLABLE"),   # JSON string
    SchemaField("_ingested_at",      "TIMESTAMP", mode="REQUIRED"),  # Pipeline metadata
    SchemaField("_run_date",         "DATE",     mode="REQUIRED"),   # Partition key
]

# ── Staging Layer ──────────────────────────────────────────────────────────────
# Properly typed, cleaned, and flattened from raw.

STG_GAMES_SCHEMA = [
    SchemaField("game_id",           "INTEGER",  mode="REQUIRED"),
    SchemaField("name",              "STRING",   mode="NULLABLE"),
    SchemaField("slug",              "STRING",   mode="NULLABLE"),
    SchemaField("released_date",     "DATE",     mode="NULLABLE"),
    SchemaField("is_tba",            "BOOLEAN",  mode="NULLABLE"),
    SchemaField("rating",            "FLOAT64",  mode="NULLABLE"),
    SchemaField("rating_top",        "INTEGER",  mode="NULLABLE"),
    SchemaField("ratings_count",     "INTEGER",  mode="NULLABLE"),
    SchemaField("metacritic_score",  "INTEGER",  mode="NULLABLE"),
    SchemaField("avg_playtime_hrs",  "INTEGER",  mode="NULLABLE"),
    SchemaField("genres",            "STRING",   mode="NULLABLE"),   # Comma-separated list
    SchemaField("platforms",         "STRING",   mode="NULLABLE"),   # Comma-separated list
    SchemaField("esrb_rating",       "STRING",   mode="NULLABLE"),
    SchemaField("updated_at",        "TIMESTAMP", mode="NULLABLE"),
    SchemaField("_ingested_at",      "TIMESTAMP", mode="REQUIRED"),
    SchemaField("_run_date",         "DATE",     mode="REQUIRED"),
]

# ── Mart Layer ─────────────────────────────────────────────────────────────────
# Deduplicated, analysis-ready. One row per game (latest version wins).

FACT_GAMES_SCHEMA = [
    SchemaField("game_id",           "INTEGER",  mode="REQUIRED"),
    SchemaField("name",              "STRING",   mode="NULLABLE"),
    SchemaField("released_date",     "DATE",     mode="NULLABLE"),
    SchemaField("release_year",      "INTEGER",  mode="NULLABLE"),
    SchemaField("rating",            "FLOAT64",  mode="NULLABLE"),
    SchemaField("metacritic_score",  "INTEGER",  mode="NULLABLE"),
    SchemaField("avg_playtime_hrs",  "INTEGER",  mode="NULLABLE"),
    SchemaField("genres",            "STRING",   mode="NULLABLE"),
    SchemaField("platforms",         "STRING",   mode="NULLABLE"),
    SchemaField("esrb_rating",       "STRING",   mode="NULLABLE"),
    SchemaField("ratings_count",     "INTEGER",  mode="NULLABLE"),
    SchemaField("_last_updated",     "TIMESTAMP", mode="NULLABLE"),
]

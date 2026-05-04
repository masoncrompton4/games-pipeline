-- transform/transformations.sql
--
-- Two-step transform: raw → staging → mart
--
-- Called by gcs_to_bigquery.py with Python's str.format() substitution.
-- Placeholders like {project_id} are replaced at runtime.
--
-- Run order matters: staging must exist before mart can read from it.


-- ─────────────────────────────────────────────────────────────────────────────
-- STEP 1: raw → stg_games
-- Clean types, flatten nested JSON, filter bad rows
-- ─────────────────────────────────────────────────────────────────────────────

CREATE OR REPLACE TABLE `{project_id}.{raw_dataset}.stg_games`
PARTITION BY _run_date
AS

WITH raw AS (
    SELECT *
    FROM `{project_id}.{raw_dataset}.raw_games`
    WHERE _run_date = '{run_date}'
      AND id IS NOT NULL         -- Drop rows with no game ID
      AND name IS NOT NULL       -- Drop rows with no name
)

SELECT
    id                                      AS game_id,
    name,
    slug,

    -- Cast released string to DATE safely
    SAFE.PARSE_DATE('%Y-%m-%d', released)   AS released_date,

    tba                                     AS is_tba,
    rating,
    rating_top,
    ratings_count,
    metacritic                              AS metacritic_score,
    playtime                                AS avg_playtime_hrs,

    -- Extract genre names from JSON array: [{"id":4,"name":"Action",...}]
    ARRAY_TO_STRING(
        ARRAY(
            SELECT JSON_VALUE(g, '$.name')
            FROM UNNEST(JSON_QUERY_ARRAY(genres)) AS g
        ), ', '
    )                                       AS genres,

    -- Extract platform names from nested JSON: [{"platform":{"name":"PC"}}]
    ARRAY_TO_STRING(
        ARRAY(
            SELECT JSON_VALUE(p, '$.platform.name')
            FROM UNNEST(JSON_QUERY_ARRAY(platforms)) AS p
        ), ', '
    )                                       AS platforms,

    -- Extract ESRB rating name from JSON object: {"id":1,"name":"Everyone"}
    JSON_VALUE(esrb_rating, '$.name')       AS esrb_rating,

    SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%S', updated) AS updated_at,

    _ingested_at,
    _run_date

FROM raw;


-- ─────────────────────────────────────────────────────────────────────────────
-- STEP 2: stg_games → fact_games (mart)
-- Deduplicate: if the same game appears in multiple runs, keep the latest.
-- Add derived columns useful for analysis.
-- ─────────────────────────────────────────────────────────────────────────────

CREATE OR REPLACE TABLE `{project_id}.{mart_dataset}.fact_games`
AS

WITH ranked AS (
    -- Rank each game by most recent run — deduplication step
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY game_id
            ORDER BY _run_date DESC
        ) AS rn
    FROM `{project_id}.{raw_dataset}.stg_games`
)

SELECT
    game_id,
    name,
    released_date,
    EXTRACT(YEAR FROM released_date)    AS release_year,
    rating,
    metacritic_score,
    avg_playtime_hrs,
    genres,
    platforms,
    esrb_rating,
    ratings_count,
    updated_at                          AS _last_updated

FROM ranked
WHERE rn = 1;   -- Keep only the most recent snapshot per game

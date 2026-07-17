-- ============================================================
-- snowflake/create_tables.sql
-- Step 5 of 6: Creates all three medallion-layer tables.
--
-- Column names and types match the pyarrow Parquet schemas exactly:
--   Bronze : spark/clean_data.py BRONZE_SCHEMA
--   Silver : build_silver_dataframe() output
--   Gold   : build_gold_dataframe() output
--
-- Run after create_schema.sql.
-- ============================================================

USE WAREHOUSE COMPUTE_WH;
USE DATABASE  WEATHER_LAKEHOUSE;
USE SCHEMA    WEATHER;

-- ── Bronze: raw Open-Meteo payloads, schema-enforced ─────────────────────────
-- obs_timestamp and ingested_at are stored as strings at this layer
-- (they are raw ISO-8601 strings from the API, not yet parsed).
CREATE TABLE IF NOT EXISTS WEATHER_BRONZE (
    city                          VARCHAR(100),
    city_normalized               VARCHAR(100),
    country                       VARCHAR(200),
    country_code                  VARCHAR(10),
    latitude                      FLOAT,
    longitude                     FLOAT,
    timezone                      VARCHAR(100),
    obs_timestamp                 VARCHAR(50),       -- raw ISO string e.g. "2026-07-06T09:30"
    ingested_at                   VARCHAR(50),       -- raw ISO string e.g. "2026-07-06T08:30:19+00:00"
    temperature_celsius           FLOAT,
    apparent_temperature_celsius  FLOAT,
    relative_humidity_pct         INTEGER,
    precipitation_mm              FLOAT,
    weather_code                  INTEGER,
    cloud_cover_pct               INTEGER,
    pressure_msl_hpa              FLOAT,
    surface_pressure_hpa          FLOAT,
    wind_speed_kmh                FLOAT,
    wind_direction_deg            INTEGER,
    _loaded_at                    TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Bronze layer — raw Open-Meteo payloads, schema-enforced, no transformations';

-- ── Silver: cleaned, typed, enriched ─────────────────────────────────────────
-- obs_timestamp and ingested_at are now proper timestamps (parsed by Spark).
-- wind_category, heat_index_celsius, is_daytime are derived columns.
CREATE TABLE IF NOT EXISTS WEATHER_SILVER (
    city                          VARCHAR(100),
    city_normalized               VARCHAR(100),
    country                       VARCHAR(200),
    country_code                  VARCHAR(10),
    latitude                      FLOAT,
    longitude                     FLOAT,
    timezone                      VARCHAR(100),
    obs_timestamp                 TIMESTAMP_NTZ,
    ingested_at                   TIMESTAMP_NTZ,
    temperature_celsius           FLOAT,
    apparent_temperature_celsius  FLOAT,
    relative_humidity_pct         INTEGER,
    precipitation_mm              FLOAT,
    weather_code                  INTEGER,
    cloud_cover_pct               INTEGER,
    pressure_msl_hpa              FLOAT,
    surface_pressure_hpa          FLOAT,
    wind_speed_kmh                FLOAT,
    wind_direction_deg            INTEGER,
    record_date                   DATE,
    observation_hour              INTEGER,
    ingestion_date                DATE,
    wind_category                 VARCHAR(50),
    heat_index_celsius            FLOAT,
    is_daytime                    BOOLEAN,
    _loaded_at                    TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Silver layer — cleaned, typed, enriched weather records with derived columns';

-- ── Gold: daily city-level aggregates (primary Power BI + Snowflake source) ───
-- Column names match build_gold_dataframe() output exactly.
-- Clustering on (record_date, city_normalized) optimises date-range and
-- city-filter queries used by Power BI dashboards.
CREATE TABLE IF NOT EXISTS WEATHER_GOLD (
    city_normalized               VARCHAR(100)  NOT NULL,
    record_date                   DATE          NOT NULL,
    city                          VARCHAR(100),
    country                       VARCHAR(200),
    country_code                  VARCHAR(10),
    avg_temperature_celsius       FLOAT,
    max_temperature_celsius       FLOAT,
    min_temperature_celsius       FLOAT,
    stddev_temperature            FLOAT,
    avg_apparent_temp_celsius     FLOAT,
    avg_relative_humidity_pct     FLOAT,
    avg_wind_speed_kmh            FLOAT,
    max_wind_speed_kmh            FLOAT,
    total_precipitation_mm        FLOAT,
    avg_cloud_cover_pct           FLOAT,
    avg_pressure_msl_hpa          FLOAT,
    observation_count             INTEGER,
    dominant_weather_code         INTEGER,
    dominant_wind_category        VARCHAR(50),
    _loaded_at                    TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (record_date, city_normalized)
COMMENT = 'Gold layer — daily aggregated weather metrics per city, analytics-ready';

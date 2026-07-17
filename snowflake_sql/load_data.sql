-- ============================================================
-- snowflake/load_data.sql
-- Loads all three medallion layers from Azure Blob into Snowflake.
--
-- Prerequisites:
--   1. All DDL scripts have been run (create_database through create_stage).
--   2. The SAS token in the stages is valid and the blobs are accessible.
--      Verify with:  LIST @AZURE_GOLD_STAGE;
--   3. The Spark ETL has written Parquet files and they are uploaded.
--
-- Load strategy: TRUNCATE + COPY INTO (full daily reload).
-- For incremental loads, replace TRUNCATE + COPY with a MERGE statement.
--
-- Column mapping: Parquet column names are matched positionally using
-- $1:<column_name> syntax. This works because we use USE_LOGICAL_TYPE=TRUE
-- in FF_PARQUET, which preserves column names from the Parquet metadata.
-- ============================================================

USE WAREHOUSE COMPUTE_WH;
USE DATABASE  WEATHER_LAKEHOUSE;
USE SCHEMA    WEATHER;

-- ══════════════════════════════════════════════════════════════
-- STEP 1: Verify blobs are visible on each stage
-- ══════════════════════════════════════════════════════════════
LIST @AZURE_GOLD_STAGE      PATTERN = '.*\\.parquet';
LIST @AZURE_PROCESSED_STAGE PATTERN = '.*\\.parquet';

-- ══════════════════════════════════════════════════════════════
-- STEP 2: Load WEATHER_BRONZE from raw JSON (optional)
-- ══════════════════════════════════════════════════════════════
-- TRUNCATE TABLE WEATHER_BRONZE;
-- COPY INTO WEATHER_BRONZE (
--     city, city_normalized, country, country_code,
--     latitude, longitude, timezone, obs_timestamp, ingested_at,
--     temperature_celsius, apparent_temperature_celsius,
--     relative_humidity_pct, precipitation_mm, weather_code,
--     cloud_cover_pct, pressure_msl_hpa, surface_pressure_hpa,
--     wind_speed_kmh, wind_direction_deg
-- )
-- FROM (
--     SELECT
--         $1:city::VARCHAR,           $1:city_normalized::VARCHAR,
--         $1:country::VARCHAR,        $1:country_code::VARCHAR,
--         $1:latitude::FLOAT,         $1:longitude::FLOAT,
--         $1:timezone::VARCHAR,       $1:timestamp::VARCHAR,
--         $1:ingested_at::VARCHAR,    $1:temperature_celsius::FLOAT,
--         $1:apparent_temperature_celsius::FLOAT,
--         $1:relative_humidity_pct::INTEGER,
--         $1:precipitation_mm::FLOAT, $1:weather_code::INTEGER,
--         $1:cloud_cover_pct::INTEGER,$1:pressure_msl_hpa::FLOAT,
--         $1:surface_pressure_hpa::FLOAT,
--         $1:wind_speed_kmh::FLOAT,   $1:wind_direction_deg::INTEGER
--     FROM @AZURE_RAW_STAGE (FILE_FORMAT => FF_JSON)
-- )
-- ON_ERROR = 'CONTINUE';

-- ══════════════════════════════════════════════════════════════
-- STEP 3: Load WEATHER_SILVER from processed Parquet
-- ══════════════════════════════════════════════════════════════
TRUNCATE TABLE WEATHER_SILVER;

COPY INTO WEATHER_SILVER (
    city, city_normalized, country, country_code,
    latitude, longitude, timezone,
    obs_timestamp, ingested_at,
    temperature_celsius, apparent_temperature_celsius,
    relative_humidity_pct, precipitation_mm, weather_code,
    cloud_cover_pct, pressure_msl_hpa, surface_pressure_hpa,
    wind_speed_kmh, wind_direction_deg,
    record_date, observation_hour, ingestion_date,
    wind_category, heat_index_celsius, is_daytime
)
FROM (
    SELECT
        $1:city::VARCHAR,
        $1:city_normalized::VARCHAR,
        $1:country::VARCHAR,
        $1:country_code::VARCHAR,
        $1:latitude::FLOAT,
        $1:longitude::FLOAT,
        $1:timezone::VARCHAR,
        $1:obs_timestamp::TIMESTAMP_NTZ,
        $1:ingested_at::TIMESTAMP_NTZ,
        $1:temperature_celsius::FLOAT,
        $1:apparent_temperature_celsius::FLOAT,
        $1:relative_humidity_pct::INTEGER,
        $1:precipitation_mm::FLOAT,
        $1:weather_code::INTEGER,
        $1:cloud_cover_pct::INTEGER,
        $1:pressure_msl_hpa::FLOAT,
        $1:surface_pressure_hpa::FLOAT,
        $1:wind_speed_kmh::FLOAT,
        $1:wind_direction_deg::INTEGER,
        $1:record_date::DATE,
        $1:observation_hour::INTEGER,
        $1:ingestion_date::DATE,
        $1:wind_category::VARCHAR,
        $1:heat_index_celsius::FLOAT,
        $1:is_daytime::BOOLEAN
    FROM @AZURE_PROCESSED_STAGE (FILE_FORMAT => FF_PARQUET)
)
ON_ERROR  = 'ABORT_STATEMENT'
PURGE     = FALSE;

-- ══════════════════════════════════════════════════════════════
-- STEP 4: Load WEATHER_GOLD from gold Parquet (primary load)
-- ══════════════════════════════════════════════════════════════
TRUNCATE TABLE WEATHER_GOLD;

COPY INTO WEATHER_GOLD (
    city_normalized, record_date,
    city, country, country_code,
    avg_temperature_celsius, max_temperature_celsius, min_temperature_celsius,
    stddev_temperature, avg_apparent_temp_celsius,
    avg_relative_humidity_pct,
    avg_wind_speed_kmh, max_wind_speed_kmh,
    total_precipitation_mm, avg_cloud_cover_pct, avg_pressure_msl_hpa,
    observation_count, dominant_weather_code, dominant_wind_category
)
FROM (
    SELECT
        $1:city_normalized::VARCHAR,
        $1:record_date::DATE,
        $1:city::VARCHAR,
        $1:country::VARCHAR,
        $1:country_code::VARCHAR,
        $1:avg_temperature_celsius::FLOAT,
        $1:max_temperature_celsius::FLOAT,
        $1:min_temperature_celsius::FLOAT,
        $1:stddev_temperature::FLOAT,
        $1:avg_apparent_temp_celsius::FLOAT,
        $1:avg_relative_humidity_pct::FLOAT,
        $1:avg_wind_speed_kmh::FLOAT,
        $1:max_wind_speed_kmh::FLOAT,
        $1:total_precipitation_mm::FLOAT,
        $1:avg_cloud_cover_pct::FLOAT,
        $1:avg_pressure_msl_hpa::FLOAT,
        $1:observation_count::INTEGER,
        $1:dominant_weather_code::INTEGER,
        $1:dominant_wind_category::VARCHAR
    FROM @AZURE_GOLD_STAGE (FILE_FORMAT => FF_PARQUET)
)
ON_ERROR  = 'ABORT_STATEMENT'
PURGE     = FALSE;

-- ══════════════════════════════════════════════════════════════
-- STEP 5: Verify row counts after load
-- ══════════════════════════════════════════════════════════════
SELECT 'WEATHER_SILVER' AS table_name,
       COUNT(*)         AS row_count,
       MAX(_loaded_at)  AS latest_load
FROM   WEATHER_SILVER

UNION ALL

SELECT 'WEATHER_GOLD'   AS table_name,
       COUNT(*)         AS row_count,
       MAX(_loaded_at)  AS latest_load
FROM   WEATHER_GOLD

ORDER BY table_name;

-- ============================================================
-- snowflake/create_file_format.sql
-- Step 3 of 6: Creates named file formats for Parquet and JSON.
--
-- Run after create_schema.sql.
-- Named formats are reused by the stage and COPY INTO statements,
-- keeping load commands concise and consistent.
-- ============================================================

USE WAREHOUSE COMPUTE_WH;
USE DATABASE  WEATHER_LAKEHOUSE;
USE SCHEMA    WEATHER;

-- ── Parquet format (primary — used for all three medallion layers) ────────────
-- SNAPPY compression matches what pyarrow writes by default.
-- USE_LOGICAL_TYPE = TRUE tells Snowflake to use Parquet logical types
-- (e.g. DATE, TIMESTAMP_NTZ) instead of raw physical types (INT32, INT64).
CREATE OR REPLACE FILE FORMAT FF_PARQUET
    TYPE                = 'PARQUET'
    SNAPPY_COMPRESSION  = TRUE
    USE_LOGICAL_TYPE    = TRUE
    NULL_IF             = ()
    COMMENT = 'Snappy-compressed Parquet with logical type mapping';

-- ── JSON format (fallback — used when loading data.json directly) ─────────────
CREATE OR REPLACE FILE FORMAT FF_JSON
    TYPE              = 'JSON'
    STRIP_OUTER_ARRAY = TRUE
    NULL_IF           = ('NULL', 'null', '')
    DATE_FORMAT       = 'AUTO'
    TIMESTAMP_FORMAT  = 'AUTO'
    COMMENT = 'JSON array format for gold layer data.json';

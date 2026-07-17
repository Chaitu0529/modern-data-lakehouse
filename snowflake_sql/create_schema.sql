-- ============================================================
-- snowflake/create_schema.sql
-- Step 2 of 6: Creates the WEATHER schema.
--
-- Run after create_database.sql.
-- ============================================================

USE WAREHOUSE COMPUTE_WH;
USE DATABASE  WEATHER_LAKEHOUSE;

-- All pipeline objects live in this schema
CREATE SCHEMA IF NOT EXISTS WEATHER
    DATA_RETENTION_TIME_IN_DAYS = 1
    COMMENT = 'Weather pipeline — tables, views, stages, file formats';

USE SCHEMA WEATHER;

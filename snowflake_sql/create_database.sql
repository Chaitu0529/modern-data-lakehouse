-- ============================================================
-- snowflake/create_database.sql
-- Step 1 of 6: Creates the virtual warehouse and database.
--
-- Run as:  SYSADMIN  or  ACCOUNTADMIN
-- Idempotent: safe to re-run; uses IF NOT EXISTS throughout.
-- ============================================================

-- ── Virtual warehouse ─────────────────────────────────────────────────────────
-- X-SMALL is sufficient for daily city-scale weather loads.
-- AUTO_SUSPEND=60 means the warehouse shuts down after 60 seconds of
-- inactivity so you are not billed while the pipeline is idle.
CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
    WAREHOUSE_SIZE   = 'X-SMALL'
    AUTO_SUSPEND     = 60
    AUTO_RESUME      = TRUE
    INITIALLY_SUSPENDED = TRUE
    COMMENT = 'Modern Data Lakehouse — compute warehouse';

-- ── Database ──────────────────────────────────────────────────────────────────
CREATE DATABASE IF NOT EXISTS WEATHER_LAKEHOUSE
    DATA_RETENTION_TIME_IN_DAYS = 1
    COMMENT = 'Modern Data Lakehouse — weather pipeline database';

-- Set active context for the session
USE WAREHOUSE COMPUTE_WH;
USE DATABASE  WEATHER_LAKEHOUSE;

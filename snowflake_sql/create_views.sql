-- ============================================================
-- snowflake/create_views.sql
-- Step 6 of 6: Creates analytical views on WEATHER_GOLD.
--
-- These views are what Power BI connects to via DirectQuery or Import.
-- Column names match the WEATHER_GOLD table exactly.
--
-- Run after create_tables.sql.
-- ============================================================

USE WAREHOUSE COMPUTE_WH;
USE DATABASE  WEATHER_LAKEHOUSE;
USE SCHEMA    WEATHER;

-- ── View 1: Daily summary — primary Power BI data source ─────────────────────
-- Returns one row per city per date with all metrics.
-- Power BI temperature trend, humidity, wind speed charts use this view.
CREATE OR REPLACE VIEW V_DAILY_SUMMARY AS
SELECT
    city,
    city_normalized,
    country,
    country_code,
    record_date,
    avg_temperature_celsius,
    max_temperature_celsius,
    min_temperature_celsius,
    stddev_temperature,
    avg_apparent_temp_celsius,
    avg_relative_humidity_pct,
    avg_wind_speed_kmh,
    max_wind_speed_kmh,
    total_precipitation_mm,
    avg_cloud_cover_pct,
    avg_pressure_msl_hpa,
    observation_count,
    dominant_weather_code,
    dominant_wind_category,
    _loaded_at
FROM WEATHER_GOLD
ORDER BY record_date DESC, city;

-- ── View 2: Per-city statistics across all dates ──────────────────────────────
-- Used for city comparison cards and ranking tables in Power BI.
CREATE OR REPLACE VIEW V_CITY_STATS AS
SELECT
    city,
    city_normalized,
    COUNT(DISTINCT record_date)                AS days_observed,
    ROUND(AVG(avg_temperature_celsius),  2)    AS overall_avg_temp_celsius,
    ROUND(MAX(max_temperature_celsius),  2)    AS all_time_max_temp_celsius,
    ROUND(MIN(min_temperature_celsius),  2)    AS all_time_min_temp_celsius,
    ROUND(AVG(avg_relative_humidity_pct), 2)   AS overall_avg_humidity_pct,
    ROUND(AVG(avg_wind_speed_kmh),       2)    AS overall_avg_wind_kmh,
    ROUND(SUM(total_precipitation_mm),   2)    AS total_precipitation_mm,
    SUM(observation_count)                     AS total_observations,
    MIN(record_date)                           AS first_record_date,
    MAX(record_date)                           AS latest_record_date
FROM WEATHER_GOLD
GROUP BY city, city_normalized
ORDER BY city;

-- ── View 3: Latest reading per city — KPI card source ────────────────────────
-- Returns the most recent daily row for each city.
-- Power BI KPI cards (current temperature, humidity, wind) use this view.
CREATE OR REPLACE VIEW V_LATEST_READINGS AS
SELECT
    g.city,
    g.city_normalized,
    g.country,
    g.record_date,
    g.avg_temperature_celsius,
    g.avg_apparent_temp_celsius,
    g.avg_relative_humidity_pct,
    g.avg_wind_speed_kmh,
    g.total_precipitation_mm,
    g.dominant_weather_code,
    g.dominant_wind_category,
    g.observation_count
FROM WEATHER_GOLD g
INNER JOIN (
    SELECT city_normalized, MAX(record_date) AS max_date
    FROM   WEATHER_GOLD
    GROUP  BY city_normalized
) latest
ON  g.city_normalized = latest.city_normalized
AND g.record_date     = latest.max_date
ORDER BY g.city;

-- ── View 4: 7-day rolling averages — trend line source ───────────────────────
-- Used for Power BI line charts showing rolling temperature and humidity trends.
CREATE OR REPLACE VIEW V_7DAY_ROLLING_AVG AS
SELECT
    city,
    city_normalized,
    record_date,
    avg_temperature_celsius,
    ROUND(
        AVG(avg_temperature_celsius) OVER (
            PARTITION BY city_normalized
            ORDER BY     record_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ), 2
    ) AS rolling_7d_avg_temp_celsius,
    avg_relative_humidity_pct,
    ROUND(
        AVG(avg_relative_humidity_pct) OVER (
            PARTITION BY city_normalized
            ORDER BY     record_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ), 2
    ) AS rolling_7d_avg_humidity_pct,
    avg_wind_speed_kmh,
    ROUND(
        AVG(avg_wind_speed_kmh) OVER (
            PARTITION BY city_normalized
            ORDER BY     record_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ), 2
    ) AS rolling_7d_avg_wind_kmh
FROM WEATHER_GOLD
ORDER BY city, record_date;

-- ── View 5: Temperature anomaly — deviation from city baseline ───────────────
-- Highlights days that are unusually hot or cold relative to that city's
-- historical average. Useful for anomaly detection cards in Power BI.
CREATE OR REPLACE VIEW V_TEMPERATURE_ANOMALY AS
SELECT
    city,
    city_normalized,
    record_date,
    avg_temperature_celsius,
    ROUND(AVG(avg_temperature_celsius) OVER (PARTITION BY city_normalized), 2)
        AS city_baseline_temp_celsius,
    ROUND(
        avg_temperature_celsius
        - AVG(avg_temperature_celsius) OVER (PARTITION BY city_normalized),
        2
    ) AS temp_anomaly_celsius,
    CASE
        WHEN avg_temperature_celsius
             - AVG(avg_temperature_celsius) OVER (PARTITION BY city_normalized) >= 3
        THEN 'Above Normal'
        WHEN avg_temperature_celsius
             - AVG(avg_temperature_celsius) OVER (PARTITION BY city_normalized) <= -3
        THEN 'Below Normal'
        ELSE 'Normal'
    END AS anomaly_category
FROM WEATHER_GOLD
ORDER BY city, record_date;

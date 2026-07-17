"""
One-time script to force-reload WEATHER_GOLD from Azure.
Bypasses Snowflake load history with FORCE=TRUE.
Run: py -3.11 scripts/_fix_gold_load.py
"""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import snowflake.connector
from config.settings import settings

conn = snowflake.connector.connect(**settings.snowflake_connection_params())
cur = conn.cursor()

print("Truncating WEATHER_GOLD...")
cur.execute("TRUNCATE TABLE WEATHER_GOLD")

print("Running COPY INTO with FORCE=TRUE and ON_ERROR=CONTINUE...")
copy_sql = """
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
ON_ERROR = CONTINUE
FORCE = TRUE
PURGE = FALSE
"""
cur.execute(copy_sql)
rows = cur.fetchall()
print(f"\nCOPY INTO result ({len(rows)} file(s) processed):")
for r in rows:
    print(f"  file={r[0]}  status={r[1]}  rows_parsed={r[2]}  rows_loaded={r[3]}")
    if r[1] != 'LOADED':
        print(f"  ERROR: {r[7]}")

conn.commit()

cur.execute("SELECT COUNT(*) FROM WEATHER_GOLD")
count = cur.fetchone()[0]
print(f"\nWEATHER_GOLD row count: {count}")

cur.close()
conn.close()

if count > 0:
    print("\nSUCCESS — WEATHER_GOLD loaded!")
else:
    print("\nFAILED — 0 rows loaded. The parquet file may still be corrupted.")
    print("Run: py -3.11 -m spark.transform_weather")
    print("Then re-run this script.")

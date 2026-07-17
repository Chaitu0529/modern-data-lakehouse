"""
spark/clean_data.py
--------------------
Builds Bronze, Silver, and Gold DataFrames from raw Open-Meteo JSON.

Medallion layer responsibilities
---------------------------------
Bronze  — Schema enforcement only. Every raw field is cast to the
          correct Spark type. No business logic. The bronze layer is
          an immutable record of what we received.

Silver  — Data quality layer. Removes nulls, deduplicates, parses the
          ISO-8601 timestamp into a proper TimestampType (UTC), extracts
          date and hour partitions, normalises string fields, and adds
          four derived columns:
            • wind_category    : Beaufort-scale category (Calm/Breeze/…/Storm)
            • heat_index_celsius: Apparent temperature using the simplified
                                  Heat Index formula (valid when temp ≥ 27°C)
            • is_daytime       : Boolean — observation hour between 06:00–18:59
            • ingestion_date   : DATE extracted from ingested_at (pipeline audit)

Gold    — Analytics layer. One row per city per date. Aggregates:
            avg/max/min temperature, stddev temperature, avg humidity,
            avg wind speed, total precipitation, dominant weather code,
            observation count. Ready for Snowflake COPY INTO and Power BI.

Field mapping (Open-Meteo → Spark columns)
-------------------------------------------
Raw field                  Bronze column              Silver column
-------------------------  -------------------------  -------------------------
city                       city (string)              city
city_normalized            city_normalized (string)   city_normalized
country                    country (string)           country
country_code               country_code (string)      country_code
latitude                   latitude (double)          latitude
longitude                  longitude (double)         longitude
timezone                   timezone (string)          timezone
timestamp                  obs_timestamp (string)     obs_timestamp (timestamp)
ingested_at                ingested_at (string)       ingested_at (timestamp)
temperature_celsius        temperature_celsius (dbl)  temperature_celsius
apparent_temperature_…     apparent_temp_celsius(dbl) apparent_temp_celsius
relative_humidity_pct      relative_humidity_pct(int) relative_humidity_pct
precipitation_mm           precipitation_mm (double)  precipitation_mm
weather_code               weather_code (int)         weather_code
cloud_cover_pct            cloud_cover_pct (int)      cloud_cover_pct
pressure_msl_hpa           pressure_msl_hpa (double)  pressure_msl_hpa
surface_pressure_hpa       surface_pressure_hpa(dbl)  surface_pressure_hpa
wind_speed_kmh             wind_speed_kmh (double)    wind_speed_kmh
wind_direction_deg         wind_direction_deg (int)   wind_direction_deg
"""

import json
import logging
from pathlib import Path
from typing import Iterable, List, Union

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from spark.spark_config import create_spark_session

logger = logging.getLogger(__name__)

# ── Bronze schema ─────────────────────────────────────────────────────────────
# Explicit schema prevents Spark from inferring wrong types from small samples
# (e.g. inferring weather_code as LongType instead of IntegerType).

BRONZE_SCHEMA = StructType([
    StructField("city",                      StringType(),  True),
    StructField("city_normalized",           StringType(),  True),
    StructField("country",                   StringType(),  True),
    StructField("country_code",              StringType(),  True),
    StructField("latitude",                  DoubleType(),  True),
    StructField("longitude",                 DoubleType(),  True),
    StructField("timezone",                  StringType(),  True),
    StructField("timestamp",                 StringType(),  True),   # raw ISO string
    StructField("ingested_at",               StringType(),  True),   # raw ISO string
    StructField("temperature_celsius",       DoubleType(),  True),
    StructField("apparent_temperature_celsius", DoubleType(), True),
    StructField("relative_humidity_pct",     IntegerType(), True),
    StructField("precipitation_mm",          DoubleType(),  True),
    StructField("weather_code",              IntegerType(), True),
    StructField("cloud_cover_pct",           IntegerType(), True),
    StructField("pressure_msl_hpa",          DoubleType(),  True),
    StructField("surface_pressure_hpa",      DoubleType(),  True),
    StructField("wind_speed_kmh",            DoubleType(),  True),
    StructField("wind_direction_deg",        IntegerType(), True),
])

# Columns that MUST be non-null for a record to be valid
REQUIRED_COLUMNS: List[str] = [
    "city",
    "temperature_celsius",
    "relative_humidity_pct",
    "wind_speed_kmh",
    "obs_timestamp",
]


# ── Bronze layer ──────────────────────────────────────────────────────────────

def build_bronze_dataframe(
    paths: Iterable[Union[str, Path]],
    spark: SparkSession = None,
) -> DataFrame:
    """
    Load raw Open-Meteo JSON files into a typed Bronze DataFrame.

    Each JSON file represents one city at one point in time.
    The bronze layer enforces schema without applying any business logic —
    it is a faithful typed representation of the raw payload.

    Parameters
    ----------
    paths : Iterable[str | Path]
        Paths to individual raw JSON files.
    spark : SparkSession, optional
        Active session. Created if not provided.

    Returns
    -------
    DataFrame
        Bronze DataFrame with BRONZE_SCHEMA columns.
        Returns an empty DataFrame with the schema if no valid files found.
    """
    if spark is None:
        spark = create_spark_session()

    records = []
    skipped = 0

    for raw_path in paths:
        path = Path(raw_path)
        if not path.exists():
            logger.warning("File not found, skipping: %s", path)
            skipped += 1
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            # Rename 'timestamp' key to 'obs_timestamp' for clarity in Spark
            # ('timestamp' is a reserved word in some SQL dialects)
            payload["obs_timestamp"] = payload.pop("timestamp", None)
            records.append(payload)
        except (json.JSONDecodeError, OSError) as exc:
            logger.error("Failed to read %s: %s", path, exc)
            skipped += 1

    if skipped:
        logger.warning("Skipped %d file(s) due to errors or missing files", skipped)

    # Rebuild schema with obs_timestamp replacing timestamp
    bronze_schema = StructType([
        f if f.name != "timestamp" else StructField("obs_timestamp", StringType(), True)
        for f in BRONZE_SCHEMA.fields
    ])

    if not records:
        logger.warning("No valid records loaded — returning empty Bronze DataFrame")
        return spark.createDataFrame([], schema=bronze_schema)

    # Create DataFrame and explicitly cast every column to its declared type.
    # This prevents schema drift if a future API response changes a value type.
    raw_df = spark.createDataFrame(records, schema=bronze_schema)

    bronze_df = raw_df.select(
        F.col("city").cast(StringType()),
        F.col("city_normalized").cast(StringType()),
        F.col("country").cast(StringType()),
        F.col("country_code").cast(StringType()),
        F.col("latitude").cast(DoubleType()),
        F.col("longitude").cast(DoubleType()),
        F.col("timezone").cast(StringType()),
        F.col("obs_timestamp").cast(StringType()),
        F.col("ingested_at").cast(StringType()),
        F.col("temperature_celsius").cast(DoubleType()),
        F.col("apparent_temperature_celsius").cast(DoubleType()),
        F.col("relative_humidity_pct").cast(IntegerType()),
        F.col("precipitation_mm").cast(DoubleType()),
        F.col("weather_code").cast(IntegerType()),
        F.col("cloud_cover_pct").cast(IntegerType()),
        F.col("pressure_msl_hpa").cast(DoubleType()),
        F.col("surface_pressure_hpa").cast(DoubleType()),
        F.col("wind_speed_kmh").cast(DoubleType()),
        F.col("wind_direction_deg").cast(IntegerType()),
    )

    logger.info("Bronze: %d records parsed from %d file(s)", len(records), len(records))
    return bronze_df


# ── Silver layer ──────────────────────────────────────────────────────────────

def build_silver_dataframe(bronze_df: DataFrame) -> DataFrame:
    """
    Transform Bronze → Silver: clean, type-convert, deduplicate, enrich.

    Transformations applied
    -----------------------
    1. Parse obs_timestamp (ISO-8601 string) → TimestampType in UTC.
       Open-Meteo returns local time without timezone suffix; we treat
       it as local civil time and store the UTC representation.

    2. Parse ingested_at (ISO-8601 with offset) → TimestampType in UTC.

    3. Extract record_date (DateType) and observation_hour (IntegerType)
       from the parsed timestamp.

    4. Extract ingestion_date (DateType) from ingested_at for partitioning.

    5. Normalise string fields: city and country to trimmed title-case,
       city_normalized to lower-case.

    6. Drop null values in required columns (city, temperature_celsius,
       relative_humidity_pct, wind_speed_kmh, obs_timestamp).

    7. Deduplicate on (city_normalized, record_date, temperature_celsius)
       to remove duplicate ingestions of the same observation.

    8. Add derived columns:
       • wind_category (string) — Beaufort-scale description
       • heat_index_celsius (double) — simplified formula; null when temp < 27°C
       • is_daytime (boolean) — hour between 06 and 18 inclusive
       • ingestion_date (date) — for Parquet partitioning in the processed layer

    Parameters
    ----------
    bronze_df : DataFrame
        Output of build_bronze_dataframe().

    Returns
    -------
    DataFrame
        Cleaned, enriched Silver DataFrame.
    """
    # ── Step 1: Parse timestamps ──────────────────────────────────────────────
    # obs_timestamp format from Open-Meteo: "2026-07-06T09:30" (no tz suffix)
    # to_timestamp parses this as a naive datetime; Spark's session tz (UTC)
    # is applied automatically, making it a true UTC instant.
    silver_df = bronze_df.withColumn(
        "obs_timestamp",
        F.to_timestamp(F.col("obs_timestamp"), "yyyy-MM-dd'T'HH:mm"),
    ).withColumn(
        "ingested_at",
        F.to_timestamp(F.col("ingested_at")),
    )

    # ── Step 2: Extract date and hour partitions ──────────────────────────────
    silver_df = (
        silver_df
        .withColumn("record_date",       F.to_date(F.col("obs_timestamp")))
        .withColumn("observation_hour",  F.hour(F.col("obs_timestamp")))
        .withColumn("ingestion_date",    F.to_date(F.col("ingested_at")))
    )

    # ── Step 3: Normalise string fields ──────────────────────────────────────
    silver_df = (
        silver_df
        .withColumn("city",            F.initcap(F.trim(F.col("city"))))
        .withColumn("city_normalized", F.lower(F.trim(F.col("city_normalized"))))
        .withColumn("country",         F.initcap(F.trim(F.col("country"))))
        .withColumn("country_code",    F.upper(F.trim(F.col("country_code"))))
        .withColumn("timezone",        F.trim(F.col("timezone")))
    )

    # ── Step 4: Drop nulls in required columns ────────────────────────────────
    # Note: avoid calling df.count() twice (before + after) — each triggers a
    # full Spark job. We apply the filter and log only at DEBUG level so the
    # caller can opt in without paying the cost on every pipeline run.
    silver_df = silver_df.dropna(subset=[
        "city",
        "temperature_celsius",
        "relative_humidity_pct",
        "wind_speed_kmh",
        "obs_timestamp",
    ])
    logger.debug("Silver: null-required-columns filter applied")

    # ── Step 5: Deduplicate ───────────────────────────────────────────────────
    silver_df = silver_df.dropDuplicates([
        "city_normalized",
        "record_date",
        "temperature_celsius",
    ])
    logger.debug("Silver: deduplication applied on (city_normalized, record_date, temperature_celsius)")

    # ── Step 6: Derived columns ───────────────────────────────────────────────

    # Wind category (Beaufort scale, adapted for km/h)
    # Calm: <2, Light Air: 2-11, Breeze: 12-28, Fresh Breeze: 29-49,
    # Strong Wind: 50-61, Storm: 62-74, Hurricane: >74
    silver_df = silver_df.withColumn(
        "wind_category",
        F.when(F.col("wind_speed_kmh") < 2,   F.lit("Calm"))
         .when(F.col("wind_speed_kmh") < 12,  F.lit("Light Air"))
         .when(F.col("wind_speed_kmh") < 29,  F.lit("Breeze"))
         .when(F.col("wind_speed_kmh") < 50,  F.lit("Fresh Breeze"))
         .when(F.col("wind_speed_kmh") < 62,  F.lit("Strong Wind"))
         .when(F.col("wind_speed_kmh") < 75,  F.lit("Storm"))
         .otherwise(F.lit("Hurricane")),
    )

    # Heat index (NWS Rothfusz regression equation)
    # Formula inputs: Fahrenheit temperature, relative humidity percentage (0-100).
    # We convert °C → °F, apply the equation, convert result back to °C.
    # Returns null when temperature < 27°C (formula not meaningful below that).
    # Reference: https://www.wpc.ncep.noaa.gov/html/heatindex_equation.shtml
    silver_df = silver_df.withColumn(
        "heat_index_celsius",
        F.when(
            F.col("temperature_celsius") >= 27.0,
            F.round(
                (
                    F.lit(-42.379)
                    + F.lit(2.04901523) * (F.col("temperature_celsius") * 1.8 + 32)
                    + F.lit(10.14333127) * F.col("relative_humidity_pct").cast(DoubleType())
                    - F.lit(0.22475541) * (F.col("temperature_celsius") * 1.8 + 32) * F.col("relative_humidity_pct").cast(DoubleType())
                    - F.lit(0.00683783) * (F.col("temperature_celsius") * 1.8 + 32) * (F.col("temperature_celsius") * 1.8 + 32)
                    - F.lit(0.05481717) * F.col("relative_humidity_pct").cast(DoubleType()) * F.col("relative_humidity_pct").cast(DoubleType())
                    + F.lit(0.00122874) * (F.col("temperature_celsius") * 1.8 + 32) * (F.col("temperature_celsius") * 1.8 + 32) * F.col("relative_humidity_pct").cast(DoubleType())
                    + F.lit(0.00085282) * (F.col("temperature_celsius") * 1.8 + 32) * F.col("relative_humidity_pct").cast(DoubleType()) * F.col("relative_humidity_pct").cast(DoubleType())
                    - F.lit(0.00000199) * (F.col("temperature_celsius") * 1.8 + 32) * (F.col("temperature_celsius") * 1.8 + 32) * F.col("relative_humidity_pct").cast(DoubleType()) * F.col("relative_humidity_pct").cast(DoubleType())
                    - F.lit(32.0)
                ) * F.lit(5.0 / 9.0),
                2,
            )
        ).otherwise(F.lit(None).cast(DoubleType())),
    )

    # Is daytime: observation hour between 06:00 and 18:59 inclusive
    silver_df = silver_df.withColumn(
        "is_daytime",
        (F.col("observation_hour") >= 6) & (F.col("observation_hour") <= 18),
    )

    logger.debug("Silver: enrichment complete (wind_category, heat_index_celsius, is_daytime)")
    return silver_df


# ── Gold layer ────────────────────────────────────────────────────────────────

def build_gold_dataframe(silver_df: DataFrame) -> DataFrame:
    """
    Transform Silver → Gold: daily city-level aggregates.

    Produces one row per (city_normalized, record_date). These are the
    metrics consumed by Snowflake views and Power BI dashboards.

    Aggregations
    ------------
    avg_temperature_celsius  : mean temperature for the day
    max_temperature_celsius  : highest observed temperature
    min_temperature_celsius  : lowest observed temperature
    stddev_temperature       : standard deviation of temperature observations
    avg_apparent_temp        : mean apparent (feels-like) temperature
    avg_relative_humidity    : mean relative humidity percentage
    avg_wind_speed_kmh       : mean wind speed
    max_wind_speed_kmh       : peak wind speed
    total_precipitation_mm   : sum of all precipitation readings
    avg_cloud_cover_pct      : mean cloud coverage percentage
    avg_pressure_msl_hpa     : mean atmospheric pressure
    dominant_weather_code    : most frequent weather code for the day
    dominant_wind_category   : most frequent Beaufort category
    observation_count        : number of observations aggregated

    Parameters
    ----------
    silver_df : DataFrame
        Output of build_silver_dataframe().

    Returns
    -------
    DataFrame
        Gold DataFrame ordered by record_date, city.
    """
    # ── Core aggregations ─────────────────────────────────────────────────────
    gold_df = (
        silver_df
        .groupBy("city", "city_normalized", "country", "country_code", "record_date")
        .agg(
            F.round(F.avg("temperature_celsius"),       2).alias("avg_temperature_celsius"),
            F.round(F.max("temperature_celsius"),       2).alias("max_temperature_celsius"),
            F.round(F.min("temperature_celsius"),       2).alias("min_temperature_celsius"),
            F.round(F.stddev("temperature_celsius"),    2).alias("stddev_temperature"),
            F.round(F.avg("apparent_temperature_celsius"), 2).alias("avg_apparent_temp_celsius"),
            F.round(F.avg("relative_humidity_pct"),    2).alias("avg_relative_humidity_pct"),
            F.round(F.avg("wind_speed_kmh"),            2).alias("avg_wind_speed_kmh"),
            F.round(F.max("wind_speed_kmh"),            2).alias("max_wind_speed_kmh"),
            F.round(F.sum("precipitation_mm"),          2).alias("total_precipitation_mm"),
            F.round(F.avg("cloud_cover_pct"),           2).alias("avg_cloud_cover_pct"),
            F.round(F.avg("pressure_msl_hpa"),          2).alias("avg_pressure_msl_hpa"),
            F.count("*").alias("observation_count"),
        )
    )

    # ── Dominant weather code (mode via rank) ─────────────────────────────────
    # Spark has no built-in mode; we use a rank-over-count approach.
    weather_mode = (
        silver_df
        .groupBy("city_normalized", "record_date", "weather_code")
        .agg(F.count("*").alias("code_count"))
    )
    window = (
        __import__("pyspark.sql.window", fromlist=["Window"])
        .Window.partitionBy("city_normalized", "record_date")
        .orderBy(F.desc("code_count"))
    )
    weather_mode = (
        weather_mode
        .withColumn("rank", F.rank().over(window))
        .filter(F.col("rank") == 1)
        .select("city_normalized", "record_date", F.col("weather_code").alias("dominant_weather_code"))
    )

    # ── Dominant wind category ────────────────────────────────────────────────
    wind_mode = (
        silver_df
        .groupBy("city_normalized", "record_date", "wind_category")
        .agg(F.count("*").alias("wind_count"))
    )
    wind_mode = (
        wind_mode
        .withColumn("rank", F.rank().over(
            __import__("pyspark.sql.window", fromlist=["Window"])
            .Window.partitionBy("city_normalized", "record_date")
            .orderBy(F.desc("wind_count"))
        ))
        .filter(F.col("rank") == 1)
        .select("city_normalized", "record_date", F.col("wind_category").alias("dominant_wind_category"))
    )

    # ── Join modes back to aggregates ─────────────────────────────────────────
    gold_df = (
        gold_df
        .join(weather_mode, on=["city_normalized", "record_date"], how="left")
        .join(wind_mode,    on=["city_normalized", "record_date"], how="left")
        .orderBy("record_date", "city")
    )

    logger.debug("Gold: aggregations and mode-joins complete")
    return gold_df

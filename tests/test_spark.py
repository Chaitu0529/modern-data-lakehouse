"""
tests/test_spark.py
--------------------
Unit and integration tests for the Spark medallion ETL pipeline.

Performance strategy
--------------------
PySpark on Windows is slow to start (~50s) and each JVM round-trip
(df.count, df.collect) adds latency. To keep the full suite fast:

  1. One session-scoped SparkSession shared across all tests — Spark
     starts once, never restarts between classes.

  2. Collect-once class fixtures — each test class builds its layer
     DataFrames once and caches the collected rows as plain Python lists.
     Individual test methods assert against the cached list without
     touching Spark again. This reduces JVM calls from ~80 down to ~12.

  3. master="local[2]" — 2 threads. local[*] (8 threads on this machine)
     causes executor cleanup race conditions between test classes on Windows.

Coverage
--------
  TestBronzeLayer   — schema, types, empty-file handling, raw values
  TestSilverLayer   — timestamp parsing, derived columns, dedup, null drops
  TestGoldLayer     — aggregations, dominant codes, sort order
  TestRunWeatherETL — file I/O, Parquet output, JSON for API, upload flag
"""

import json
from datetime import date
from pathlib import Path
from typing import Dict, List, Optional
from unittest.mock import patch

import pytest


# ═════════════════════════════════════════════════════════════════════════════
# SparkSession — one per test session, shared across all classes
# ═════════════════════════════════════════════════════════════════════════════

@pytest.fixture(scope="session")
def spark():
    """One SparkSession for the entire test run."""
    from spark.spark_config import create_spark_session, stop_spark_session
    session = create_spark_session(
        app_name="test-weather-etl",
        master="local[2]",   # 2 threads — avoids Windows executor race
        log_level="ERROR",
    )
    yield session
    stop_spark_session(session)


# ═════════════════════════════════════════════════════════════════════════════
# Raw JSON helpers
# ═════════════════════════════════════════════════════════════════════════════

def _make_raw_record(
    city: str = "London",
    city_normalized: str = "london",
    country: str = "United Kingdom",
    country_code: str = "GB",
    latitude: float = 51.5085,
    longitude: float = -0.1257,
    timezone: str = "Europe/London",
    timestamp: str = "2024-07-01T12:00",
    ingested_at: str = "2024-07-01T12:05:00+00:00",
    temperature_celsius: Optional[float] = 22.5,
    apparent_temperature_celsius: float = 21.0,
    relative_humidity_pct: int = 58,
    precipitation_mm: float = 0.0,
    weather_code: int = 0,
    cloud_cover_pct: int = 10,
    pressure_msl_hpa: float = 1013.2,
    surface_pressure_hpa: float = 1012.5,
    wind_speed_kmh: float = 15.0,
    wind_direction_deg: int = 270,
) -> dict:
    return {
        "city": city,
        "city_normalized": city_normalized,
        "country": country,
        "country_code": country_code,
        "latitude": latitude,
        "longitude": longitude,
        "timezone": timezone,
        "timestamp": timestamp,
        "ingested_at": ingested_at,
        "temperature_celsius": temperature_celsius,
        "apparent_temperature_celsius": apparent_temperature_celsius,
        "relative_humidity_pct": relative_humidity_pct,
        "precipitation_mm": precipitation_mm,
        "weather_code": weather_code,
        "cloud_cover_pct": cloud_cover_pct,
        "pressure_msl_hpa": pressure_msl_hpa,
        "surface_pressure_hpa": surface_pressure_hpa,
        "wind_speed_kmh": wind_speed_kmh,
        "wind_direction_deg": wind_direction_deg,
    }


def _write_record(tmp_path: Path, filename: str, record: dict) -> Path:
    p = tmp_path / filename
    p.write_text(json.dumps(record), encoding="utf-8")
    return p


FIVE_CITIES = [
    ("London",   "london",   "United Kingdom", "GB", 51.50, -0.12, "Europe/London",    "2024-07-01T12:00", 22.5, 58, 0.0, 0,  10, 1013.2, 1012.5, 15.0, 270),
    ("Paris",    "paris",    "France",         "FR", 48.85,  2.35, "Europe/Paris",     "2024-07-01T13:00", 25.0, 50, 0.0, 0,   5, 1010.0, 1009.0, 10.0, 180),
    ("New York", "new_york", "United States",  "US", 40.71, -74.0, "America/New_York", "2024-07-01T07:00", 20.0, 70, 0.5, 61, 40, 1008.0, 1007.0,  8.0,  90),
    ("Tokyo",    "tokyo",    "Japan",          "JP", 35.68, 139.7, "Asia/Tokyo",       "2024-07-01T21:00", 30.0, 80, 2.0,  3, 70, 1005.0, 1004.0, 20.0,  45),
    ("Mumbai",   "mumbai",   "India",          "IN", 19.07,  72.9, "Asia/Kolkata",     "2024-07-01T17:30", 28.0, 90, 5.0, 95, 80, 1002.0, 1001.0, 35.0, 200),
]


@pytest.fixture(scope="session")
def five_city_files(tmp_path_factory) -> List[Path]:
    """Five raw JSON files written once and reused across test classes."""
    d = tmp_path_factory.mktemp("raw")
    paths = []
    for c in FIVE_CITIES:
        rec = _make_raw_record(
            city=c[0], city_normalized=c[1], country=c[2], country_code=c[3],
            latitude=c[4], longitude=c[5], timezone=c[6], timestamp=c[7],
            temperature_celsius=c[8], relative_humidity_pct=c[9],
            precipitation_mm=c[10], weather_code=c[11], cloud_cover_pct=c[12],
            pressure_msl_hpa=c[13], surface_pressure_hpa=c[14],
            wind_speed_kmh=c[15], wind_direction_deg=c[16],
        )
        paths.append(_write_record(d, f"{c[1]}_20240701T120000Z.json", rec))
    return paths


@pytest.fixture(scope="session")
def single_file(tmp_path_factory) -> Path:
    """One raw JSON file (London) written once and reused."""
    d = tmp_path_factory.mktemp("single")
    return _write_record(d, "london_20240701T120000Z.json", _make_raw_record())


# ═════════════════════════════════════════════════════════════════════════════
# Collect-once layer data — shared across entire test session
# ═════════════════════════════════════════════════════════════════════════════

@pytest.fixture(scope="session")
def bronze_rows_single(spark, single_file) -> List[Dict]:
    from spark.clean_data import build_bronze_dataframe
    return build_bronze_dataframe([single_file], spark=spark).collect()


@pytest.fixture(scope="session")
def bronze_rows_five(spark, five_city_files) -> List[Dict]:
    from spark.clean_data import build_bronze_dataframe
    return build_bronze_dataframe(five_city_files, spark=spark).collect()


@pytest.fixture(scope="session")
def bronze_schema_single(spark, single_file):
    from spark.clean_data import build_bronze_dataframe
    return build_bronze_dataframe([single_file], spark=spark).schema


@pytest.fixture(scope="session")
def silver_rows_single(spark, single_file) -> List[Dict]:
    from spark.clean_data import build_bronze_dataframe, build_silver_dataframe
    b = build_bronze_dataframe([single_file], spark=spark)
    return build_silver_dataframe(b).collect()


@pytest.fixture(scope="session")
def silver_schema_single(spark, single_file):
    from spark.clean_data import build_bronze_dataframe, build_silver_dataframe
    b = build_bronze_dataframe([single_file], spark=spark)
    return build_silver_dataframe(b).schema


@pytest.fixture(scope="session")
def silver_rows_five(spark, five_city_files) -> List[Dict]:
    from spark.clean_data import build_bronze_dataframe, build_silver_dataframe
    b = build_bronze_dataframe(five_city_files, spark=spark)
    return build_silver_dataframe(b).collect()


@pytest.fixture(scope="session")
def gold_rows_five(spark, five_city_files) -> List[Dict]:
    from spark.clean_data import (
        build_bronze_dataframe, build_silver_dataframe, build_gold_dataframe,
    )
    b = build_bronze_dataframe(five_city_files, spark=spark)
    s = build_silver_dataframe(b)
    return build_gold_dataframe(s).collect()


@pytest.fixture(scope="session")
def gold_schema_five(spark, five_city_files):
    from spark.clean_data import (
        build_bronze_dataframe, build_silver_dataframe, build_gold_dataframe,
    )
    b = build_bronze_dataframe(five_city_files, spark=spark)
    s = build_silver_dataframe(b)
    return build_gold_dataframe(s).schema


# ═════════════════════════════════════════════════════════════════════════════
# Bronze tests — schema, types, values (no new Spark actions)
# ═════════════════════════════════════════════════════════════════════════════

class TestBronzeLayer:

    def test_row_count_single_file(self, bronze_rows_single):
        assert len(bronze_rows_single) == 1

    def test_row_count_five_files(self, bronze_rows_five):
        assert len(bronze_rows_five) == 5

    def test_schema_has_all_required_columns(self, bronze_schema_single):
        cols = {f.name for f in bronze_schema_single.fields}
        required = {
            "city", "city_normalized", "country", "country_code",
            "latitude", "longitude", "timezone", "obs_timestamp", "ingested_at",
            "temperature_celsius", "apparent_temperature_celsius",
            "relative_humidity_pct", "precipitation_mm", "weather_code",
            "cloud_cover_pct", "pressure_msl_hpa", "surface_pressure_hpa",
            "wind_speed_kmh", "wind_direction_deg",
        }
        assert required.issubset(cols)

    def test_city_is_string_type(self, bronze_schema_single):
        types = {f.name: f.dataType.simpleString() for f in bronze_schema_single.fields}
        assert types["city"] == "string"

    def test_temperature_is_double_type(self, bronze_schema_single):
        types = {f.name: f.dataType.simpleString() for f in bronze_schema_single.fields}
        assert types["temperature_celsius"] == "double"

    def test_humidity_is_int_type(self, bronze_schema_single):
        types = {f.name: f.dataType.simpleString() for f in bronze_schema_single.fields}
        assert types["relative_humidity_pct"] == "int"

    def test_weather_code_is_int_type(self, bronze_schema_single):
        types = {f.name: f.dataType.simpleString() for f in bronze_schema_single.fields}
        assert types["weather_code"] == "int"

    def test_obs_timestamp_is_string_in_bronze(self, bronze_schema_single):
        types = {f.name: f.dataType.simpleString() for f in bronze_schema_single.fields}
        assert types["obs_timestamp"] == "string"

    def test_values_city(self, bronze_rows_single):
        assert bronze_rows_single[0]["city"] == "London"

    def test_values_temperature(self, bronze_rows_single):
        assert bronze_rows_single[0]["temperature_celsius"] == 22.5

    def test_values_humidity(self, bronze_rows_single):
        assert bronze_rows_single[0]["relative_humidity_pct"] == 58

    def test_values_wind_speed(self, bronze_rows_single):
        assert bronze_rows_single[0]["wind_speed_kmh"] == 15.0

    def test_empty_files_returns_zero_rows(self, spark):
        from spark.clean_data import build_bronze_dataframe
        df = build_bronze_dataframe([], spark=spark)
        assert df.count() == 0

    def test_skips_missing_file(self, spark, single_file, tmp_path):
        from spark.clean_data import build_bronze_dataframe
        missing = tmp_path / "ghost.json"
        df = build_bronze_dataframe([single_file, missing], spark=spark)
        assert df.count() == 1


# ═════════════════════════════════════════════════════════════════════════════
# Silver tests — all assertions against cached rows
# ═════════════════════════════════════════════════════════════════════════════

class TestSilverLayer:

    def test_row_count_preserved_clean_data(self, silver_rows_five):
        assert len(silver_rows_five) == 5

    def test_obs_timestamp_is_timestamp_type(self, silver_schema_single):
        types = {f.name: f.dataType.simpleString() for f in silver_schema_single.fields}
        assert types["obs_timestamp"] == "timestamp"

    def test_ingested_at_is_timestamp_type(self, silver_schema_single):
        types = {f.name: f.dataType.simpleString() for f in silver_schema_single.fields}
        assert types["ingested_at"] == "timestamp"

    def test_record_date_column_exists(self, silver_rows_single):
        assert silver_rows_single[0]["record_date"] == date(2024, 7, 1)

    def test_observation_hour_is_12_for_noon(self, silver_rows_single):
        assert silver_rows_single[0]["observation_hour"] == 12

    def test_ingestion_date_extracted(self, silver_rows_single):
        assert silver_rows_single[0]["ingestion_date"] == date(2024, 7, 1)

    def test_city_normalized_is_lowercase(self, silver_rows_single):
        assert silver_rows_single[0]["city_normalized"] == "london"

    def test_country_code_is_uppercase(self, silver_rows_single):
        assert silver_rows_single[0]["country_code"] == "GB"

    def test_wind_category_column_present(self, silver_rows_single):
        assert "wind_category" in silver_rows_single[0].asDict()

    def test_heat_index_column_present(self, silver_rows_single):
        assert "heat_index_celsius" in silver_rows_single[0].asDict()

    def test_is_daytime_column_present(self, silver_rows_single):
        assert "is_daytime" in silver_rows_single[0].asDict()

    def test_is_daytime_true_at_noon(self, silver_rows_single):
        assert silver_rows_single[0]["is_daytime"] is True

    def test_wind_category_breeze_at_15kmh(self, silver_rows_single):
        # 15.0 km/h falls in Breeze range (12–28)
        assert silver_rows_single[0]["wind_category"] == "Breeze"

    def test_heat_index_null_below_27c(self, silver_rows_single):
        # London fixture has 22.5°C — below threshold
        assert silver_rows_single[0]["heat_index_celsius"] is None

    # ── Tests requiring their own Spark action (isolated records) ─────────────

    def test_wind_category_calm(self, spark, tmp_path):
        from spark.clean_data import build_bronze_dataframe, build_silver_dataframe
        p = _write_record(tmp_path, "calm.json", _make_raw_record(wind_speed_kmh=0.5))
        b = build_bronze_dataframe([p], spark=spark)
        row = build_silver_dataframe(b).collect()[0]
        assert row["wind_category"] == "Calm"

    def test_wind_category_storm(self, spark, tmp_path):
        from spark.clean_data import build_bronze_dataframe, build_silver_dataframe
        p = _write_record(tmp_path, "storm.json", _make_raw_record(wind_speed_kmh=65.0))
        b = build_bronze_dataframe([p], spark=spark)
        row = build_silver_dataframe(b).collect()[0]
        assert row["wind_category"] == "Storm"

    def test_heat_index_computed_above_27c(self, spark, tmp_path):
        from spark.clean_data import build_bronze_dataframe, build_silver_dataframe
        # Use unique city + timestamp so dedup doesn't merge with session fixtures
        p = _write_record(tmp_path, "hot.json",
                          _make_raw_record(city="HotCity", city_normalized="hotcity",
                                           timestamp="2024-07-02T14:00",
                                           temperature_celsius=30.0, relative_humidity_pct=80))
        b = build_bronze_dataframe([p], spark=spark)
        row = build_silver_dataframe(b).collect()[0]
        assert row["heat_index_celsius"] is not None
        assert row["heat_index_celsius"] > 30.0

    def test_is_daytime_false_at_2am(self, spark, tmp_path):
        from spark.clean_data import build_bronze_dataframe, build_silver_dataframe
        p = _write_record(tmp_path, "night.json",
                          _make_raw_record(timestamp="2024-07-01T02:00"))
        b = build_bronze_dataframe([p], spark=spark)
        row = build_silver_dataframe(b).collect()[0]
        assert row["is_daytime"] is False

    def test_duplicates_removed(self, spark, tmp_path):
        from spark.clean_data import build_bronze_dataframe, build_silver_dataframe
        rec = _make_raw_record()
        p1 = _write_record(tmp_path, "d1.json", rec)
        p2 = _write_record(tmp_path, "d2.json", rec)
        b = build_bronze_dataframe([p1, p2], spark=spark)
        assert build_silver_dataframe(b).count() == 1

    def test_null_temperature_row_dropped(self, spark, tmp_path):
        from spark.clean_data import build_bronze_dataframe, build_silver_dataframe
        good = _write_record(tmp_path, "g.json", _make_raw_record())
        bad  = _write_record(tmp_path, "b.json",
                             _make_raw_record(city="BadCity", temperature_celsius=None))
        b = build_bronze_dataframe([good, bad], spark=spark)
        cities = [r["city"] for r in build_silver_dataframe(b).collect()]
        assert "London" in cities
        assert "BadCity" not in cities


# ═════════════════════════════════════════════════════════════════════════════
# Gold tests — all assertions against cached rows
# ═════════════════════════════════════════════════════════════════════════════

class TestGoldLayer:

    def test_one_row_per_city_per_date(self, gold_rows_five):
        assert len(gold_rows_five) == 5

    def test_required_columns_present(self, gold_schema_five):
        cols = {f.name for f in gold_schema_five.fields}
        required = {
            "city", "city_normalized", "country", "country_code", "record_date",
            "avg_temperature_celsius", "max_temperature_celsius", "min_temperature_celsius",
            "stddev_temperature", "avg_apparent_temp_celsius",
            "avg_relative_humidity_pct", "avg_wind_speed_kmh", "max_wind_speed_kmh",
            "total_precipitation_mm", "avg_cloud_cover_pct", "avg_pressure_msl_hpa",
            "observation_count", "dominant_weather_code", "dominant_wind_category",
        }
        assert required.issubset(cols)

    def test_london_avg_temperature(self, gold_rows_five):
        london = next(r for r in gold_rows_five if r["city_normalized"] == "london")
        assert london["avg_temperature_celsius"] == 22.5

    def test_max_equals_min_for_single_observation(self, gold_rows_five):
        for row in gold_rows_five:
            assert row["max_temperature_celsius"] == row["min_temperature_celsius"]

    def test_observation_count_is_one_per_city(self, gold_rows_five):
        for row in gold_rows_five:
            assert row["observation_count"] == 1

    def test_dominant_weather_code_not_null(self, gold_rows_five):
        for row in gold_rows_five:
            assert row["dominant_weather_code"] is not None

    def test_dominant_wind_category_valid(self, gold_rows_five):
        valid = {"Calm", "Light Air", "Breeze", "Fresh Breeze", "Strong Wind", "Storm", "Hurricane"}
        for row in gold_rows_five:
            assert row["dominant_wind_category"] in valid

    def test_sorted_by_city_name(self, gold_rows_five):
        cities = [r["city"] for r in gold_rows_five]
        assert cities == sorted(cities)

    def test_precipitation_summed_correctly(self, spark, tmp_path):
        from spark.clean_data import (
            build_bronze_dataframe, build_silver_dataframe, build_gold_dataframe,
        )
        p1 = _write_record(tmp_path, "r1.json",
                           _make_raw_record(city="Rain", city_normalized="rain",
                                            precipitation_mm=2.5, timestamp="2024-07-01T10:00"))
        p2 = _write_record(tmp_path, "r2.json",
                           _make_raw_record(city="Rain", city_normalized="rain",
                                            precipitation_mm=3.5, timestamp="2024-07-01T10:01",
                                            temperature_celsius=23.0))
        b = build_bronze_dataframe([p1, p2], spark=spark)
        s = build_silver_dataframe(b)
        row = build_gold_dataframe(s).filter("city_normalized = 'rain'").collect()[0]
        assert row["total_precipitation_mm"] == 6.0

    def test_tokyo_high_humidity(self, gold_rows_five):
        tokyo = next(r for r in gold_rows_five if r["city_normalized"] == "tokyo")
        assert tokyo["avg_relative_humidity_pct"] == 80.0

    def test_mumbai_high_wind(self, gold_rows_five):
        mumbai = next(r for r in gold_rows_five if r["city_normalized"] == "mumbai")
        assert mumbai["avg_wind_speed_kmh"] == 35.0


# ═════════════════════════════════════════════════════════════════════════════
# ETL orchestrator tests
# ═════════════════════════════════════════════════════════════════════════════

# ═════════════════════════════════════════════════════════════════════════════
# ETL orchestrator — session-scoped output fixture
# ═════════════════════════════════════════════════════════════════════════════

@pytest.fixture(scope="session")
def etl_result_and_base(spark, five_city_files, tmp_path_factory):
    """Run the full ETL pipeline once; reuse the result across all ETL tests."""
    from spark.transform_weather import run_weather_etl
    base = tmp_path_factory.mktemp("etl")
    result = run_weather_etl(
        input_paths=five_city_files,
        bronze_dir=base / "bronze",
        silver_dir=base / "silver",
        gold_dir=base / "gold",
        spark=spark,
        upload_to_azure=False,
    )
    return result, base


class TestRunWeatherETL:

    def test_etl_succeeds(self, etl_result_and_base):
        result, _ = etl_result_and_base
        assert result.success is True

    def test_bronze_row_count(self, etl_result_and_base):
        result, _ = etl_result_and_base
        assert result.bronze_rows == 5

    def test_silver_row_count(self, etl_result_and_base):
        result, _ = etl_result_and_base
        assert result.silver_rows == 5

    def test_gold_row_count(self, etl_result_and_base):
        result, _ = etl_result_and_base
        assert result.gold_rows == 5

    def test_bronze_parquet_exists(self, etl_result_and_base):
        _, base = etl_result_and_base
        assert (base / "bronze" / "weather_bronze.parquet").exists()

    def test_silver_parquet_exists(self, etl_result_and_base):
        _, base = etl_result_and_base
        assert (base / "silver" / "weather_silver.parquet").exists()

    def test_gold_parquet_exists(self, etl_result_and_base):
        _, base = etl_result_and_base
        assert (base / "gold" / "weather_gold.parquet").exists()

    def test_gold_json_for_api_exists(self, etl_result_and_base):
        _, base = etl_result_and_base
        assert (base / "gold" / "data.json").exists()

    def test_gold_json_row_count(self, etl_result_and_base):
        _, base = etl_result_and_base
        rows = json.loads((base / "gold" / "data.json").read_text())
        assert len(rows) == 5

    def test_gold_json_required_keys(self, etl_result_and_base):
        _, base = etl_result_and_base
        rows = json.loads((base / "gold" / "data.json").read_text())
        required = {
            "city", "city_normalized", "record_date",
            "avg_temperature_celsius", "avg_relative_humidity_pct", "observation_count",
        }
        for row in rows:
            for key in required:
                assert key in row, f"Missing key: {key}"

    def test_result_has_timestamps(self, etl_result_and_base):
        result, _ = etl_result_and_base
        assert result.started_at != ""
        assert result.completed_at != ""

    def test_gold_parquet_readable_by_spark(self, spark, etl_result_and_base):
        _, base = etl_result_and_base
        df = spark.read.parquet(str(base / "gold" / "weather_gold.parquet"))
        assert df.count() == 5
        assert "avg_temperature_celsius" in df.columns

    def test_azure_upload_not_called_when_disabled(self, spark, five_city_files, tmp_path):
        from spark.transform_weather import run_weather_etl
        with patch("spark.transform_weather.upload_directory") as mock_upload:
            run_weather_etl(
                input_paths=five_city_files,
                bronze_dir=tmp_path / "b",
                silver_dir=tmp_path / "s",
                gold_dir=tmp_path / "g",
                spark=spark,
                upload_to_azure=False,
            )
        mock_upload.assert_not_called()

    def test_empty_input_returns_failure(self, spark, tmp_path):
        from spark.transform_weather import run_weather_etl
        result = run_weather_etl(
            input_paths=[],
            bronze_dir=tmp_path / "b",
            silver_dir=tmp_path / "s",
            gold_dir=tmp_path / "g",
            spark=spark,
            upload_to_azure=False,
        )
        assert result.success is False
        assert len(result.errors) > 0

"""
tests/test_integration.py
--------------------------
Integration tests for the end-to-end pipeline.

These tests wire together multiple real modules without mocking:
  • Extract → save JSON → read with Spark → write Parquet → serve via FastAPI

Tests are skipped when external services (Azure, Snowflake) are not configured.
All file I/O uses tmp_path to avoid polluting the project data directory.

Markers
-------
  @pytest.mark.integration    — requires no external services
  @pytest.mark.azure          — requires AZURE_STORAGE_CONNECTION_STRING
  @pytest.mark.snowflake      — requires SNOWFLAKE_ACCOUNT + credentials
"""

import json
from pathlib import Path
from typing import List
from unittest.mock import patch

import pytest


# ── Helpers ───────────────────────────────────────────────────────────────────

def _write_weather_record(path: Path, city: str = "London") -> Path:
    """Write a realistic weather record JSON to *path*."""
    record = {
        "city": city,
        "city_normalized": city.lower().replace(" ", "_"),
        "country": "Test",
        "country_code": "TS",
        "latitude": 51.5,
        "longitude": -0.1,
        "timezone": "UTC",
        "timestamp": "2026-07-09T06:00",
        "ingested_at": "2026-07-09T06:00:00+00:00",
        "temperature_celsius": 20.0,
        "apparent_temperature_celsius": 19.0,
        "relative_humidity_pct": 65,
        "precipitation_mm": 0.0,
        "weather_code": 0,
        "cloud_cover_pct": 20,
        "pressure_msl_hpa": 1013.0,
        "surface_pressure_hpa": 1012.0,
        "wind_speed_kmh": 15.0,
        "wind_direction_deg": 270,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(record), encoding="utf-8")
    return path


# ── Extract → Spark pipeline ──────────────────────────────────────────────────

@pytest.mark.integration
class TestExtractToSpark:
    """Verify that real extract output feeds cleanly into the Spark ETL."""

    def test_extract_output_parseable_by_spark(self, tmp_path):
        """Files written by ingest_weather() must be readable by build_bronze_dataframe."""
        from scripts.extract_weather import WeatherRecord, save_weather_record
        from spark.clean_data import build_bronze_dataframe
        from spark.spark_config import create_spark_session, stop_spark_session

        # Create a synthetic WeatherRecord (matches the real schema)
        record = WeatherRecord(
            city="London",
            city_normalized="london",
            country="UK",
            country_code="GB",
            latitude=51.5,
            longitude=-0.1,
            timezone="Europe/London",
            timestamp="2026-07-09T06:00",
            ingested_at="2026-07-09T06:00:00+00:00",
            temperature_celsius=20.0,
            apparent_temperature_celsius=19.0,
            relative_humidity_pct=65,
            precipitation_mm=0.0,
            weather_code=0,
            cloud_cover_pct=20,
            pressure_msl_hpa=1013.0,
            surface_pressure_hpa=1012.0,
            wind_speed_kmh=15.0,
            wind_direction_deg=270,
        )
        saved_path = save_weather_record(record, tmp_path / "raw")

        spark = create_spark_session("test-integration", master="local[1]", log_level="ERROR")
        try:
            bronze_df = build_bronze_dataframe([saved_path], spark=spark)
            assert bronze_df.count() == 1
            row = bronze_df.collect()[0]
            assert row["city"] == "London"
            assert row["temperature_celsius"] == 20.0
        finally:
            stop_spark_session(spark)

    def test_full_pipeline_extract_to_gold_json(self, tmp_path):
        """End-to-end: save raw JSON → ETL → data.json readable by FastAPI."""
        from spark.transform_weather import run_weather_etl

        # Write 5 raw records
        cities = ["London", "Paris", "Tokyo", "New York", "Mumbai"]
        raw_dir = tmp_path / "raw"
        for i, city in enumerate(cities):
            _write_weather_record(
                raw_dir / f"{city.lower().replace(' ', '_')}_20260709T060000Z.json",
                city=city,
            )

        result = run_weather_etl(
            input_paths=list(raw_dir.glob("*.json")),
            bronze_dir=tmp_path / "bronze",
            silver_dir=tmp_path / "silver",
            gold_dir=tmp_path / "gold",
            upload_to_azure=False,
        )

        assert result.success is True
        assert result.gold_rows == 5

        # Verify data.json
        data_json = tmp_path / "gold" / "data.json"
        assert data_json.exists()
        rows = json.loads(data_json.read_text())
        assert len(rows) == 5
        city_names = {r["city"] for r in rows}
        assert "London" in city_names


# ── FastAPI ← gold JSON ───────────────────────────────────────────────────────

@pytest.mark.integration
class TestFastAPIFromRealGoldJSON:
    """Test FastAPI serving data from a real ETL-produced data.json."""

    def test_summary_endpoint_serves_etl_output(self, tmp_path, monkeypatch):
        from fastapi.testclient import TestClient
        from spark.transform_weather import run_weather_etl
        from api.main import app

        raw_dir = tmp_path / "raw"
        _write_weather_record(raw_dir / "london_20260709T060000Z.json")

        run_weather_etl(
            input_paths=list(raw_dir.glob("*.json")),
            bronze_dir=tmp_path / "bronze",
            silver_dir=tmp_path / "silver",
            gold_dir=tmp_path / "gold",
            upload_to_azure=False,
        )

        monkeypatch.chdir(tmp_path)

        # Remap gold JSON path in router
        import api.routers.weather as router_module
        monkeypatch.setattr(
            router_module, "_GOLD_JSON",
            tmp_path / "gold" / "data.json",
        )

        tc = TestClient(app)
        response = tc.get("/weather/summary")
        assert response.status_code == 200
        assert response.json()[0]["city"] == "London"


# ── Logging ───────────────────────────────────────────────────────────────────

@pytest.mark.integration
class TestLoggingIntegration:
    def test_pipeline_log_created(self, tmp_path, monkeypatch):
        import config.config as cfg
        monkeypatch.setattr(cfg, "LOGS_DIR", tmp_path)

        from scripts.logging_config import configure_logging, get_pipeline_logger
        import logging
        # Reset state for isolated test
        import scripts.logging_config as lc
        lc._configured = False
        lc.PIPELINE_LOG = tmp_path / "pipeline.log"
        lc.ERROR_LOG = tmp_path / "error.log"

        logger = get_pipeline_logger("test.integration")
        logger.info("Integration test message")

        assert (tmp_path / "pipeline.log").exists()

    def test_write_execution_record_appends_json(self, tmp_path, monkeypatch):
        import scripts.logging_config as lc
        lc.EXECUTION_LOG = tmp_path / "execution.log"

        from scripts.logging_config import write_execution_record
        write_execution_record(
            stage="spark_etl",
            status="success",
            elapsed_seconds=12.5,
            details={"bronze_rows": 5, "gold_rows": 5},
        )

        assert (tmp_path / "execution.log").exists()
        line = (tmp_path / "execution.log").read_text().strip()
        record = json.loads(line)
        assert record["stage"] == "spark_etl"
        assert record["status"] == "success"
        assert record["details"]["gold_rows"] == 5

    def test_error_log_captures_errors_only(self, tmp_path, monkeypatch):
        import logging
        import scripts.logging_config as lc
        lc._configured = False
        lc.PIPELINE_LOG = tmp_path / "pipeline.log"
        lc.ERROR_LOG = tmp_path / "error.log"

        from scripts.logging_config import configure_logging
        configure_logging()

        test_logger = logging.getLogger("test.errors")
        test_logger.info("This is info")
        test_logger.error("This is error")

        error_content = (tmp_path / "error.log").read_text()
        assert "This is error" in error_content
        assert "This is info" not in error_content


# ── Azure integration (skipped unless configured) ─────────────────────────────

@pytest.mark.azure
class TestAzureIntegration:
    """
    Live Azure tests — only run when AZURE_STORAGE_CONNECTION_STRING is set.
    Skip with: pytest -m "not azure"
    """

    @pytest.fixture(autouse=True)
    def skip_if_not_configured(self):
        from config.settings import settings
        if not settings.azure_configured:
            pytest.skip("Azure not configured — set AZURE_STORAGE_CONNECTION_STRING in .env")

    def test_upload_and_list_raw_file(self, tmp_path):
        from scripts.upload_to_blob import upload_file, list_blobs
        from config.settings import settings

        test_file = tmp_path / "integration_test_20260709T060000Z.json"
        test_file.write_text(json.dumps({"test": True}), encoding="utf-8")

        result = upload_file(test_file, container=settings.container_raw, blob_prefix="ci-test")
        assert result.success, f"Upload failed: {result.error}"

        blobs = list_blobs(settings.container_raw)
        assert any("integration_test" in b for b in blobs)

    def test_blob_size_verified_after_upload(self, tmp_path):
        from scripts.upload_to_blob import upload_file
        from config.settings import settings

        test_file = tmp_path / "size_check_20260709T060000Z.json"
        test_file.write_text(json.dumps({"verify": "size"}), encoding="utf-8")

        result = upload_file(
            test_file,
            container=settings.container_raw,
            blob_prefix="ci-test",
            verify_checksum=True,
        )
        assert result.success
        assert result.size_bytes == test_file.stat().st_size


# ── Snowflake integration (skipped unless configured) ─────────────────────────

@pytest.mark.snowflake
class TestSnowflakeIntegration:
    """
    Live Snowflake tests — only run when SNOWFLAKE_ACCOUNT is set.
    Skip with: pytest -m "not snowflake"
    """

    @pytest.fixture(autouse=True)
    def skip_if_not_configured(self):
        from config.settings import settings
        if not settings.snowflake_configured:
            pytest.skip("Snowflake not configured — set SNOWFLAKE_* vars in .env")

    def test_connection_succeeds(self):
        from scripts.snowflake_loader import get_connection
        conn = get_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT CURRENT_VERSION()")
        version = cursor.fetchone()[0]
        assert version  # non-empty string
        cursor.close()
        conn.close()

    def test_row_counts_after_load(self):
        from scripts.snowflake_loader import (
            get_connection, get_row_count,
        )
        conn = get_connection()
        cursor = conn.cursor()
        try:
            count = get_row_count(cursor, "WEATHER_GOLD")
            assert count >= 0   # table exists (may be 0 if not loaded yet)
        finally:
            cursor.close()
            conn.close()

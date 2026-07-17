"""
tests/test_airflow_dag.py
--------------------------
Unit tests for the Airflow DAG (Phase 6).

All tests are offline — no Airflow scheduler, no real API calls.
Tests verify:
  • DAG structure (task IDs, dependencies, schedule)
  • Each task callable succeeds with mocked dependencies
  • Failure paths raise RuntimeError (triggers Airflow retry)
  • XCom summaries contain expected keys
"""

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_context(ds="2026-07-09", run_id="manual__2026-07-09"):
    """Build a minimal Airflow task context mock."""
    dag_mock = MagicMock()
    dag_mock.dag_id = "weather_pipeline"
    ti = MagicMock()
    ti.xcom_pull.return_value = {"status": "success"}
    return {
        "ds": ds,
        "run_id": run_id,
        "dag": dag_mock,
        "ti": ti,
    }


# ── DAG structure ──────────────────────────────────────────────────────────────

class TestDAGStructure:
    def test_dag_importable(self):
        from airflow.dags.weather_pipeline import dag
        assert dag is not None

    def test_dag_id(self):
        from airflow.dags.weather_pipeline import dag
        assert dag.dag_id == "weather_pipeline"

    def test_expected_task_ids(self):
        from airflow.dags.weather_pipeline import dag
        task_ids = {t.task_id for t in dag.tasks}
        expected = {
            "extract", "upload_raw", "spark_transform",
            "upload_processed", "snowflake_load", "validate", "notify",
        }
        assert expected == task_ids

    def test_task_count(self):
        from airflow.dags.weather_pipeline import dag
        assert len(dag.tasks) == 7

    def test_schedule_is_daily(self):
        from airflow.dags.weather_pipeline import dag
        assert dag.schedule_interval == "0 6 * * *" or dag.schedule == "0 6 * * *"

    def test_catchup_disabled(self):
        from airflow.dags.weather_pipeline import dag
        assert dag.catchup is False

    def test_max_active_runs_is_one(self):
        from airflow.dags.weather_pipeline import dag
        assert dag.max_active_runs == 1

    def test_extract_is_upstream_of_upload_raw(self):
        from airflow.dags.weather_pipeline import dag
        extract = dag.get_task("extract")
        upload_raw = dag.get_task("upload_raw")
        assert "extract" in {t.task_id for t in upload_raw.upstream_list}

    def test_notify_is_last_task(self):
        from airflow.dags.weather_pipeline import dag
        notify = dag.get_task("notify")
        assert len(notify.downstream_list) == 0

    def test_validate_is_upstream_of_notify(self):
        from airflow.dags.weather_pipeline import dag
        notify = dag.get_task("notify")
        assert "validate" in {t.task_id for t in notify.upstream_list}


# ── task_extract ──────────────────────────────────────────────────────────────

class TestTaskExtract:
    def test_success_returns_summary_dict(self, tmp_path):
        from airflow.dags.weather_pipeline import task_extract
        mock_files = [tmp_path / "london_20260709T060000Z.json"]
        mock_files[0].write_text("{}", encoding="utf-8")

        with patch("airflow.dags.weather_pipeline.ingest_weather",
                   return_value=(mock_files, [])):
            with patch("airflow.dags.weather_pipeline.settings") as ms:
                ms.cities = ["London"]
                result = task_extract(**_make_context())

        assert result["status"] == "success"
        assert result["task"] == "extract"
        assert len(result["files_saved"]) == 1
        assert result["failed_cities"] == []

    def test_raises_when_no_files_saved(self):
        from airflow.dags.weather_pipeline import task_extract

        with patch("airflow.dags.weather_pipeline.ingest_weather",
                   return_value=([], ["London", "Paris"])):
            with patch("airflow.dags.weather_pipeline.settings") as ms:
                ms.cities = ["London", "Paris"]
                with pytest.raises(RuntimeError, match="Extract failed"):
                    task_extract(**_make_context())

    def test_partial_failure_included_in_summary(self, tmp_path):
        from airflow.dags.weather_pipeline import task_extract
        saved = [tmp_path / "london.json"]
        saved[0].write_text("{}")

        with patch("airflow.dags.weather_pipeline.ingest_weather",
                   return_value=(saved, ["Paris"])):
            with patch("airflow.dags.weather_pipeline.settings") as ms:
                ms.cities = ["London", "Paris"]
                result = task_extract(**_make_context())

        assert result["status"] == "success"
        assert "Paris" in result["failed_cities"]


# ── task_upload_raw ───────────────────────────────────────────────────────────

class TestTaskUploadRaw:
    def test_skips_when_azure_not_configured(self):
        from airflow.dags.weather_pipeline import task_upload_raw

        with patch("airflow.dags.weather_pipeline.settings") as ms:
            ms.azure_configured = False
            result = task_upload_raw(**_make_context())

        assert result["status"] == "skipped"

    def test_success_returns_upload_counts(self):
        from airflow.dags.weather_pipeline import task_upload_raw

        mock_report = MagicMock()
        mock_report.uploaded = 5
        mock_report.failed = 0
        mock_report.total_bytes = 1024
        mock_report.success = True
        mock_report.failed_files.return_value = []

        with patch("airflow.dags.weather_pipeline.upload_directory", return_value=mock_report):
            with patch("airflow.dags.weather_pipeline.settings") as ms:
                ms.azure_configured = True
                ms.container_raw = "raw"
                result = task_upload_raw(**_make_context())

        assert result["status"] == "success"
        assert result["uploaded"] == 5
        assert result["failed"] == 0


# ── task_spark_transform ──────────────────────────────────────────────────────

class TestTaskSparkTransform:
    def test_success_returns_row_counts(self):
        from airflow.dags.weather_pipeline import task_spark_transform

        mock_result = MagicMock()
        mock_result.success = True
        mock_result.bronze_rows = 5
        mock_result.silver_rows = 5
        mock_result.gold_rows = 5
        mock_result.uploaded_silver = 1
        mock_result.uploaded_gold = 2
        mock_result.errors = []

        with patch("airflow.dags.weather_pipeline.run_weather_etl", return_value=mock_result):
            result = task_spark_transform(**_make_context())

        assert result["status"] == "success"
        assert result["gold_rows"] == 5

    def test_raises_when_etl_fails(self):
        from airflow.dags.weather_pipeline import task_spark_transform

        mock_result = MagicMock()
        mock_result.success = False
        mock_result.errors = ["Bronze is empty"]
        mock_result.bronze_rows = 0
        mock_result.silver_rows = 0
        mock_result.gold_rows = 0

        with patch("airflow.dags.weather_pipeline.run_weather_etl", return_value=mock_result):
            with pytest.raises(RuntimeError, match="Spark ETL failed"):
                task_spark_transform(**_make_context())


# ── task_snowflake_load ───────────────────────────────────────────────────────

class TestTaskSnowflakeLoad:
    def test_skips_when_not_configured(self):
        from airflow.dags.weather_pipeline import task_snowflake_load

        with patch("airflow.dags.weather_pipeline.settings") as ms:
            ms.snowflake_configured = False
            result = task_snowflake_load(**_make_context())

        assert result["status"] == "skipped"

    def test_success_returns_row_counts(self):
        from airflow.dags.weather_pipeline import task_snowflake_load

        mock_result = MagicMock()
        mock_result.success = True
        mock_result.silver_rows = 5
        mock_result.gold_rows = 5
        mock_result.errors = []

        with patch("airflow.dags.weather_pipeline.run_snowflake_pipeline", return_value=mock_result):
            with patch("airflow.dags.weather_pipeline.settings") as ms:
                ms.snowflake_configured = True
                result = task_snowflake_load(**_make_context())

        assert result["status"] == "success"
        assert result["silver_rows"] == 5
        assert result["gold_rows"] == 5


# ── task_validate ─────────────────────────────────────────────────────────────

class TestTaskValidate:
    def test_passes_when_all_files_exist(self, tmp_path, monkeypatch):
        from airflow.dags import weather_pipeline

        # Create fake output files
        for subdir, fname in [
            ("bronze", "weather_bronze.parquet"),
            ("silver", "weather_silver.parquet"),
            ("gold",   "weather_gold.parquet"),
        ]:
            p = tmp_path / subdir / fname
            p.parent.mkdir(parents=True)
            p.write_bytes(b"PAR1" + b"x" * 100)   # fake non-empty parquet

        data_json = tmp_path / "gold" / "data.json"
        data_json.write_text(
            json.dumps([{
                "city": "London",
                "city_normalized": "london",
                "record_date": "2026-07-09",
                "avg_temperature_celsius": 20.0,
                "avg_relative_humidity_pct": 70.0,
            }]),
            encoding="utf-8",
        )

        monkeypatch.setattr(weather_pipeline, "_BRONZE_DIR", tmp_path / "bronze")
        monkeypatch.setattr(weather_pipeline, "_SILVER_DIR", tmp_path / "silver")
        monkeypatch.setattr(weather_pipeline, "_GOLD_DIR",   tmp_path / "gold")

        result = weather_pipeline.task_validate(**_make_context())
        assert result["status"] == "passed"
        assert result["errors"] == []

    def test_fails_when_gold_json_missing(self, tmp_path, monkeypatch):
        from airflow.dags import weather_pipeline

        for subdir, fname in [
            ("bronze", "weather_bronze.parquet"),
            ("silver", "weather_silver.parquet"),
            ("gold",   "weather_gold.parquet"),
        ]:
            p = tmp_path / subdir / fname
            p.parent.mkdir(parents=True)
            p.write_bytes(b"PAR1" + b"x" * 100)

        # No data.json created — should fail
        monkeypatch.setattr(weather_pipeline, "_BRONZE_DIR", tmp_path / "bronze")
        monkeypatch.setattr(weather_pipeline, "_SILVER_DIR", tmp_path / "silver")
        monkeypatch.setattr(weather_pipeline, "_GOLD_DIR",   tmp_path / "gold")

        with pytest.raises(RuntimeError, match="Validation failed"):
            weather_pipeline.task_validate(**_make_context())


# ── task_notify ───────────────────────────────────────────────────────────────

class TestTaskNotify:
    def test_writes_execution_log(self, tmp_path, monkeypatch):
        from airflow.dags import weather_pipeline
        import config.config as cfg

        # Redirect LOGS_DIR to tmp
        monkeypatch.setattr(cfg, "LOGS_DIR", tmp_path / "logs")

        context = _make_context()
        result = weather_pipeline.task_notify(**context)

        assert result["overall_status"] == "success"
        assert "tasks" in result

    def test_summary_includes_all_task_keys(self, tmp_path, monkeypatch):
        from airflow.dags import weather_pipeline
        import config.config as cfg

        monkeypatch.setattr(cfg, "LOGS_DIR", tmp_path / "logs")

        context = _make_context()
        result = weather_pipeline.task_notify(**context)

        for key in ["extract", "upload_raw", "spark_transform",
                    "upload_processed", "snowflake_load", "validate"]:
            assert key in result["tasks"]

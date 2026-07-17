"""
airflow/dags/weather_pipeline.py
---------------------------------
Phase 6 — Apache Airflow DAG: Modern Data Lakehouse Weather Pipeline.

Task graph:
  extract → upload_raw → spark_transform → upload_processed → snowflake_load
       → validate → notify

Schedule: daily at 06:00 UTC.
All parameters are driven by .env via config/settings.py — nothing is hardcoded.

Trigger manually:
    airflow dags trigger weather_pipeline

Or via Airflow UI at http://localhost:8080 (admin / admin).
"""

import json
import logging
import os
import time
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

# ── Module-level path constants (patchable in tests) ─────────────────────────
# These are resolved lazily so import doesn't fail if config/ isn't on the path
# at DAG-collection time in some Airflow setups.
try:
    from config.config import (
        PROCESSED_BRONZE_DIR as _BRONZE_DIR,
        PROCESSED_SILVER_DIR as _SILVER_DIR,
        PROCESSED_GOLD_DIR   as _GOLD_DIR,
    )
except ImportError:
    _BRONZE_DIR = Path("data/processed/bronze")
    _SILVER_DIR = Path("data/processed/silver")
    _GOLD_DIR   = Path("data/processed/gold")

# Re-export for monkeypatching in tests
try:
    from scripts.extract_weather import ingest_weather
    from spark.transform_weather import run_weather_etl
    from scripts.upload_to_blob import upload_directory
    from snowflake.snowflake_loader import run_snowflake_pipeline
    from config.settings import settings
except ImportError:
    # Airflow may collect DAGs before PYTHONPATH is fully resolved
    ingest_weather = None         # type: ignore
    run_weather_etl = None        # type: ignore
    upload_directory = None       # type: ignore
    run_snowflake_pipeline = None # type: ignore
    settings = None               # type: ignore

# ── Default DAG arguments ─────────────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}

# ── Logger ────────────────────────────────────────────────────────────────────
log = logging.getLogger("airflow.task")


# ═══════════════════════════════════════════════════════════════════════════════
# Task callables
# ═══════════════════════════════════════════════════════════════════════════════

def task_extract(**context) -> dict:
    """
    Task 1 — Extract
    Ingest live weather data from Open-Meteo for all configured cities.
    Saves timestamped JSON files to data/raw/weather/.
    """
    import sys
    project_root = Path(__file__).resolve().parents[2]
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

    import airflow.dags.weather_pipeline as _self
    from scripts.utils import get_logger

    _ingest = _self.ingest_weather
    _settings = _self.settings
    if _ingest is None:
        from scripts.extract_weather import ingest_weather as _ingest
    if _settings is None:
        from config.settings import settings as _settings

    logger = get_logger("dag.extract", "pipeline.log")
    logger.info("=== TASK 1: Extract — %s ===", context["ds"])
    logger.info("Cities: %s", ", ".join(_settings.cities))

    start = time.time()
    saved_files, failed_cities = _ingest(cities=_settings.cities)
    elapsed = time.time() - start

    summary = {
        "task": "extract",
        "run_date": context["ds"],
        "files_saved": [str(f) for f in saved_files],
        "failed_cities": failed_cities,
        "elapsed_seconds": round(elapsed, 2),
        "status": "success" if saved_files else "failed",
    }

    logger.info(
        "Extract complete: %d files saved, %d failures, %.2fs",
        len(saved_files), len(failed_cities), elapsed,
    )

    if not saved_files:
        raise RuntimeError(f"Extract failed: no files saved. Failures: {failed_cities}")

    return summary


def task_upload_raw(**context) -> dict:
    """
    Task 2 — Upload Raw
    Upload all raw JSON files from data/raw/weather/ to Azure Blob (raw container).
    Skips gracefully if Azure is not configured.
    """
    import sys
    project_root = Path(__file__).resolve().parents[2]
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

    from config.config import RAW_WEATHER_DIR
    from config.settings import settings
    from scripts.upload_to_blob import upload_directory
    from scripts.utils import get_logger

    logger = get_logger("dag.upload_raw", "pipeline.log")
    logger.info("=== TASK 2: Upload Raw — %s ===", context["ds"])

    if not settings.azure_configured:
        logger.warning("Azure not configured — skipping raw upload")
        return {"task": "upload_raw", "status": "skipped", "reason": "Azure not configured"}

    start = time.time()
    report = upload_directory(
        directory=RAW_WEATHER_DIR,
        container=settings.container_raw,
        blob_prefix="weather",
        extension=".json",
    )
    elapsed = time.time() - start

    summary = {
        "task": "upload_raw",
        "run_date": context["ds"],
        "uploaded": report.uploaded,
        "failed": report.failed,
        "total_bytes": report.total_bytes,
        "elapsed_seconds": round(elapsed, 2),
        "status": "success" if report.success else "partial_failure",
    }

    logger.info(
        "Upload raw: %d uploaded, %d failed, %d bytes, %.2fs",
        report.uploaded, report.failed, report.total_bytes, elapsed,
    )

    if report.failed > 0:
        logger.warning("Some raw files failed to upload: %s", report.failed_files())

    return summary


def task_spark_transform(**context) -> dict:
    """
    Task 3 — Spark Transform
    Run the Bronze → Silver → Gold medallion ETL pipeline via PySpark.
    Writes Parquet and JSON outputs to data/processed/{bronze,silver,gold}/.
    Also uploads processed files to Azure Blob.
    """
    import sys
    project_root = Path(__file__).resolve().parents[2]
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

    from scripts.utils import get_logger
    from spark.transform_weather import run_weather_etl

    logger = get_logger("dag.spark_transform", "pipeline.log")
    logger.info("=== TASK 3: Spark Transform — %s ===", context["ds"])

    start = time.time()
    result = run_weather_etl(upload_to_azure=True)
    elapsed = time.time() - start

    summary = {
        "task": "spark_transform",
        "run_date": context["ds"],
        "bronze_rows": result.bronze_rows,
        "silver_rows": result.silver_rows,
        "gold_rows": result.gold_rows,
        "uploaded_silver": result.uploaded_silver,
        "uploaded_gold": result.uploaded_gold,
        "errors": result.errors,
        "elapsed_seconds": round(elapsed, 2),
        "status": "success" if result.success else "failed",
    }

    logger.info(
        "Spark ETL: bronze=%d silver=%d gold=%d | uploads: silver=%d gold=%d | %.2fs",
        result.bronze_rows, result.silver_rows, result.gold_rows,
        result.uploaded_silver, result.uploaded_gold, elapsed,
    )

    if not result.success:
        raise RuntimeError(f"Spark ETL failed. Errors: {result.errors}")

    return summary


def task_upload_processed(**context) -> dict:
    """
    Task 4 — Upload Processed
    Upload gold Parquet and data.json to Azure Blob gold container.
    The silver Parquet was already uploaded inside run_weather_etl();
    this task explicitly re-uploads gold to ensure freshness.
    Skips gracefully if Azure is not configured.
    """
    import sys
    project_root = Path(__file__).resolve().parents[2]
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

    from config.config import PROCESSED_GOLD_DIR
    from config.settings import settings
    from scripts.upload_to_blob import upload_directory
    from scripts.utils import get_logger

    logger = get_logger("dag.upload_processed", "pipeline.log")
    logger.info("=== TASK 4: Upload Processed (Gold) — %s ===", context["ds"])

    if not settings.azure_configured:
        logger.warning("Azure not configured — skipping gold upload")
        return {"task": "upload_processed", "status": "skipped", "reason": "Azure not configured"}

    start = time.time()
    parquet_report = upload_directory(
        directory=PROCESSED_GOLD_DIR,
        container=settings.container_gold,
        blob_prefix="gold",
        extension=".parquet",
    )
    json_report = upload_directory(
        directory=PROCESSED_GOLD_DIR,
        container=settings.container_gold,
        blob_prefix="gold",
        extension=".json",
    )
    elapsed = time.time() - start

    total_uploaded = parquet_report.uploaded + json_report.uploaded
    total_failed = parquet_report.failed + json_report.failed

    summary = {
        "task": "upload_processed",
        "run_date": context["ds"],
        "parquet_uploaded": parquet_report.uploaded,
        "json_uploaded": json_report.uploaded,
        "failed": total_failed,
        "elapsed_seconds": round(elapsed, 2),
        "status": "success" if total_failed == 0 else "partial_failure",
    }

    logger.info(
        "Gold upload: %d parquet, %d json, %d failed, %.2fs",
        parquet_report.uploaded, json_report.uploaded, total_failed, elapsed,
    )
    return summary


def task_snowflake_load(**context) -> dict:
    """
    Task 5 — Snowflake Load
    Run COPY INTO for WEATHER_SILVER and WEATHER_GOLD from Azure Blob stages.
    DDL is skipped on daily runs (run_ddl=False) since the schema is stable.
    Skips gracefully if Snowflake credentials are not configured.
    """
    import sys
    project_root = Path(__file__).resolve().parents[2]
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

    from config.settings import settings
    from scripts.utils import get_logger
    from snowflake.snowflake_loader import run_snowflake_pipeline

    logger = get_logger("dag.snowflake_load", "pipeline.log")
    logger.info("=== TASK 5: Snowflake Load — %s ===", context["ds"])

    if not settings.snowflake_configured:
        logger.warning("Snowflake not configured — skipping load")
        return {
            "task": "snowflake_load",
            "status": "skipped",
            "reason": "Snowflake credentials not set in .env",
        }

    start = time.time()
    result = run_snowflake_pipeline(
        run_ddl=False,         # DDL only needed on first run
        load_silver=True,
        load_gold=True,
        verify_stages=True,
    )
    elapsed = time.time() - start

    summary = {
        "task": "snowflake_load",
        "run_date": context["ds"],
        "silver_rows": result.silver_rows,
        "gold_rows": result.gold_rows,
        "errors": result.errors,
        "elapsed_seconds": round(elapsed, 2),
        "status": "success" if result.success else "failed",
    }

    logger.info(
        "Snowflake: silver=%d gold=%d errors=%d %.2fs",
        result.silver_rows, result.gold_rows, len(result.errors), elapsed,
    )

    if result.errors:
        logger.warning("Snowflake errors: %s", result.errors)

    return summary


def task_validate(**context) -> dict:
    """
    Task 6 — Validation
    Validate that expected output files exist and contain data.
    Checks: bronze/silver/gold Parquet, gold data.json, row counts.
    """
    import sys
    project_root = Path(__file__).resolve().parents[2]
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

    from scripts.utils import get_logger
    import airflow.dags.weather_pipeline as _self

    logger = get_logger("dag.validate", "pipeline.log")
    logger.info("=== TASK 6: Validation — %s ===", context["ds"])

    # Use module-level dirs (patchable in tests)
    bronze_dir = _self._BRONZE_DIR
    silver_dir = _self._SILVER_DIR
    gold_dir   = _self._GOLD_DIR

    checks = {}
    errors = []

    # Check each Parquet file exists
    for layer, directory, filename in [
        ("bronze", bronze_dir, "weather_bronze.parquet"),
        ("silver", silver_dir, "weather_silver.parquet"),
        ("gold",   gold_dir,   "weather_gold.parquet"),
    ]:
        parquet_path = directory / filename
        if parquet_path.exists() and parquet_path.stat().st_size > 0:
            checks[f"{layer}_parquet"] = "ok"
            logger.info("✓ %s exists (%d bytes)", filename, parquet_path.stat().st_size)
        else:
            checks[f"{layer}_parquet"] = "missing"
            errors.append(f"{filename} missing or empty")
            logger.error("✗ %s missing or empty", filename)

    # Check gold data.json for FastAPI
    data_json = gold_dir / "data.json"
    if data_json.exists():
        rows = json.loads(data_json.read_text(encoding="utf-8"))
        if len(rows) > 0:
            checks["gold_json"] = f"ok ({len(rows)} rows)"
            logger.info("✓ data.json valid: %d rows", len(rows))
            # Validate schema
            required_keys = {
                "city", "city_normalized", "record_date",
                "avg_temperature_celsius", "avg_relative_humidity_pct",
            }
            for row in rows:
                missing = required_keys - set(row.keys())
                if missing:
                    errors.append(f"data.json row missing keys: {missing}")
                    break
        else:
            checks["gold_json"] = "empty"
            errors.append("data.json is empty")
    else:
        checks["gold_json"] = "missing"
        errors.append("data.json missing")

    summary = {
        "task": "validate",
        "run_date": context["ds"],
        "checks": checks,
        "errors": errors,
        "status": "passed" if not errors else "failed",
    }

    if errors:
        raise RuntimeError(f"Validation failed: {errors}")

    logger.info("Validation passed: all checks ok")
    return summary


def task_notify(**context) -> dict:
    """
    Task 7 — Logging & Notifications
    Aggregate the run summary from all upstream XCom values.
    In production this would send to Slack / email / PagerDuty.
    Here it writes a structured summary to the execution log.
    """
    import sys
    project_root = Path(__file__).resolve().parents[2]
    if str(project_root) not in sys.path:
        sys.path.insert(0, str(project_root))

    from scripts.utils import get_logger, utc_now_iso

    logger = get_logger("dag.notify", "execution.log")

    ti = context["ti"]
    tasks_to_pull = [
        "extract", "upload_raw", "spark_transform",
        "upload_processed", "snowflake_load", "validate",
    ]

    run_summary = {
        "dag_id": context["dag"].dag_id,
        "run_id": context["run_id"],
        "run_date": context["ds"],
        "completed_at": utc_now_iso(),
        "tasks": {},
    }

    overall_status = "success"
    for task_id in tasks_to_pull:
        result = ti.xcom_pull(task_ids=task_id) or {}
        run_summary["tasks"][task_id] = result
        if result.get("status") in ("failed",):
            overall_status = "failed"

    run_summary["overall_status"] = overall_status

    logger.info("=" * 70)
    logger.info("PIPELINE RUN COMPLETE — %s", context["ds"])
    logger.info("=" * 70)
    for task_id, result in run_summary["tasks"].items():
        status = result.get("status", "unknown")
        logger.info("  %-25s → %s", task_id, status.upper())
    logger.info("OVERALL: %s", overall_status.upper())
    logger.info("=" * 70)

    # Write to execution.log
    exec_log_path = project_root / "logs" / "execution.log"
    exec_log_path.parent.mkdir(exist_ok=True)
    with open(exec_log_path, "a", encoding="utf-8") as f:
        f.write(json.dumps(run_summary, ensure_ascii=False) + "\n")

    return run_summary


# ═══════════════════════════════════════════════════════════════════════════════
# DAG definition
# ═══════════════════════════════════════════════════════════════════════════════

with DAG(
    dag_id="weather_pipeline",
    description="End-to-end weather data lakehouse: Extract → Azure → Spark → Snowflake → Validate",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule="0 6 * * *",   # Daily at 06:00 UTC
    catchup=False,
    max_active_runs=1,
    tags=["weather", "etl", "lakehouse", "snowflake"],
    doc_md=__doc__,
) as dag:

    extract = PythonOperator(
        task_id="extract",
        python_callable=task_extract,
        doc_md="Ingest weather data from Open-Meteo API for all configured cities.",
    )

    upload_raw = PythonOperator(
        task_id="upload_raw",
        python_callable=task_upload_raw,
        doc_md="Upload raw JSON files to Azure Blob Storage (raw container).",
    )

    spark_transform = PythonOperator(
        task_id="spark_transform",
        python_callable=task_spark_transform,
        doc_md="Run Bronze → Silver → Gold medallion ETL via PySpark.",
    )

    upload_processed = PythonOperator(
        task_id="upload_processed",
        python_callable=task_upload_processed,
        doc_md="Upload gold Parquet and JSON to Azure Blob Storage (gold container).",
    )

    snowflake_load = PythonOperator(
        task_id="snowflake_load",
        python_callable=task_snowflake_load,
        doc_md="COPY INTO Snowflake WEATHER_SILVER and WEATHER_GOLD from Azure Blob stages.",
    )

    validate = PythonOperator(
        task_id="validate",
        python_callable=task_validate,
        doc_md="Validate output files exist and contain expected data.",
    )

    notify = PythonOperator(
        task_id="notify",
        python_callable=task_notify,
        trigger_rule="all_done",    # Run even if upstream tasks fail
        doc_md="Aggregate run summary and write execution log.",
    )

    # ── Task graph ────────────────────────────────────────────────────────────
    extract >> upload_raw >> spark_transform >> upload_processed >> snowflake_load >> validate >> notify

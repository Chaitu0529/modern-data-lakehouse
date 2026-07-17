"""
scripts/logging_config.py
--------------------------
Enterprise-grade logging configuration for the Modern Data Lakehouse.

Creates three named log files, all rotating at midnight:
  • logs/pipeline.log   — all INFO+ messages from every pipeline stage
  • logs/error.log      — ERROR+ messages only (fast triage)
  • logs/execution.log  — structured JSON execution records per pipeline run

Usage
-----
    from scripts.logging_config import configure_logging, get_pipeline_logger

    logger = get_pipeline_logger("extract_weather")
    logger.info("Starting extraction for %d cities", 5)

Execution records
-----------------
Call `write_execution_record(summary_dict)` at the end of each pipeline
run to append a structured JSON line to execution.log.

    from scripts.logging_config import write_execution_record
    write_execution_record({
        "stage": "spark_etl",
        "status": "success",
        "bronze_rows": 5,
        "silver_rows": 5,
        "gold_rows": 5,
        "elapsed_seconds": 42.7,
    })
"""

import json
import logging
import logging.handlers
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

from config.config import LOGS_DIR

# ── Log file paths ────────────────────────────────────────────────────────────
PIPELINE_LOG  = LOGS_DIR / "pipeline.log"
ERROR_LOG     = LOGS_DIR / "error.log"
EXECUTION_LOG = LOGS_DIR / "execution.log"

# ── Format strings ────────────────────────────────────────────────────────────
_CONSOLE_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
_FILE_FORMAT    = "%(asctime)s | %(levelname)-8s | %(name)s | %(process)d | %(message)s"
_DATE_FORMAT    = "%Y-%m-%dT%H:%M:%SZ"

# ── Rotation: daily, keep 30 days ─────────────────────────────────────────────
_WHEN        = "midnight"
_BACKUP_COUNT = 30

_configured = False   # guard: only configure root logger once


def configure_logging(level: int = logging.DEBUG) -> None:
    """
    Configure the root logger with three handlers:
      1. stdout  — INFO level, coloured-friendly plain text
      2. pipeline.log — DEBUG level, all modules, daily rotation
      3. error.log    — ERROR level, daily rotation (fast triage)

    Safe to call multiple times — configures only once.

    Parameters
    ----------
    level : int
        Minimum level for the root logger. Default DEBUG (file sees everything).
    """
    global _configured
    if _configured:
        return
    _configured = True

    root = logging.getLogger()
    root.setLevel(level)

    # Remove any existing handlers (e.g. from basicConfig in tests)
    root.handlers.clear()

    plain_formatter = logging.Formatter(fmt=_CONSOLE_FORMAT, datefmt=_DATE_FORMAT)
    file_formatter  = logging.Formatter(fmt=_FILE_FORMAT,    datefmt=_DATE_FORMAT)

    # 1. Console — INFO+
    console = logging.StreamHandler(sys.stdout)
    console.setLevel(logging.INFO)
    console.setFormatter(plain_formatter)
    root.addHandler(console)

    # 2. pipeline.log — DEBUG+ (full trace for all modules)
    pipeline_handler = logging.handlers.TimedRotatingFileHandler(
        filename=str(PIPELINE_LOG),
        when=_WHEN,
        backupCount=_BACKUP_COUNT,
        encoding="utf-8",
        utc=True,
    )
    pipeline_handler.setLevel(logging.DEBUG)
    pipeline_handler.setFormatter(file_formatter)
    root.addHandler(pipeline_handler)

    # 3. error.log — ERROR+ (quick scan for failures)
    error_handler = logging.handlers.TimedRotatingFileHandler(
        filename=str(ERROR_LOG),
        when=_WHEN,
        backupCount=_BACKUP_COUNT,
        encoding="utf-8",
        utc=True,
    )
    error_handler.setLevel(logging.ERROR)
    error_handler.setFormatter(file_formatter)
    root.addHandler(error_handler)


def get_pipeline_logger(name: str) -> logging.Logger:
    """
    Return a logger for *name* that writes to all three log files.

    configure_logging() is called automatically on first use.

    Parameters
    ----------
    name : str
        Typically __name__ of the calling module.

    Returns
    -------
    logging.Logger
    """
    configure_logging()
    return logging.getLogger(name)


def write_execution_record(
    stage: str,
    status: str,
    elapsed_seconds: float = 0.0,
    details: Optional[Dict[str, Any]] = None,
    run_date: Optional[str] = None,
) -> None:
    """
    Append a structured JSON execution record to execution.log.

    Each record is a single JSON line with:
      timestamp, stage, status, elapsed_seconds, run_date, details

    Parameters
    ----------
    stage : str
        Pipeline stage name (e.g. "extract", "spark_etl", "snowflake_load").
    status : str
        One of: "success", "failed", "skipped", "partial".
    elapsed_seconds : float
        How long the stage took.
    details : dict, optional
        Arbitrary key-value pairs to include (counts, paths, error messages).
    run_date : str, optional
        ISO date string for the pipeline run (defaults to today UTC).
    """
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "run_date": run_date or datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "stage": stage,
        "status": status,
        "elapsed_seconds": round(elapsed_seconds, 3),
        "details": details or {},
    }

    EXECUTION_LOG.parent.mkdir(parents=True, exist_ok=True)
    with open(EXECUTION_LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


# ── Status helpers ────────────────────────────────────────────────────────────

def log_api_status(logger: logging.Logger, city: str, status_code: int, elapsed_ms: float) -> None:
    """Log a single API call status at INFO level."""
    level = logging.INFO if status_code < 400 else logging.ERROR
    logger.log(level, "API %-20s → HTTP %d  (%.1f ms)", city, status_code, elapsed_ms)


def log_blob_upload_status(
    logger: logging.Logger,
    filename: str,
    container: str,
    success: bool,
    size_bytes: int = 0,
    attempts: int = 1,
) -> None:
    """Log a blob upload result at INFO or ERROR level."""
    if success:
        logger.info(
            "Blob upload OK  %-40s → %s  (%d bytes, %d attempt(s))",
            filename, container, size_bytes, attempts,
        )
    else:
        logger.error(
            "Blob upload FAIL %-40s → %s  after %d attempt(s)",
            filename, container, attempts,
        )


def log_spark_status(
    logger: logging.Logger,
    bronze: int,
    silver: int,
    gold: int,
    elapsed: float,
) -> None:
    """Log Spark ETL layer counts and elapsed time."""
    logger.info(
        "Spark ETL  bronze=%-4d  silver=%-4d  gold=%-4d  elapsed=%.2fs",
        bronze, silver, gold, elapsed,
    )


def log_snowflake_status(
    logger: logging.Logger,
    silver_rows: int,
    gold_rows: int,
    errors: list,
    elapsed: float,
) -> None:
    """Log Snowflake load result."""
    if errors:
        logger.error(
            "Snowflake load  silver=%-4d  gold=%-4d  errors=%d  elapsed=%.2fs | %s",
            silver_rows, gold_rows, len(errors), elapsed, errors,
        )
    else:
        logger.info(
            "Snowflake load  silver=%-4d  gold=%-4d  elapsed=%.2fs",
            silver_rows, gold_rows, elapsed,
        )

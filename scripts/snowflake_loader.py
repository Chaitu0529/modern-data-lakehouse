"""
snowflake/snowflake_loader.py
------------------------------
Python automation layer for the Snowflake pipeline.

Responsibilities
----------------
  1. Validate Snowflake credentials from settings.
  2. Run DDL scripts in order (warehouse → database → schema →
     file format → stage → tables → views).
  3. Verify Azure stages are reachable (LIST @stage).
  4. Execute COPY INTO for Silver and Gold layers.
  5. Verify row counts after every load.
  6. Return a typed SnowflakeLoadResult with counts and errors.

Architecture position
---------------------
  Azure Blob: gold/     →  [COPY INTO]  →  WEATHER_GOLD
  Azure Blob: processed/→  [COPY INTO]  →  WEATHER_SILVER

This module is called by:
  • scripts/_run_snowflake.py  (CLI one-shot run)
  • airflow/dags/weather_pipeline.py  (Airflow task)
  • tests/test_snowflake.py  (fully mocked unit tests)

Usage
-----
    from scripts.snowflake_loader import run_snowflake_pipeline
    result = run_snowflake_pipeline()
    print(result.summary())
"""

import logging
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from config.settings import settings
from scripts.utils import get_logger, utc_now_iso

logger = get_logger(__name__, "snowflake_loader.log")

# ── Path to SQL scripts ───────────────────────────────────────────────────────
# SQL files live in snowflake_sql/ (renamed from snowflake/ to avoid
# shadowing the snowflake-connector-python package namespace)
_SQL_DIR = Path(__file__).resolve().parent.parent / "snowflake_sql"

# DDL scripts executed in this exact order
DDL_SCRIPTS_ORDERED: List[str] = [
    "create_database.sql",
    "create_schema.sql",
    "create_file_format.sql",
    "create_stage.sql",
    "create_tables.sql",
    "create_views.sql",
]


# ── Result type ───────────────────────────────────────────────────────────────

@dataclass
class SnowflakeLoadResult:
    """
    Result of a complete Snowflake pipeline run.

    Attributes
    ----------
    success : bool
        True when all DDL ran and at least one table was loaded with rows.
    silver_rows : int
        Row count in WEATHER_SILVER after COPY INTO.
    gold_rows : int
        Row count in WEATHER_GOLD after COPY INTO.
    ddl_executed : List[str]
        Names of DDL scripts that ran successfully.
    errors : List[str]
        Non-fatal warnings and fatal error messages.
    started_at : str
        ISO-8601 UTC timestamp when the run started.
    completed_at : str
        ISO-8601 UTC timestamp when the run finished.
    """
    success: bool = False
    silver_rows: int = 0
    gold_rows: int = 0
    ddl_executed: List[str] = field(default_factory=list)
    errors: List[str] = field(default_factory=list)
    started_at: str = ""
    completed_at: str = ""

    def summary(self) -> str:
        return (
            f"Snowflake load: silver={self.silver_rows} rows, "
            f"gold={self.gold_rows} rows, "
            f"ddl={len(self.ddl_executed)} scripts, "
            f"errors={len(self.errors)}"
        )


# ── Connection factory ────────────────────────────────────────────────────────

def get_connection():
    """
    Return an authenticated snowflake.connector.SnowflakeConnection.

    Uses credentials from settings (loaded from .env).

    Raises
    ------
    EnvironmentError
        If SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, or SNOWFLAKE_PASSWORD is not set.
    snowflake.connector.errors.DatabaseError
        If Snowflake rejects the credentials or the account is unreachable.

    Example
    -------
    >>> conn = get_connection()
    >>> cursor = conn.cursor()
    >>> cursor.execute("SELECT CURRENT_VERSION()")
    >>> print(cursor.fetchone())
    """
    import snowflake.connector

    if not settings.snowflake_configured:
        raise EnvironmentError(
            "Snowflake credentials are not configured. "
            "Set SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, and SNOWFLAKE_PASSWORD in .env"
        )

    params = settings.snowflake_connection_params()
    logger.info(
        "Connecting to Snowflake: account=%s user=%s database=%s schema=%s",
        params["account"], params["user"], params["database"], params["schema"],
    )

    conn = snowflake.connector.connect(
        **params,
        application="modern-data-lakehouse",
        login_timeout=30,
        network_timeout=60,
    )
    logger.info("Snowflake connection established.")
    return conn


# ── SQL helpers ───────────────────────────────────────────────────────────────

def _read_sql(filename: str) -> str:
    """Read and return the content of a SQL script from the snowflake/ directory."""
    path = _SQL_DIR / filename
    if not path.exists():
        raise FileNotFoundError(f"SQL script not found: {path}")
    return path.read_text(encoding="utf-8")


def _split_statements(sql: str) -> List[str]:
    """
    Split a SQL script into individual statements.

    Rules:
      • Strip full-line comments (lines starting with --).
      • Strip inline comments (text after -- on a code line).
      • Split on every semicolon, whether mid-line or end-of-line.
      • Skip blank/empty statements.
      • Preserve multi-line statements (CREATE TABLE, CREATE VIEW, etc.).
    """
    # Remove full-line comments first
    clean_lines = []
    for line in sql.splitlines():
        stripped = line.strip()
        if stripped.startswith("--"):
            continue
        # Remove inline comment portion
        if "--" in stripped:
            stripped = stripped[: stripped.index("--")].strip()
        if stripped:
            clean_lines.append(stripped)

    # Rejoin and split on semicolons
    clean_sql = " ".join(clean_lines)
    raw_statements = clean_sql.split(";")

    statements = []
    for stmt in raw_statements:
        stmt = stmt.strip()
        if stmt:
            statements.append(stmt + ";")

    return statements


def execute_script(cursor, filename: str) -> int:
    """
    Execute every statement in a SQL script file.

    Parameters
    ----------
    cursor
        An active snowflake.connector cursor.
    filename : str
        Name of the SQL file in snowflake/.

    Returns
    -------
    int
        Number of statements executed.

    Raises
    ------
    snowflake.connector.errors.ProgrammingError
        If any statement fails. The caller should handle rollback.
    """
    sql = _read_sql(filename)
    statements = _split_statements(sql)

    logger.info("Executing %s (%d statements)", filename, len(statements))
    for i, stmt in enumerate(statements, 1):
        logger.debug("  [%d/%d] %s...", i, len(statements), stmt[:80])
        cursor.execute(stmt)

    logger.info("Completed: %s", filename)
    return len(statements)


# ── Row count verification ────────────────────────────────────────────────────

def get_row_count(cursor, table_name: str) -> int:
    """
    Return the current row count for *table_name*.

    Parameters
    ----------
    cursor
        An active snowflake.connector cursor.
    table_name : str
        Fully qualified or schema-relative table name.

    Returns
    -------
    int
        Row count, or -1 if the table does not exist or query fails.
    """
    try:
        cursor.execute(f"SELECT COUNT(*) FROM {table_name}")
        row = cursor.fetchone()
        count = int(row[0]) if row else 0
        logger.info("Row count %s: %d", table_name, count)
        return count
    except Exception as exc:
        logger.warning("Could not count rows in %s: %s", table_name, exc)
        return -1


def verify_row_counts(cursor) -> Dict[str, int]:
    """
    Return a dict of table_name -> row_count for all three medallion tables.

    Parameters
    ----------
    cursor
        An active snowflake.connector cursor.

    Returns
    -------
    Dict[str, int]
        e.g. {"WEATHER_BRONZE": 5, "WEATHER_SILVER": 5, "WEATHER_GOLD": 5}
    """
    tables = ["WEATHER_BRONZE", "WEATHER_SILVER", "WEATHER_GOLD"]
    counts = {}
    for table in tables:
        counts[table] = get_row_count(cursor, table)
    return counts


# ── Stage verification ────────────────────────────────────────────────────────

def verify_stage(cursor, stage_name: str, pattern: str = "%.parquet%") -> int:
    """
    Run LIST on a Snowflake stage and return the number of files.
    Uses no PATTERN filter so deep paths like 2026/07/09/file.parquet are counted.
    """
    try:
        cursor.execute(f"LIST {stage_name}")
        files = cursor.fetchall()
        # Count only .parquet files
        parquet_files = [f for f in files if str(f[0]).endswith('.parquet')]
        logger.info("Stage %s: %d file(s) total, %d parquet",
                    stage_name, len(files), len(parquet_files))
        for f in parquet_files:
            logger.debug("  %s", f[0])
        return len(parquet_files)
    except Exception as exc:
        logger.warning("Could not LIST stage %s: %s", stage_name, exc)
        return 0


# ── COPY INTO ─────────────────────────────────────────────────────────────────

def copy_into_silver(cursor) -> Tuple[int, int]:
    """
    Load WEATHER_SILVER from the processed Azure Blob stage.

    Performs TRUNCATE + COPY INTO (full daily reload pattern).

    Returns
    -------
    Tuple[int, int]
        (rows_loaded, files_processed)
    """
    logger.info("Loading WEATHER_SILVER from @AZURE_PROCESSED_STAGE...")

    cursor.execute("TRUNCATE TABLE WEATHER_SILVER")

    copy_sql = """
    COPY INTO WEATHER_SILVER (
        city, city_normalized, country, country_code,
        latitude, longitude, timezone,
        obs_timestamp, ingested_at,
        temperature_celsius, apparent_temperature_celsius,
        relative_humidity_pct, precipitation_mm, weather_code,
        cloud_cover_pct, pressure_msl_hpa, surface_pressure_hpa,
        wind_speed_kmh, wind_direction_deg,
        record_date, observation_hour, ingestion_date,
        wind_category, heat_index_celsius, is_daytime
    )
    FROM (
        SELECT
            $1:city::VARCHAR,
            $1:city_normalized::VARCHAR,
            $1:country::VARCHAR,
            $1:country_code::VARCHAR,
            $1:latitude::FLOAT,
            $1:longitude::FLOAT,
            $1:timezone::VARCHAR,
            $1:obs_timestamp::TIMESTAMP_NTZ,
            $1:ingested_at::TIMESTAMP_NTZ,
            $1:temperature_celsius::FLOAT,
            $1:apparent_temperature_celsius::FLOAT,
            $1:relative_humidity_pct::INTEGER,
            $1:precipitation_mm::FLOAT,
            $1:weather_code::INTEGER,
            $1:cloud_cover_pct::INTEGER,
            $1:pressure_msl_hpa::FLOAT,
            $1:surface_pressure_hpa::FLOAT,
            $1:wind_speed_kmh::FLOAT,
            $1:wind_direction_deg::INTEGER,
            $1:record_date::DATE,
            $1:observation_hour::INTEGER,
            $1:ingestion_date::DATE,
            $1:wind_category::VARCHAR,
            $1:heat_index_celsius::FLOAT,
            $1:is_daytime::BOOLEAN
        FROM @AZURE_PROCESSED_STAGE (FILE_FORMAT => FF_PARQUET)
    )
    ON_ERROR = CONTINUE
    FORCE    = TRUE
    PURGE    = FALSE
    """
    cursor.execute(copy_sql)
    result = cursor.fetchone()

    # COPY INTO returns: (file, status, rows_parsed, rows_loaded, ...)
    rows_loaded = int(result[3]) if result else 0
    files_processed = 1
    logger.info("WEATHER_SILVER loaded: %d rows", rows_loaded)
    return rows_loaded, files_processed


def copy_into_gold(cursor) -> Tuple[int, int]:
    """
    Load WEATHER_GOLD from the gold Azure Blob stage.

    Performs TRUNCATE + COPY INTO (full daily reload pattern).

    Returns
    -------
    Tuple[int, int]
        (rows_loaded, files_processed)
    """
    logger.info("Loading WEATHER_GOLD from @AZURE_GOLD_STAGE...")

    cursor.execute("TRUNCATE TABLE WEATHER_GOLD")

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
    FORCE    = TRUE
    PURGE    = FALSE
    """
    cursor.execute(copy_sql)
    result = cursor.fetchone()

    rows_loaded = int(result[3]) if result else 0
    files_processed = 1
    logger.info("WEATHER_GOLD loaded: %d rows", rows_loaded)
    return rows_loaded, files_processed


# ── Main pipeline orchestrator ────────────────────────────────────────────────

def run_snowflake_pipeline(
    run_ddl: bool = True,
    load_silver: bool = True,
    load_gold: bool = True,
    verify_stages: bool = True,
) -> SnowflakeLoadResult:
    """
    Execute the full Snowflake pipeline.

    Steps:
      1. Validate credentials (fail-fast if not configured).
      2. Run DDL scripts in order (idempotent; safe to re-run).
      3. Verify Azure stages are reachable.
      4. COPY INTO Silver and Gold from Azure Blob.
      5. Verify and return row counts.

    Parameters
    ----------
    run_ddl : bool
        Whether to run the DDL scripts. Default True.
        Set False if the warehouse is already set up and you only want to reload.
    load_silver : bool
        Whether to run COPY INTO for WEATHER_SILVER. Default True.
    load_gold : bool
        Whether to run COPY INTO for WEATHER_GOLD. Default True.
    verify_stages : bool
        Whether to LIST stages before loading. Default True.

    Returns
    -------
    SnowflakeLoadResult
        Typed result with row counts, DDL log, errors, and timestamps.

    Example
    -------
    >>> from scripts.snowflake_loader import run_snowflake_pipeline
    >>> result = run_snowflake_pipeline()
    >>> print(result.summary())
    Snowflake load: silver=5 rows, gold=5 rows, ddl=6 scripts, errors=0
    """
    result = SnowflakeLoadResult(started_at=utc_now_iso())
    t_start = time.time()

    # ── Fail-fast: check credentials before opening a connection ─────────────
    if not settings.snowflake_configured:
        msg = (
            "Snowflake is not configured. "
            "Set SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD in .env"
        )
        logger.error(msg)
        result.errors.append(msg)
        result.completed_at = utc_now_iso()
        return result

    conn = None
    cursor = None
    try:
        conn = get_connection()
        cursor = conn.cursor()

        # ── DDL ───────────────────────────────────────────────────────────────
        if run_ddl:
            logger.info("Running DDL scripts...")
            for script in DDL_SCRIPTS_ORDERED:
                try:
                    execute_script(cursor, script)
                    result.ddl_executed.append(script)
                    conn.commit()
                except Exception as exc:
                    msg = f"DDL failed [{script}]: {exc}"
                    logger.error(msg)
                    result.errors.append(msg)
                    # DDL failures are fatal — abort the pipeline
                    result.completed_at = utc_now_iso()
                    return result

        # ── Stage verification ────────────────────────────────────────────────
        if verify_stages:
            gold_files = verify_stage(cursor, "@AZURE_GOLD_STAGE", "%.parquet%")
            silver_files = verify_stage(cursor, "@AZURE_PROCESSED_STAGE", "%.parquet%")

            if load_gold and gold_files == 0:
                msg = "AZURE_GOLD_STAGE has no Parquet files — skipping gold load"
                logger.warning(msg)
                result.errors.append(msg)
                load_gold = False

            if load_silver and silver_files == 0:
                msg = "AZURE_PROCESSED_STAGE has no Parquet files — skipping silver load"
                logger.warning(msg)
                result.errors.append(msg)
                load_silver = False

        # ── COPY INTO Silver ──────────────────────────────────────────────────
        if load_silver:
            try:
                silver_rows, _ = copy_into_silver(cursor)
                result.silver_rows = silver_rows
                conn.commit()
            except Exception as exc:
                msg = f"COPY INTO WEATHER_SILVER failed: {exc}"
                logger.error(msg)
                result.errors.append(msg)

        # ── COPY INTO Gold ────────────────────────────────────────────────────
        if load_gold:
            try:
                gold_rows, _ = copy_into_gold(cursor)
                result.gold_rows = gold_rows
                conn.commit()
            except Exception as exc:
                msg = f"COPY INTO WEATHER_GOLD failed: {exc}"
                logger.error(msg)
                result.errors.append(msg)

        # ── Verify final row counts ───────────────────────────────────────────
        counts = verify_row_counts(cursor)
        # Use live counts (more accurate than COPY INTO's own counter)
        if counts.get("WEATHER_SILVER", -1) >= 0:
            result.silver_rows = counts["WEATHER_SILVER"]
        if counts.get("WEATHER_GOLD", -1) >= 0:
            result.gold_rows = counts["WEATHER_GOLD"]

        result.success = result.gold_rows > 0 or result.silver_rows > 0

    except Exception as exc:
        msg = f"Unexpected Snowflake pipeline error: {exc}"
        logger.error(msg)
        result.errors.append(msg)

    finally:
        if cursor:
            try:
                cursor.close()
            except Exception:
                pass
        if conn:
            try:
                conn.close()
                logger.info("Snowflake connection closed.")
            except Exception:
                pass
        elapsed = time.time() - t_start
        result.completed_at = utc_now_iso()
        logger.info("Pipeline finished in %.2fs — %s", elapsed, result.summary())

    return result

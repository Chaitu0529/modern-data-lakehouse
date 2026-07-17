"""
spark/transform_weather.py
---------------------------
ETL orchestrator for the medallion pipeline.

Wires together the three layer builders from clean_data.py and manages
all I/O: reading raw JSON from local disk, writing Parquet and JSON
outputs for each layer, and uploading processed files to Azure Blob.

Architecture position
---------------------
  data/raw/weather/*.json          (written by scripts/extract_weather.py)
        │
        ▼  build_bronze_dataframe()
  data/processed/bronze/           (Parquet + JSON — typed raw copy)
        │
        ▼  build_silver_dataframe()
  data/processed/silver/           (Parquet — cleaned, enriched)
        │
        ▼  build_gold_dataframe()
  data/processed/gold/             (Parquet + JSON — analytics-ready)
        │
        ▼  upload_directory()
  Azure Blob:
    container processed/ → silver Parquet
    container gold/      → gold Parquet + JSON

Output formats
--------------
  Bronze  : Parquet (typed records for archival), JSON (readable debug)
  Silver  : Parquet only (size-optimised for downstream)
  Gold    : Parquet (for Snowflake COPY INTO), JSON (for FastAPI /weather/summary)

Parquet files are written with coalesce(1) so each layer produces a single
file that Snowflake's COPY INTO can consume without a glob pattern.

Usage
-----
From Python:
    >>> from spark.transform_weather import run_weather_etl
    >>> result = run_weather_etl()
    >>> print(result.gold_rows)

From CLI:
    $ python -m spark.transform_weather
"""

import json
import logging
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Union

from pyspark.sql import DataFrame, SparkSession

from config.config import (
    PROCESSED_BRONZE_DIR,
    PROCESSED_GOLD_DIR,
    PROCESSED_SILVER_DIR,
    RAW_WEATHER_DIR,
)
from config.settings import settings
from scripts.upload_to_blob import upload_directory
from scripts.utils import get_logger, list_json_files, utc_now_iso
from spark.clean_data import build_bronze_dataframe, build_gold_dataframe, build_silver_dataframe
from spark.spark_config import create_spark_session
from spark.spark_utils import write_dataframe_as_json

logger = get_logger(__name__, "transform_weather.log")


# ── ETL result ────────────────────────────────────────────────────────────────

@dataclass
class ETLResult:
    """
    Summary of a completed ETL run.

    Attributes
    ----------
    bronze_rows : int        Records in the Bronze layer.
    silver_rows : int        Records in the Silver layer (after dedup/clean).
    gold_rows   : int        City-date aggregates in the Gold layer.
    bronze_path : Path       Local directory containing Bronze output files.
    silver_path : Path       Local directory containing Silver output files.
    gold_path   : Path       Local directory containing Gold output files.
    uploaded_silver : int    Number of Silver files uploaded to Azure Blob.
    uploaded_gold   : int    Number of Gold files uploaded to Azure Blob.
    started_at  : str        ISO-8601 UTC when the ETL started.
    completed_at: str        ISO-8601 UTC when the ETL finished.
    errors      : List[str]  Any non-fatal warnings or errors logged.
    """
    bronze_rows: int = 0
    silver_rows: int = 0
    gold_rows: int = 0
    bronze_path: Path = field(default_factory=Path)
    silver_path: Path = field(default_factory=Path)
    gold_path: Path = field(default_factory=Path)
    uploaded_silver: int = 0
    uploaded_gold: int = 0
    started_at: str = ""
    completed_at: str = ""
    errors: List[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return self.gold_rows > 0

    def summary(self) -> str:
        return (
            f"ETL complete — Bronze:{self.bronze_rows} Silver:{self.silver_rows} "
            f"Gold:{self.gold_rows} | "
            f"Azure uploads: Silver={self.uploaded_silver} Gold={self.uploaded_gold}"
        )


# ── Parquet writer ────────────────────────────────────────────────────────────

def _write_parquet(df: DataFrame, output_dir: Path, filename_stem: str) -> Path:
    """
    Write *df* as a single Parquet file to *output_dir*.

    Uses pandas + pyarrow to write a single file without invoking the
    Spark/Hadoop filesystem layer. This avoids the HADOOP_HOME requirement
    on Windows and produces a predictable filename for downstream consumers
    (Snowflake COPY INTO, Azure Blob upload).

    For large datasets (>10M rows) you would use df.write.parquet() with
    a proper Hadoop environment. For city-scale weather data this is fast
    and portable.

    Parameters
    ----------
    df : DataFrame
    output_dir : Path
        Destination directory (created if missing).
    filename_stem : str
        Desired filename without extension (e.g. "weather_gold").

    Returns
    -------
    Path
        Path to the written .parquet file.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    output_dir.mkdir(parents=True, exist_ok=True)
    final_path = output_dir / f"{filename_stem}.parquet"

    # Collect to driver and convert via pandas → pyarrow → Parquet.
    # This is safe for datasets that fit in driver memory (weather data does).
    pandas_df = df.toPandas()
    table = pa.Table.from_pandas(pandas_df, preserve_index=False)
    pq.write_table(table, str(final_path), compression="snappy")

    logger.info("Parquet written: %s (%d bytes)", final_path.name, final_path.stat().st_size)
    return final_path


# ── Main ETL orchestrator ─────────────────────────────────────────────────────

def run_weather_etl(
    input_paths: Optional[Iterable[Union[str, Path]]] = None,
    bronze_dir: Optional[Path] = None,
    silver_dir: Optional[Path] = None,
    gold_dir: Optional[Path] = None,
    spark: Optional[SparkSession] = None,
    upload_to_azure: bool = True,
) -> ETLResult:
    """
    Execute the full Bronze → Silver → Gold medallion ETL pipeline.

    Parameters
    ----------
    input_paths : Iterable[str | Path], optional
        Raw JSON files to process. Defaults to all files in data/raw/weather/.
    bronze_dir : Path, optional
        Output directory for Bronze layer. Defaults to data/processed/bronze/.
    silver_dir : Path, optional
        Output directory for Silver layer. Defaults to data/processed/silver/.
    gold_dir : Path, optional
        Output directory for Gold layer. Defaults to data/processed/gold/.
    spark : SparkSession, optional
        Active SparkSession. Created if not provided.
    upload_to_azure : bool
        Whether to upload Parquet files to Azure Blob Storage after writing.
        Default True. Pass False in unit tests or offline runs.

    Returns
    -------
    ETLResult
        Counts, paths, upload totals, and any errors.

    Example
    -------
    >>> result = run_weather_etl()
    >>> print(result.summary())
    ETL complete — Bronze:5 Silver:5 Gold:5 | Azure uploads: Silver=1 Gold=2
    """
    result = ETLResult(started_at=utc_now_iso())
    t_start = time.time()

    # ── Resolve paths ─────────────────────────────────────────────────────────
    b_dir = bronze_dir or PROCESSED_BRONZE_DIR
    s_dir = silver_dir or PROCESSED_SILVER_DIR
    g_dir = gold_dir   or PROCESSED_GOLD_DIR
    result.bronze_path = b_dir
    result.silver_path = s_dir
    result.gold_path   = g_dir

    # ── Resolve input files ───────────────────────────────────────────────────
    if input_paths is None:
        raw_files = list_json_files(RAW_WEATHER_DIR)
        logger.info("Input: %d JSON files from %s", len(raw_files), RAW_WEATHER_DIR)
    else:
        raw_files = [Path(p) for p in input_paths]
        logger.info("Input: %d JSON file(s) provided explicitly", len(raw_files))

    if not raw_files:
        logger.error("No input files found — ETL aborted")
        result.errors.append("No input files found in RAW_WEATHER_DIR")
        result.completed_at = utc_now_iso()
        return result

    # ── Create Spark session ──────────────────────────────────────────────────
    own_spark = spark is None
    if spark is None:
        spark = create_spark_session(app_name="weather-etl")

    try:
        logger.info("=" * 60)
        logger.info("PHASE 4 — Spark ETL: %d input files", len(raw_files))
        logger.info("=" * 60)

        # ── BRONZE ────────────────────────────────────────────────────────────
        logger.info("Building Bronze layer...")
        bronze_df = build_bronze_dataframe(raw_files, spark=spark)

        # Write Bronze: Parquet + JSON — collect() here gives us the row count
        # without a separate count() job.
        _write_parquet(bronze_df, b_dir, "weather_bronze")
        bronze_rows_written = write_dataframe_as_json(bronze_df, b_dir, "weather_bronze")
        # Row count is the length of the JSON file just written
        import json as _json
        result.bronze_rows = len(_json.loads((b_dir / "weather_bronze.json").read_text()))
        logger.info("Bronze: %d rows written to %s", result.bronze_rows, b_dir)

        if result.bronze_rows == 0:
            logger.error("Bronze layer is empty — ETL aborted")
            result.errors.append("Bronze DataFrame has 0 rows")
            result.completed_at = utc_now_iso()
            return result

        # ── SILVER ────────────────────────────────────────────────────────────
        logger.info("Building Silver layer...")
        silver_df = build_silver_dataframe(bronze_df)

        _write_parquet(silver_df, s_dir, "weather_silver")
        # Write a temp JSON just to count rows (cheap: small dataset)
        write_dataframe_as_json(silver_df, s_dir, "weather_silver")
        result.silver_rows = len(_json.loads((s_dir / "weather_silver.json").read_text()))
        logger.info("Silver: %d rows written to %s", result.silver_rows, s_dir)

        # ── GOLD ──────────────────────────────────────────────────────────────
        logger.info("Building Gold layer...")
        gold_df = build_gold_dataframe(silver_df)

        _write_parquet(gold_df, g_dir, "weather_gold")
        _write_gold_json_for_api(gold_df, g_dir)
        result.gold_rows = len(_json.loads((g_dir / "data.json").read_text()))
        logger.info("Gold: %d city-date rows written to %s", result.gold_rows, g_dir)

        # ── AZURE UPLOAD ──────────────────────────────────────────────────────
        if upload_to_azure and settings.azure_configured:
            logger.info("Uploading processed files to Azure Blob Storage...")

            silver_report = upload_directory(
                directory=s_dir,
                container=settings.container_processed,
                blob_prefix="silver",
                extension=".parquet",
            )
            result.uploaded_silver = silver_report.uploaded
            if not silver_report.success:
                result.errors.append(
                    f"Silver upload: {silver_report.failed} file(s) failed"
                )

            gold_report = upload_directory(
                directory=g_dir,
                container=settings.container_gold,
                blob_prefix="gold",
                extension=".parquet",
            )
            result.uploaded_gold = gold_report.uploaded
            if not gold_report.success:
                result.errors.append(
                    f"Gold upload: {gold_report.failed} file(s) failed"
                )

            # Also upload the gold JSON for FastAPI
            gold_json_report = upload_directory(
                directory=g_dir,
                container=settings.container_gold,
                blob_prefix="gold",
                extension=".json",
            )
            result.uploaded_gold += gold_json_report.uploaded

        elif upload_to_azure and not settings.azure_configured:
            logger.warning("Azure not configured — skipping blob upload")
            result.errors.append("Azure upload skipped: AZURE_STORAGE_CONNECTION_STRING not set")

    finally:
        elapsed = time.time() - t_start
        result.completed_at = utc_now_iso()
        logger.info(result.summary())
        logger.info("Total elapsed: %.2f seconds", elapsed)

    return result


# ── Gold JSON writer for FastAPI ──────────────────────────────────────────────

def _write_gold_json_for_api(gold_df: DataFrame, gold_dir: Path) -> Path:
    """
    Write the gold layer as a flat JSON array that FastAPI reads directly.

    The structure matches the WeatherSummary Pydantic schema in
    api/schemas/weather.py, enabling /weather/summary to serve the data
    without a database query.

    Timestamp columns are converted to ISO strings (Spark returns
    datetime objects from collect() which are not JSON-serialisable
    by default json.dumps).

    Parameters
    ----------
    gold_df : DataFrame
    gold_dir : Path

    Returns
    -------
    Path
        Path to the written data.json file.
    """
    gold_dir.mkdir(parents=True, exist_ok=True)
    output_path = gold_dir / "data.json"

    # Convert timestamps to ISO strings before JSON serialisation
    rows = [row.asDict(recursive=True) for row in gold_df.collect()]
    for row in rows:
        for key, val in row.items():
            # datetime.date and datetime.datetime are not JSON-serialisable
            if hasattr(val, "isoformat"):
                row[key] = val.isoformat()

    output_path.write_text(json.dumps(rows, indent=2), encoding="utf-8")
    logger.info("Gold JSON for API: %s (%d rows)", output_path.name, len(rows))
    return output_path


# ── CLI entry point ───────────────────────────────────────────────────────────

def main() -> None:
    """Run the full ETL pipeline from the command line."""
    logger.info("=== Weather ETL Pipeline — Phase 4 ===")
    result = run_weather_etl()

    if result.success:
        logger.info("ETL succeeded.")
        logger.info(result.summary())
    else:
        logger.error("ETL failed.")
        for err in result.errors:
            logger.error("  • %s", err)
        raise SystemExit(1)


if __name__ == "__main__":
    main()

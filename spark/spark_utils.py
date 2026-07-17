"""
spark/spark_utils.py
--------------------
Reusable Apache Spark helper utilities.

Covers:
  • DataFrame schema validation
  • Null / empty checks
  • Safe column casting with error reporting
  • DataFrame row-count logging
  • Partition writer helper

All functions are stateless and accept a SparkSession or DataFrame
as a parameter — no global state, easy to unit test.
"""

import logging
from pathlib import Path
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

logger = logging.getLogger(__name__)


# ── Schema helpers ────────────────────────────────────────────────────────────

def assert_columns_present(df: DataFrame, required_columns: List[str]) -> None:
    """
    Raise ValueError if any of *required_columns* are missing from *df*.

    Parameters
    ----------
    df : DataFrame
    required_columns : List[str]
        Column names that must exist.

    Raises
    ------
    ValueError
        Lists all missing columns in the message.
    """
    existing = set(df.columns)
    missing = [col for col in required_columns if col not in existing]
    if missing:
        raise ValueError(
            f"DataFrame is missing required columns: {missing}. "
            f"Available columns: {sorted(existing)}"
        )


def get_column_types(df: DataFrame) -> Dict[str, str]:
    """
    Return a dict mapping column name → Spark type string.

    Example
    -------
    >>> get_column_types(df)
    {'city': 'StringType', 'temperature': 'DoubleType', ...}
    """
    return {field.name: type(field.dataType).__name__ for field in df.schema.fields}


# ── Null / quality checks ─────────────────────────────────────────────────────

def count_nulls(df: DataFrame) -> Dict[str, int]:
    """
    Return a dict mapping each column to its null count.

    Useful for data quality reporting before writing to a layer.
    """
    null_counts = df.select(
        [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]
    ).collect()[0].asDict()
    return null_counts


def log_dataframe_stats(df: DataFrame, layer_name: str) -> None:
    """
    Log row count and per-column null counts for *df*.

    Parameters
    ----------
    df : DataFrame
    layer_name : str
        Human-readable label (e.g. "bronze", "silver", "gold").
    """
    row_count = df.count()
    null_counts = count_nulls(df)
    null_summary = {col: n for col, n in null_counts.items() if n > 0}

    logger.info("[%s] Row count: %d", layer_name.upper(), row_count)
    if null_summary:
        logger.warning("[%s] Null values detected: %s", layer_name.upper(), null_summary)
    else:
        logger.info("[%s] No null values found.", layer_name.upper())


def is_empty(df: DataFrame) -> bool:
    """Return True if the DataFrame has zero rows."""
    return df.limit(1).count() == 0


# ── Write helpers ─────────────────────────────────────────────────────────────

def write_dataframe_as_json(df: DataFrame, output_dir: Path, filename: str = "data") -> Path:
    """
    Write all rows of *df* as a single pretty-printed JSON file.

    Spark normally writes one file per partition; this collects all rows
    to the driver and writes a single file, which is appropriate for the
    small datasets used in this project (city-level weather aggregates).

    For large datasets (>1M rows) use write_dataframe_partitioned instead.

    Parameters
    ----------
    df : DataFrame
    output_dir : Path
        Directory where the file will be created.
    filename : str
        Output filename without extension. Default: "data".

    Returns
    -------
    Path
        Path to the written file.
    """
    import json

    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"{filename}.json"
    rows = [row.asDict(recursive=True) for row in df.collect()]
    output_path.write_text(json.dumps(rows, indent=2, default=str), encoding="utf-8")
    logger.info("Wrote %d rows -> %s", len(rows), output_path)
    return output_path


def write_dataframe_partitioned(
    df: DataFrame,
    output_dir: Path,
    partition_by: Optional[List[str]] = None,
    file_format: str = "json",
    mode: str = "overwrite",
) -> None:
    """
    Write *df* using Spark's native writer (produces multiple part files).

    Parameters
    ----------
    df : DataFrame
    output_dir : Path
    partition_by : List[str], optional
        Columns to partition by (e.g. ["record_date"]).
    file_format : str
        "json" or "parquet". Default: "json".
    mode : str
        Spark write mode. Default: "overwrite".
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    writer = df.write.mode(mode).format(file_format)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(str(output_dir))
    logger.info("Partitioned write complete -> %s (%s)", output_dir, file_format)


# ── Empty DataFrame factory ───────────────────────────────────────────────────

WEATHER_BRONZE_SCHEMA_STR = (
    "city string, country string, temperature double, feels_like double, "
    "humidity int, pressure int, wind_speed double, wind_deg int, "
    "weather_main string, weather_description string, latitude double, "
    "longitude double, sunrise bigint, sunset bigint, ingested_at string"
)


def empty_bronze_dataframe(spark: SparkSession) -> DataFrame:
    """Return an empty DataFrame with the bronze weather schema."""
    return spark.createDataFrame([], schema=WEATHER_BRONZE_SCHEMA_STR)

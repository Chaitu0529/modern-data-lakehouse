"""
spark/spark_config.py
---------------------
SparkSession factory for the Modern Data Lakehouse project.

Responsibilities
----------------
  • Resolve and pin PYSPARK_PYTHON to Python 3.11 at module import time.
    PySpark 3.5.x workers are incompatible with Python 3.12+; running them
    under 3.13 causes silent "Connection reset" socket errors.
  • Create a local SparkSession with production-appropriate configuration.
  • Suppress noisy Spark/Hadoop log output (INFO → WARN).
  • Lock the session timezone to UTC for consistent timestamp handling.
  • Expose a stop helper for clean shutdown in tests.

Python version strategy
-----------------------
  Driver  : Python 3.13 (whatever invokes this script).
  Workers : Python 3.11, resolved at import time via the Windows 'py'
            launcher or the PATH, then set into PYSPARK_PYTHON /
            PYSPARK_DRIVER_PYTHON before SparkSession is created.
  This split is intentional: the driver only uses PySpark's pure-Python
  API surface (py4j gateway), while workers need to run pyspark's Cython
  extensions that are not yet ported to 3.13.

SparkSession configuration
--------------------------
  master("local[*]")              Use all CPU cores. Override with
                                  SPARK_MASTER env var for cluster mode.
  shuffle.partitions = 4          200 is wasteful for city-scale data
                                  that fits entirely in RAM.
  session.timeZone = UTC          All Open-Meteo timestamps are UTC.
                                  Prevents local-offset surprises when
                                  casting strings to TimestampType.
  parquet.compression.codec       Snappy balances speed and file size.
"""

import logging
import os
import shutil
import subprocess
import sys
import tempfile
from typing import Optional

logger = logging.getLogger(__name__)


# ── Resolve Python 3.11 and pin env vars at module import ────────────────────
# This MUST happen before any SparkSession.builder call; setting env vars
# inside create_spark_session() is too late if a session already exists.

def _find_python311() -> str:
    """
    Return the path to a Python 3.11 interpreter.

    Search order:
      1. PYSPARK_PYTHON already set in environment — honour it.
      2. Current interpreter is < 3.12 — use it directly.
      3. Windows 'py' launcher: py -3.11 -c "import sys; print(sys.executable)"
      4. python3.11 on PATH (Linux / macOS / WSL).
      5. Fall back to current interpreter with a warning.
    """
    # 1. Already explicitly set
    explicit = os.environ.get("PYSPARK_PYTHON", "").strip()
    if explicit:
        return explicit

    # 2. Current interpreter is compatible
    if sys.version_info < (3, 12):
        return sys.executable

    # 3. Windows py launcher
    py_launcher = shutil.which("py")
    if py_launcher:
        try:
            out = subprocess.check_output(
                [py_launcher, "-3.11", "-c", "import sys; print(sys.executable)"],
                timeout=5,
                text=True,
                stderr=subprocess.DEVNULL,
            ).strip()
            if out and os.path.isfile(out):
                return out
        except Exception:
            pass

    # 4. python3.11 on PATH
    py311 = shutil.which("python3.11")
    if py311:
        return py311

    # 5. Fallback — will likely fail for 3.13 workers
    logger.warning(
        "Python 3.11 not found. PySpark 3.5 workers are incompatible with "
        "Python %d.%d. Set PYSPARK_PYTHON=<path_to_python3.11> to fix this.",
        sys.version_info.major,
        sys.version_info.minor,
    )
    return sys.executable


# Set worker Python at import time — before any SparkSession is touched.
_WORKER_PYTHON = _find_python311()
os.environ["PYSPARK_PYTHON"] = _WORKER_PYTHON
# Driver Python stays as the calling interpreter (Python 3.13 is fine here).
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

# ── Windows: set HADOOP_HOME so Spark's local FS operations don't fail ────────
# On Windows, Spark's Hadoop layer requires HADOOP_HOME even in local mode.
# We point it at a minimal stub directory (just needs to exist).
# This eliminates the "HADOOP_HOME unset" FileNotFoundException on Windows.
if sys.platform == "win32" and not os.environ.get("HADOOP_HOME"):
    _hadoop_stub = os.path.join(tempfile.gettempdir(), "spark_hadoop_stub")
    _hadoop_bin = os.path.join(_hadoop_stub, "bin")
    os.makedirs(_hadoop_bin, exist_ok=True)
    os.environ["HADOOP_HOME"] = _hadoop_stub
    os.environ["PATH"] = _hadoop_bin + os.pathsep + os.environ.get("PATH", "")
    logger.debug("HADOOP_HOME set to stub: %s", _hadoop_stub)

logger.debug("PYSPARK_PYTHON        = %s", os.environ["PYSPARK_PYTHON"])
logger.debug("PYSPARK_DRIVER_PYTHON = %s", os.environ["PYSPARK_DRIVER_PYTHON"])


# ── SparkSession factory ──────────────────────────────────────────────────────

def create_spark_session(
    app_name: str = "modern-data-lakehouse",
    master: Optional[str] = None,
    log_level: str = "WARN",
) -> "pyspark.sql.SparkSession":
    """
    Create and return a configured SparkSession.

    If a session with the same app_name already exists (e.g. during tests),
    it is reused rather than creating a second one — SparkSession.builder
    calls getOrCreate() which returns the existing active session.

    Parameters
    ----------
    app_name : str
        Spark application name shown in the Spark UI. Default: modern-data-lakehouse.
    master : str, optional
        Spark master URL. Defaults to SPARK_MASTER env var, then "local[*]".
    log_level : str
        Log level for Spark's internal loggers. "WARN" keeps the console
        clean during normal runs. Use "INFO" for debugging Spark internals.

    Returns
    -------
    SparkSession
        Active, configured SparkSession.

    Example
    -------
    >>> spark = create_spark_session(app_name="weather-etl")
    >>> df = spark.read.json("data/raw/weather/*.json")
    """
    from pyspark.sql import SparkSession

    spark_master = master or os.environ.get("SPARK_MASTER", "local[*]")

    spark = (
        SparkSession.builder
        .master(spark_master)
        .appName(app_name)
        # ── Performance ───────────────────────────────────────────────────────
        # 4 shuffle partitions is correct for city-scale data (< 10k rows).
        # Default 200 creates empty tasks and wastes task-scheduling overhead.
        .config("spark.sql.shuffle.partitions", "4")
        # ── Timestamps ───────────────────────────────────────────────────────
        # All Open-Meteo timestamps are UTC. Lock the session to UTC so that
        # to_timestamp() and date arithmetic produce deterministic results
        # regardless of the machine's local timezone.
        .config("spark.sql.session.timeZone", "UTC")
        # ── Parquet ───────────────────────────────────────────────────────────
        # Snappy gives good compression with fast codec — appropriate for
        # the small files produced by this pipeline.
        .config("spark.sql.parquet.compression.codec", "snappy")
        # ── JVM compatibility (JDK 17+) ───────────────────────────────────────
        # Spark's Kryo serialiser and Arrow integration access internal JDK
        # modules that are sealed in JDK 17+. These flags re-open them.
        .config(
            "spark.driver.extraJavaOptions",
            "--add-opens=java.base/javax.security.auth=ALL-UNNAMED "
            "--add-opens=java.base/java.nio=ALL-UNNAMED "
            "--add-opens=java.base/java.lang=ALL-UNNAMED",
        )
        .getOrCreate()
    )

    # Suppress noisy Spark internal log lines from the console.
    spark.sparkContext.setLogLevel(log_level)

    logger.info(
        "SparkSession ready: app=%s  master=%s  Spark=%s  worker_python=%s",
        app_name, spark_master, spark.version, _WORKER_PYTHON,
    )
    return spark


def stop_spark_session(spark: "pyspark.sql.SparkSession") -> None:
    """
    Gracefully stop a SparkSession and release all resources.

    Safe to call even if the session is already stopped or None.
    Used in pytest fixtures to clean up between test sessions.

    Parameters
    ----------
    spark : SparkSession
        The session to stop.
    """
    if spark is None:
        return
    try:
        spark.stop()
        logger.info("SparkSession stopped.")
    except Exception as exc:
        logger.warning("Error stopping SparkSession: %s", exc)

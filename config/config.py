"""
config/config.py
----------------
Filesystem path constants for the entire project.

All other modules import from here instead of constructing paths
themselves. This single source of truth means renaming a directory
requires one change, not a grep across twenty files.
"""

from pathlib import Path

# ── Root ──────────────────────────────────────────────────────────────────────
# Resolves to the project root regardless of where Python is invoked from.
BASE_DIR: Path = Path(__file__).resolve().parent.parent

# ── Data directories (local development) ─────────────────────────────────────
DATA_DIR: Path = BASE_DIR / "data"
RAW_DIR: Path = DATA_DIR / "raw"
PROCESSED_DIR: Path = DATA_DIR / "processed"
GOLD_DIR: Path = DATA_DIR / "gold"

# Raw sub-directory where weather JSON files land before blob upload
RAW_WEATHER_DIR: Path = RAW_DIR / "weather"

# Processed sub-directories (mirrors medallion layers)
PROCESSED_BRONZE_DIR: Path = PROCESSED_DIR / "bronze"
PROCESSED_SILVER_DIR: Path = PROCESSED_DIR / "silver"
PROCESSED_GOLD_DIR: Path = PROCESSED_DIR / "gold"

# ── Logs ──────────────────────────────────────────────────────────────────────
LOGS_DIR: Path = BASE_DIR / "logs"

# ── Spark ─────────────────────────────────────────────────────────────────────
SPARK_DIR: Path = BASE_DIR / "spark"

# ── Snowflake SQL scripts ─────────────────────────────────────────────────────
SNOWFLAKE_DIR: Path = BASE_DIR / "snowflake"

# ── Dashboard export output ───────────────────────────────────────────────────
DASHBOARD_DIR: Path = BASE_DIR / "dashboard"

# ── Ensure critical local directories exist on import ────────────────────────
for _dir in (
    RAW_WEATHER_DIR,
    PROCESSED_BRONZE_DIR,
    PROCESSED_SILVER_DIR,
    PROCESSED_GOLD_DIR,
    LOGS_DIR,
):
    _dir.mkdir(parents=True, exist_ok=True)

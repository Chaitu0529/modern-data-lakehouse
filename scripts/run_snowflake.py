"""
scripts/run_snowflake.py
-------------------------
CLI entry point for the Snowflake pipeline (Phase 5).

Runs the full sequence:
  1. Connects to Snowflake using credentials from .env
  2. Executes DDL: warehouse, database, schema, file format, stage, tables, views
  3. Verifies Azure Blob stages are reachable
  4. COPY INTO WEATHER_SILVER from processed/ container
  5. COPY INTO WEATHER_GOLD   from gold/ container
  6. Verifies row counts in both tables
  7. Prints a formatted summary

Usage
-----
    python scripts/run_snowflake.py                     # full run
    python scripts/run_snowflake.py --no-ddl            # skip DDL, reload only
    python scripts/run_snowflake.py --gold-only         # skip silver, load gold
    python scripts/run_snowflake.py --dry-run           # validate config only

Prerequisites
-------------
  • SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD set in .env
  • Azure Blob containers processed/ and gold/ have Parquet files uploaded
    (run scripts/extract_weather.py + py -3.11 scripts/_run_etl.py first)
  • SAS token added to snowflake/create_stage.sql before DDL run
"""

import argparse
import sys
from pathlib import Path

# Ensure project root is importable regardless of where this script is run from
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from config.settings import settings
from scripts.utils import get_logger
from scripts.snowflake_loader import run_snowflake_pipeline

logger = get_logger("run_snowflake")
SEP = "=" * 60


def parse_args():
    parser = argparse.ArgumentParser(
        description="Modern Data Lakehouse — Snowflake pipeline runner"
    )
    parser.add_argument(
        "--no-ddl",
        action="store_true",
        help="Skip DDL scripts. Use when the warehouse is already set up.",
    )
    parser.add_argument(
        "--gold-only",
        action="store_true",
        help="Only load WEATHER_GOLD. Skip WEATHER_SILVER.",
    )
    parser.add_argument(
        "--no-verify-stages",
        action="store_true",
        help="Skip LIST @stage verification before loading.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate credentials and configuration only. Do not connect.",
    )
    return parser.parse_args()


def main():
    args = parse_args()

    print(SEP)
    print("PHASE 5 — Snowflake Pipeline")
    print(SEP)
    print(f"  Account   : {settings.snowflake_account or '(not set)'}")
    print(f"  User      : {settings.snowflake_user or '(not set)'}")
    print(f"  Database  : {settings.snowflake_database}")
    print(f"  Schema    : {settings.snowflake_schema}")
    print(f"  Warehouse : {settings.snowflake_warehouse}")
    print(f"  Run DDL   : {not args.no_ddl}")
    print(f"  Load Gold : True")
    print(f"  Load Silver: {not args.gold_only}")
    print()

    # ── Dry run: just validate ────────────────────────────────────────────────
    if args.dry_run:
        if settings.snowflake_configured:
            print("  Credentials : CONFIGURED")
        else:
            print("  Credentials : NOT CONFIGURED")
            print()
            print("  Set SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD in .env")
            sys.exit(1)
        print()
        print("Dry run complete — no connection made.")
        sys.exit(0)

    # ── Live run ──────────────────────────────────────────────────────────────
    logger.info("Starting Snowflake pipeline...")
    result = run_snowflake_pipeline(
        run_ddl=not args.no_ddl,
        load_silver=not args.gold_only,
        load_gold=True,
        verify_stages=not args.no_verify_stages,
    )

    print()
    print(SEP)
    print("RESULT SUMMARY")
    print(SEP)
    print(f"  Success        : {result.success}")
    print(f"  Silver rows    : {result.silver_rows}")
    print(f"  Gold rows      : {result.gold_rows}")
    print(f"  DDL scripts    : {len(result.ddl_executed)}")
    print(f"  Started at     : {result.started_at}")
    print(f"  Completed at   : {result.completed_at}")

    if result.ddl_executed:
        print()
        print("  DDL executed:")
        for script in result.ddl_executed:
            print(f"    OK  {script}")

    if result.errors:
        print()
        print(f"  Errors ({len(result.errors)}):")
        for err in result.errors:
            print(f"    !   {err}")

    print()
    if result.success:
        print("Snowflake pipeline completed successfully.")
        sys.exit(0)
    else:
        print("Snowflake pipeline encountered errors — check logs/snowflake_loader.log")
        sys.exit(1)


if __name__ == "__main__":
    main()

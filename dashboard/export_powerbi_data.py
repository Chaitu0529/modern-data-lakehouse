"""
dashboard/export_powerbi_data.py
---------------------------------
Phase 7 — Power BI data export.

Reads the gold-layer data.json and exports a CSV that Power BI Desktop
can import directly via "Get Data → Text/CSV".

Exported columns match the Power BI schema defined in powerbi_schema.json:
  city, city_normalized, record_date,
  avg_temperature_celsius, avg_humidity_pct, avg_wind_speed_kmh,
  total_precipitation_mm, avg_pressure_msl_hpa,
  max_temperature_celsius, min_temperature_celsius,
  dominant_weather_code, dominant_wind_category, observation_count

Usage
-----
    python dashboard/export_powerbi_data.py
    python dashboard/export_powerbi_data.py --output dashboard/weather_export.csv

Power BI connection alternative
--------------------------------
You can also connect Power BI directly to Snowflake:
  1. Home → Get Data → Snowflake
  2. Server:   <account>.snowflakecomputing.com
  3. Database: WEATHER_LAKEHOUSE
  4. Warehouse: COMPUTE_WH
  5. Import mode → select WEATHER_GOLD or V_DAILY_SUMMARY view

See docs/setup.md for Power BI dashboard instructions.
"""

import argparse
import csv
import json
import sys
from pathlib import Path

# ── Paths ─────────────────────────────────────────────────────────────────────
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_GOLD_JSON = _PROJECT_ROOT / "data" / "processed" / "gold" / "data.json"
_DEFAULT_OUTPUT    = _PROJECT_ROOT / "dashboard" / "weather_powerbi_export.csv"

# Columns exported to the CSV (in order)
_EXPORT_COLUMNS = [
    "city",
    "city_normalized",
    "record_date",
    "avg_temperature_celsius",
    "avg_relative_humidity_pct",
    "avg_wind_speed_kmh",
    "max_wind_speed_kmh",
    "total_precipitation_mm",
    "avg_pressure_msl_hpa",
    "avg_cloud_cover_pct",
    "max_temperature_celsius",
    "min_temperature_celsius",
    "stddev_temperature",
    "avg_apparent_temp_celsius",
    "dominant_weather_code",
    "dominant_wind_category",
    "observation_count",
    "country",
    "country_code",
]


def export_to_csv(
    gold_json_path: Path = _DEFAULT_GOLD_JSON,
    output_path: Path = _DEFAULT_OUTPUT,
) -> int:
    """
    Export gold-layer JSON to a Power BI-ready CSV.

    Parameters
    ----------
    gold_json_path : Path
        Path to data.json (gold layer output from the ETL pipeline).
    output_path : Path
        Destination CSV path.

    Returns
    -------
    int
        Number of rows exported.
    """
    if not gold_json_path.exists():
        print(f"ERROR: Gold JSON not found: {gold_json_path}", file=sys.stderr)
        print("Run the ETL pipeline first: python -m spark.transform_weather", file=sys.stderr)
        sys.exit(1)

    rows = json.loads(gold_json_path.read_text(encoding="utf-8"))
    if not rows:
        print("WARNING: Gold JSON is empty — nothing to export.", file=sys.stderr)
        return 0

    output_path.parent.mkdir(parents=True, exist_ok=True)

    with open(output_path, "w", newline="", encoding="utf-8-sig") as f:
        # utf-8-sig adds BOM so Excel opens it correctly without encoding issues
        writer = csv.DictWriter(f, fieldnames=_EXPORT_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    print(f"Exported {len(rows)} rows → {output_path}")
    return len(rows)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Export gold-layer weather data to CSV for Power BI",
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=_DEFAULT_GOLD_JSON,
        help=f"Path to data.json (default: {_DEFAULT_GOLD_JSON})",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=_DEFAULT_OUTPUT,
        help=f"Destination CSV (default: {_DEFAULT_OUTPUT})",
    )
    args = parser.parse_args()

    count = export_to_csv(gold_json_path=args.input, output_path=args.output)
    print(f"Done. {count} rows written to {args.output}")
    print()
    print("Next steps — Power BI Desktop:")
    print("  1. Home → Get Data → Text/CSV")
    print(f"  2. Select: {args.output}")
    print("  3. Transform: set record_date as Date type")
    print("  4. Build visuals:")
    print("     • Card:        avg_temperature_celsius (current temp)")
    print("     • Gauge:       avg_relative_humidity_pct")
    print("     • Line chart:  record_date vs avg_temperature_celsius by city")
    print("     • Bar chart:   city vs avg_wind_speed_kmh")
    print("     • Map:         city (if lat/lon added)")
    print()
    print("Or connect directly to Snowflake:")
    print("  Home → Get Data → Snowflake → WEATHER_LAKEHOUSE → V_DAILY_SUMMARY")


if __name__ == "__main__":
    main()

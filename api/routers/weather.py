"""
api/routers/weather.py
-----------------------
Weather endpoints for the Modern Data Lakehouse API.

Endpoints:
  GET /weather/health            — liveness check
  GET /weather/summary           — full gold-layer summary (all cities)
  GET /weather/summary/{city}    — single city summary
  GET /weather/cities            — list of available cities
"""

import json
from pathlib import Path
from typing import List, Optional

from fastapi import APIRouter, HTTPException

from api.schemas.weather import WeatherSummary

router = APIRouter(prefix="/weather", tags=["weather"])

# Gold JSON written by spark/transform_weather.py → _write_gold_json_for_api()
_GOLD_JSON = Path("data/processed/gold/data.json")


def _load_latest_summary() -> List[WeatherSummary]:
    """
    Load the gold-layer weather summary from disk.

    Raises HTTPException 404 if the file has not been generated yet
    (i.e. the ETL pipeline has not run).
    """
    if not _GOLD_JSON.exists():
        raise HTTPException(
            status_code=404,
            detail=(
                "No weather summary found. "
                "Run the ETL pipeline first: python -m spark.transform_weather"
            ),
        )
    try:
        payload = json.loads(_GOLD_JSON.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        raise HTTPException(status_code=500, detail=f"Failed to parse weather data: {exc}")

    return [WeatherSummary(**item) for item in payload]


@router.get("/health", summary="Weather API liveness")
def weather_health():
    """Check whether the weather router is up and the gold JSON exists."""
    data_ready = _GOLD_JSON.exists()
    return {
        "status": "ok",
        "message": "Weather API ready",
        "data_available": data_ready,
    }


@router.get("/summary", response_model=List[WeatherSummary], summary="All cities summary")
def get_weather_summary() -> List[WeatherSummary]:
    """Return the latest gold-layer weather aggregates for all cities."""
    return _load_latest_summary()


@router.get("/cities", summary="List available cities")
def get_cities() -> List[str]:
    """Return a sorted list of city names available in the latest run."""
    summaries = _load_latest_summary()
    return sorted({s.city for s in summaries})


@router.get("/summary/{city}", response_model=WeatherSummary, summary="Single city summary")
def get_city_summary(city: str) -> WeatherSummary:
    """
    Return the latest gold-layer weather summary for a single city.

    The city name is case-insensitive (e.g. 'london', 'London', 'LONDON').
    """
    summaries = _load_latest_summary()
    city_lower = city.strip().lower()
    for summary in summaries:
        if summary.city.lower() == city_lower or summary.city_normalized == city_lower:
            return summary
    raise HTTPException(
        status_code=404,
        detail=f"City '{city}' not found. Available: {[s.city for s in summaries]}",
    )

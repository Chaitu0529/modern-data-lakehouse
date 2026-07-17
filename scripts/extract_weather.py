"""
scripts/extract_weather.py
---------------------------
Ingests live weather data from the Open-Meteo API and writes
timestamped JSON files to data/raw/weather/.

Open-Meteo is a free weather API (no API key required) that provides:
  • Current weather conditions
  • Hourly and daily forecasts
  • Historical data

This module performs two-step ingestion:
  1. Geocoding: resolve city name → (latitude, longitude, country code)
  2. Weather fetch: retrieve current weather for that location

All API calls include retry logic with exponential backoff.
All responses are validated before being written to disk.

Usage
-----
From Python:
    >>> from scripts.extract_weather import ingest_weather
    >>> from config.settings import settings
    >>> files = ingest_weather(cities=settings.cities)
    >>> print(f"Ingested {len(files)} weather records")

From command line:
    $ python -m scripts.extract_weather

Environment variables
---------------------
CITIES : comma-separated list of city names (default: London,Paris,New York,Tokyo,Mumbai)
API_BASE_URL : Open-Meteo base URL (default: https://api.open-meteo.com/v1)
"""

import json
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple, Union

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config.config import RAW_WEATHER_DIR
from config.settings import settings
from scripts.utils import get_logger, safe_city_name, utc_now_compact, utc_now_iso

# ── Constants ─────────────────────────────────────────────────────────────────

GEOCODING_BASE_URL = "https://geocoding-api.open-meteo.com/v1/search"
WEATHER_BASE_URL = "https://api.open-meteo.com/v1/forecast"

# Weather variables to request from the API (current conditions)
CURRENT_WEATHER_PARAMS = [
    "temperature_2m",             # Air temperature at 2m height (°C)
    "relative_humidity_2m",       # Relative humidity at 2m (%)
    "apparent_temperature",       # Feels-like temperature (°C)
    "precipitation",              # Precipitation (mm)
    "weather_code",               # WMO weather interpretation code
    "cloud_cover",                # Cloud cover percentage (%)
    "pressure_msl",               # Atmospheric pressure at mean sea level (hPa)
    "surface_pressure",           # Surface pressure (hPa)
    "wind_speed_10m",             # Wind speed at 10m height (km/h)
    "wind_direction_10m",         # Wind direction at 10m (degrees)
]

# HTTP timeout for all API requests (seconds)
REQUEST_TIMEOUT = 20

# Retry configuration (transient failures only: 429, 500, 502, 503, 504)
MAX_RETRIES = 3
RETRY_BACKOFF_FACTOR = 1  # Wait 1s, 2s, 4s between retries

logger = get_logger(__name__, "extract_weather.log")


# ── Data models ───────────────────────────────────────────────────────────────

@dataclass
class GeoLocation:
    """Geocoded location returned by Open-Meteo geocoding API."""
    city: str
    latitude: float
    longitude: float
    country: str
    country_code: str
    timezone: str


@dataclass
class WeatherRecord:
    """Normalized weather record ready for storage."""
    city: str
    city_normalized: str
    country: str
    country_code: str
    latitude: float
    longitude: float
    timezone: str
    timestamp: str  # ISO-8601 observation time from API
    ingested_at: str  # ISO-8601 pipeline ingestion time (UTC)

    # Current weather conditions
    temperature_celsius: Optional[float]
    apparent_temperature_celsius: Optional[float]
    relative_humidity_pct: Optional[int]
    precipitation_mm: Optional[float]
    weather_code: Optional[int]
    cloud_cover_pct: Optional[int]
    pressure_msl_hpa: Optional[float]
    surface_pressure_hpa: Optional[float]
    wind_speed_kmh: Optional[float]
    wind_direction_deg: Optional[int]

    def to_dict(self) -> Dict:
        """Convert to a JSON-serializable dict."""
        return {
            "city": self.city,
            "city_normalized": self.city_normalized,
            "country": self.country,
            "country_code": self.country_code,
            "latitude": self.latitude,
            "longitude": self.longitude,
            "timezone": self.timezone,
            "timestamp": self.timestamp,
            "ingested_at": self.ingested_at,
            "temperature_celsius": self.temperature_celsius,
            "apparent_temperature_celsius": self.apparent_temperature_celsius,
            "relative_humidity_pct": self.relative_humidity_pct,
            "precipitation_mm": self.precipitation_mm,
            "weather_code": self.weather_code,
            "cloud_cover_pct": self.cloud_cover_pct,
            "pressure_msl_hpa": self.pressure_msl_hpa,
            "surface_pressure_hpa": self.surface_pressure_hpa,
            "wind_speed_kmh": self.wind_speed_kmh,
            "wind_direction_deg": self.wind_direction_deg,
        }


# ── HTTP session factory ──────────────────────────────────────────────────────

def _create_session() -> requests.Session:
    """
    Return a requests.Session with automatic retry logic.

    Retries on:
      • Connection errors
      • Timeouts
      • HTTP 429 (rate limit), 500, 502, 503, 504 (server errors)

    Does NOT retry on:
      • 4xx client errors (except 429)
      • Successful responses (2xx, 3xx)
    """
    session = requests.Session()
    retry_strategy = Retry(
        total=MAX_RETRIES,
        backoff_factor=RETRY_BACKOFF_FACTOR,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


# ── Step 1: Geocoding ─────────────────────────────────────────────────────────

def geocode_city(city: str, session: Optional[requests.Session] = None) -> Optional[GeoLocation]:
    """
    Resolve a city name to (latitude, longitude, country, timezone) using Open-Meteo geocoding API.

    Parameters
    ----------
    city : str
        City name (e.g. "London", "New York", "Tokyo").
    session : requests.Session, optional
        HTTP session with retry logic. If None, creates a new one.

    Returns
    -------
    GeoLocation | None
        Geocoded location or None if city not found or API fails.

    Raises
    ------
    Does NOT raise exceptions — returns None on failure and logs the error.
    """
    if session is None:
        session = _create_session()

    params = {
        "name": city,
        "count": 1,
        "language": "en",
        "format": "json",
    }

    try:
        logger.debug("Geocoding city: %s", city)
        response = session.get(GEOCODING_BASE_URL, params=params, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        payload = response.json()

        if "results" not in payload or not payload["results"]:
            logger.warning("City not found: %s (no results in geocoding response)", city)
            return None

        result = payload["results"][0]
        location = GeoLocation(
            city=result.get("name", city),
            latitude=result["latitude"],
            longitude=result["longitude"],
            country=result.get("country", ""),
            country_code=result.get("country_code", ""),
            timezone=result.get("timezone", "UTC"),
        )
        logger.info("Geocoded %s → lat=%.4f, lon=%.4f (%s)", city, location.latitude, location.longitude, location.country)
        return location

    except requests.exceptions.RequestException as exc:
        logger.error("Geocoding failed for %s: %s", city, exc)
        return None
    except (KeyError, ValueError) as exc:
        logger.error("Invalid geocoding response for %s: %s", city, exc)
        return None


# ── Step 2: Weather fetch ─────────────────────────────────────────────────────

def fetch_current_weather(location: GeoLocation, session: Optional[requests.Session] = None) -> Optional[WeatherRecord]:
    """
    Fetch current weather conditions for a geocoded location.

    Parameters
    ----------
    location : GeoLocation
        Geocoded location with latitude, longitude, and timezone.
    session : requests.Session, optional
        HTTP session with retry logic. If None, creates a new one.

    Returns
    -------
    WeatherRecord | None
        Normalized weather record or None if API fails.

    Raises
    ------
    Does NOT raise exceptions — returns None on failure and logs the error.
    """
    if session is None:
        session = _create_session()

    params = {
        "latitude": location.latitude,
        "longitude": location.longitude,
        "current": ",".join(CURRENT_WEATHER_PARAMS),
        "timezone": location.timezone,
    }

    try:
        logger.debug("Fetching weather for %s (%.4f, %.4f)", location.city, location.latitude, location.longitude)
        response = session.get(WEATHER_BASE_URL, params=params, timeout=REQUEST_TIMEOUT)
        response.raise_for_status()
        payload = response.json()

        if "error" in payload and payload["error"]:
            logger.error("Weather API error for %s: %s", location.city, payload.get("reason", "Unknown error"))
            return None

        if "current" not in payload:
            logger.error("Invalid weather response for %s: missing 'current' key", location.city)
            return None

        current = payload["current"]
        record = WeatherRecord(
            city=location.city,
            city_normalized=safe_city_name(location.city),
            country=location.country,
            country_code=location.country_code,
            latitude=location.latitude,
            longitude=location.longitude,
            timezone=location.timezone,
            timestamp=current.get("time", ""),
            ingested_at=utc_now_iso(),
            temperature_celsius=current.get("temperature_2m"),
            apparent_temperature_celsius=current.get("apparent_temperature"),
            relative_humidity_pct=current.get("relative_humidity_2m"),
            precipitation_mm=current.get("precipitation"),
            weather_code=current.get("weather_code"),
            cloud_cover_pct=current.get("cloud_cover"),
            pressure_msl_hpa=current.get("pressure_msl"),
            surface_pressure_hpa=current.get("surface_pressure"),
            wind_speed_kmh=current.get("wind_speed_10m"),
            wind_direction_deg=current.get("wind_direction_10m"),
        )

        logger.info(
            "Weather fetched for %s: temp=%.1f°C, humidity=%d%%, wind=%.1f km/h",
            location.city,
            record.temperature_celsius or 0.0,
            record.relative_humidity_pct or 0,
            record.wind_speed_kmh or 0.0,
        )
        return record

    except requests.exceptions.RequestException as exc:
        logger.error("Weather fetch failed for %s: %s", location.city, exc)
        return None
    except (KeyError, ValueError) as exc:
        logger.error("Invalid weather response for %s: %s", location.city, exc)
        return None


# ── Storage ───────────────────────────────────────────────────────────────────

def save_weather_record(record: WeatherRecord, output_dir: Path) -> Path:
    """
    Write a WeatherRecord to a timestamped JSON file.

    Parameters
    ----------
    record : WeatherRecord
    output_dir : Path
        Directory where the file will be written.

    Returns
    -------
    Path
        Path to the written file.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    timestamp = utc_now_compact()
    filename = f"{record.city_normalized}_{timestamp}.json"
    output_path = output_dir / filename

    output_path.write_text(json.dumps(record.to_dict(), indent=2), encoding="utf-8")
    logger.debug("Saved weather record → %s", output_path)
    return output_path


# ── Main ingestion orchestrator ───────────────────────────────────────────────

def ingest_weather(
    cities: Optional[Iterable[str]] = None,
    output_dir: Optional[Union[str, Path]] = None,
) -> Tuple[List[Path], List[str]]:
    """
    Ingest current weather data for multiple cities.

    Orchestrates the full pipeline:
      1. Geocode each city to lat/lon
      2. Fetch current weather for each location
      3. Write timestamped JSON files to data/raw/weather/

    Parameters
    ----------
    cities : Iterable[str], optional
        List of city names to ingest. Defaults to settings.cities.
    output_dir : str | Path, optional
        Directory where JSON files will be written. Defaults to data/raw/weather/.

    Returns
    -------
    Tuple[List[Path], List[str]]
        (successfully saved file paths, list of failed city names)

    Example
    -------
    >>> files, failures = ingest_weather(cities=["London", "Paris", "Tokyo"])
    >>> print(f"Success: {len(files)}, Failures: {len(failures)}")
    """
    if cities is None:
        cities = settings.cities

    destination = Path(output_dir) if output_dir else RAW_WEATHER_DIR
    destination.mkdir(parents=True, exist_ok=True)

    session = _create_session()
    saved_files: List[Path] = []
    failed_cities: List[str] = []

    logger.info("Starting weather ingestion for %d cities", len(list(cities)))
    start_time = time.time()

    for city in cities:
        logger.info("Processing city: %s", city)

        # Step 1: Geocode
        location = geocode_city(city, session=session)
        if location is None:
            logger.warning("Skipping %s — geocoding failed", city)
            failed_cities.append(city)
            continue

        # Step 2: Fetch weather
        record = fetch_current_weather(location, session=session)
        if record is None:
            logger.warning("Skipping %s — weather fetch failed", city)
            failed_cities.append(city)
            continue

        # Step 3: Save
        output_path = save_weather_record(record, destination)
        saved_files.append(output_path)

    elapsed = time.time() - start_time
    logger.info(
        "Ingestion complete: %d success, %d failures, %.2fs elapsed",
        len(saved_files),
        len(failed_cities),
        elapsed,
    )

    if failed_cities:
        logger.warning("Failed cities: %s", ", ".join(failed_cities))

    return saved_files, failed_cities


# ── CLI entry point ───────────────────────────────────────────────────────────

def main():
    """Command-line entry point for standalone execution."""
    logger.info("=== Weather Ingestion — Open-Meteo API ===")
    logger.info("Cities: %s", ", ".join(settings.cities))
    logger.info("Output directory: %s", RAW_WEATHER_DIR)

    files, failures = ingest_weather()

    if files:
        logger.info("Saved files:")
        for file in files:
            logger.info("  • %s", file.name)

    if failures:
        logger.error("Failed to ingest: %s", ", ".join(failures))
        exit(1)
    else:
        logger.info("All cities ingested successfully.")
        exit(0)


if __name__ == "__main__":
    main()

"""
tests/test_extract_weather.py
------------------------------
Unit tests for scripts/extract_weather.py.

Tests are fully offline — no real HTTP calls are made.
All Open-Meteo API responses are mocked so the test suite
runs in CI without network access.

Test coverage:
  • URL and parameter construction
  • Geocoding success path
  • Geocoding city-not-found path
  • Geocoding HTTP error path
  • Weather fetch success path
  • Weather API error flag in response
  • Weather missing 'current' key
  • Weather fetch HTTP error
  • Record normalization (all fields correct)
  • to_dict() round-trip
  • save_weather_record file writing
  • ingest_weather full happy path (mocked)
  • ingest_weather partial failure (one city fails geocoding)
  • ingest_weather all cities fail
"""

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from scripts.extract_weather import (
    GeoLocation,
    WeatherRecord,
    fetch_current_weather,
    geocode_city,
    ingest_weather,
    save_weather_record,
)


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def sample_geo_location() -> GeoLocation:
    return GeoLocation(
        city="London",
        latitude=51.5085,
        longitude=-0.1257,
        country="United Kingdom",
        country_code="GB",
        timezone="Europe/London",
    )


@pytest.fixture
def sample_weather_record(sample_geo_location) -> WeatherRecord:
    return WeatherRecord(
        city="London",
        city_normalized="london",
        country="United Kingdom",
        country_code="GB",
        latitude=51.5085,
        longitude=-0.1257,
        timezone="Europe/London",
        timestamp="2024-07-01T15:30",
        ingested_at="2024-07-01T15:30:00+00:00",
        temperature_celsius=22.5,
        apparent_temperature_celsius=21.0,
        relative_humidity_pct=58,
        precipitation_mm=0.0,
        weather_code=0,
        cloud_cover_pct=10,
        pressure_msl_hpa=1013.2,
        surface_pressure_hpa=1012.5,
        wind_speed_kmh=15.3,
        wind_direction_deg=270,
    )


@pytest.fixture
def geocoding_api_response() -> dict:
    return {
        "results": [
            {
                "name": "London",
                "latitude": 51.5085,
                "longitude": -0.1257,
                "country": "United Kingdom",
                "country_code": "GB",
                "timezone": "Europe/London",
            }
        ]
    }


@pytest.fixture
def weather_api_response() -> dict:
    return {
        "latitude": 51.5085,
        "longitude": -0.1257,
        "timezone": "Europe/London",
        "current": {
            "time": "2024-07-01T15:30",
            "temperature_2m": 22.5,
            "apparent_temperature": 21.0,
            "relative_humidity_2m": 58,
            "precipitation": 0.0,
            "weather_code": 0,
            "cloud_cover": 10,
            "pressure_msl": 1013.2,
            "surface_pressure": 1012.5,
            "wind_speed_10m": 15.3,
            "wind_direction_10m": 270,
        },
    }


def _make_mock_response(status_code: int, json_body: dict) -> MagicMock:
    """Return a mock requests.Response object."""
    mock_resp = MagicMock()
    mock_resp.status_code = status_code
    mock_resp.json.return_value = json_body
    if status_code >= 400:
        from requests.exceptions import HTTPError
        mock_resp.raise_for_status.side_effect = HTTPError(
            f"HTTP {status_code}", response=mock_resp
        )
    else:
        mock_resp.raise_for_status.return_value = None
    return mock_resp


# ── geocode_city ──────────────────────────────────────────────────────────────

class TestGeocodeCity:
    def test_success_returns_geo_location(self, geocoding_api_response):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(200, geocoding_api_response)

        result = geocode_city("London", session=mock_session)

        assert result is not None
        assert isinstance(result, GeoLocation)
        assert result.city == "London"
        assert result.latitude == 51.5085
        assert result.longitude == -0.1257
        assert result.country == "United Kingdom"
        assert result.country_code == "GB"
        assert result.timezone == "Europe/London"

    def test_correct_url_called(self, geocoding_api_response):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(200, geocoding_api_response)

        geocode_city("London", session=mock_session)

        called_url = mock_session.get.call_args[0][0]
        assert "geocoding-api.open-meteo.com" in called_url

    def test_correct_params_sent(self, geocoding_api_response):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(200, geocoding_api_response)

        geocode_city("New York", session=mock_session)

        params = mock_session.get.call_args[1]["params"]
        assert params["name"] == "New York"
        assert params["count"] == 1
        assert params["language"] == "en"

    def test_city_not_found_returns_none(self):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(200, {"results": []})

        result = geocode_city("NonExistentCityXYZ123", session=mock_session)

        assert result is None

    def test_empty_results_key_returns_none(self):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(200, {})

        result = geocode_city("London", session=mock_session)

        assert result is None

    def test_http_error_returns_none(self):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(500, {})

        result = geocode_city("London", session=mock_session)

        assert result is None

    def test_network_exception_returns_none(self):
        from requests.exceptions import ConnectionError as ReqConnectionError
        mock_session = MagicMock()
        mock_session.get.side_effect = ReqConnectionError("Network unreachable")

        result = geocode_city("London", session=mock_session)

        assert result is None

    def test_timeout_returns_none(self):
        from requests.exceptions import Timeout
        mock_session = MagicMock()
        mock_session.get.side_effect = Timeout("Request timed out")

        result = geocode_city("London", session=mock_session)

        assert result is None


# ── fetch_current_weather ─────────────────────────────────────────────────────

class TestFetchCurrentWeather:
    def test_success_returns_weather_record(self, sample_geo_location, weather_api_response):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(200, weather_api_response)

        result = fetch_current_weather(sample_geo_location, session=mock_session)

        assert result is not None
        assert isinstance(result, WeatherRecord)
        assert result.city == "London"
        assert result.city_normalized == "london"
        assert result.temperature_celsius == 22.5
        assert result.apparent_temperature_celsius == 21.0
        assert result.relative_humidity_pct == 58
        assert result.precipitation_mm == 0.0
        assert result.weather_code == 0
        assert result.cloud_cover_pct == 10
        assert result.pressure_msl_hpa == 1013.2
        assert result.surface_pressure_hpa == 1012.5
        assert result.wind_speed_kmh == 15.3
        assert result.wind_direction_deg == 270

    def test_correct_url_called(self, sample_geo_location, weather_api_response):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(200, weather_api_response)

        fetch_current_weather(sample_geo_location, session=mock_session)

        called_url = mock_session.get.call_args[0][0]
        assert "api.open-meteo.com" in called_url

    def test_correct_coordinates_in_params(self, sample_geo_location, weather_api_response):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(200, weather_api_response)

        fetch_current_weather(sample_geo_location, session=mock_session)

        params = mock_session.get.call_args[1]["params"]
        assert params["latitude"] == 51.5085
        assert params["longitude"] == -0.1257
        assert params["timezone"] == "Europe/London"

    def test_all_weather_variables_requested(self, sample_geo_location, weather_api_response):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(200, weather_api_response)

        fetch_current_weather(sample_geo_location, session=mock_session)

        params = mock_session.get.call_args[1]["params"]
        current_param = params["current"]
        assert "temperature_2m" in current_param
        assert "relative_humidity_2m" in current_param
        assert "wind_speed_10m" in current_param
        assert "pressure_msl" in current_param

    def test_api_error_flag_returns_none(self, sample_geo_location):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(
            200, {"error": True, "reason": "Invalid coordinates"}
        )

        result = fetch_current_weather(sample_geo_location, session=mock_session)

        assert result is None

    def test_missing_current_key_returns_none(self, sample_geo_location):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(200, {"latitude": 51.5})

        result = fetch_current_weather(sample_geo_location, session=mock_session)

        assert result is None

    def test_http_error_returns_none(self, sample_geo_location):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(429, {})

        result = fetch_current_weather(sample_geo_location, session=mock_session)

        assert result is None

    def test_network_exception_returns_none(self, sample_geo_location):
        from requests.exceptions import ConnectionError as ReqConnectionError
        mock_session = MagicMock()
        mock_session.get.side_effect = ReqConnectionError("DNS resolution failed")

        result = fetch_current_weather(sample_geo_location, session=mock_session)

        assert result is None

    def test_ingested_at_is_set(self, sample_geo_location, weather_api_response):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(200, weather_api_response)

        result = fetch_current_weather(sample_geo_location, session=mock_session)

        assert result is not None
        assert result.ingested_at  # non-empty
        assert "+" in result.ingested_at or "Z" in result.ingested_at  # has timezone


# ── WeatherRecord ─────────────────────────────────────────────────────────────

class TestWeatherRecord:
    def test_to_dict_contains_all_fields(self, sample_weather_record):
        d = sample_weather_record.to_dict()

        expected_keys = {
            "city", "city_normalized", "country", "country_code",
            "latitude", "longitude", "timezone", "timestamp", "ingested_at",
            "temperature_celsius", "apparent_temperature_celsius",
            "relative_humidity_pct", "precipitation_mm", "weather_code",
            "cloud_cover_pct", "pressure_msl_hpa", "surface_pressure_hpa",
            "wind_speed_kmh", "wind_direction_deg",
        }
        assert expected_keys == set(d.keys())

    def test_to_dict_values_correct(self, sample_weather_record):
        d = sample_weather_record.to_dict()

        assert d["city"] == "London"
        assert d["city_normalized"] == "london"
        assert d["temperature_celsius"] == 22.5
        assert d["relative_humidity_pct"] == 58
        assert d["wind_speed_kmh"] == 15.3

    def test_to_dict_is_json_serializable(self, sample_weather_record):
        d = sample_weather_record.to_dict()
        serialized = json.dumps(d)  # must not raise
        parsed = json.loads(serialized)
        assert parsed["city"] == "London"

    def test_none_fields_allowed(self):
        record = WeatherRecord(
            city="Test",
            city_normalized="test",
            country="TC",
            country_code="TC",
            latitude=0.0,
            longitude=0.0,
            timezone="UTC",
            timestamp="",
            ingested_at="",
            temperature_celsius=None,
            apparent_temperature_celsius=None,
            relative_humidity_pct=None,
            precipitation_mm=None,
            weather_code=None,
            cloud_cover_pct=None,
            pressure_msl_hpa=None,
            surface_pressure_hpa=None,
            wind_speed_kmh=None,
            wind_direction_deg=None,
        )
        d = record.to_dict()
        assert d["temperature_celsius"] is None


# ── save_weather_record ───────────────────────────────────────────────────────

class TestSaveWeatherRecord:
    def test_file_created(self, sample_weather_record, tmp_path):
        output_path = save_weather_record(sample_weather_record, tmp_path)

        assert output_path.exists()
        assert output_path.suffix == ".json"

    def test_file_name_format(self, sample_weather_record, tmp_path):
        output_path = save_weather_record(sample_weather_record, tmp_path)

        # Format: {city_normalized}_{timestamp}.json  e.g. london_20240701T153000Z.json
        assert output_path.stem.startswith("london_")
        assert output_path.stem.endswith("Z")

    def test_file_content_is_valid_json(self, sample_weather_record, tmp_path):
        output_path = save_weather_record(sample_weather_record, tmp_path)

        content = json.loads(output_path.read_text(encoding="utf-8"))
        assert content["city"] == "London"
        assert content["temperature_celsius"] == 22.5

    def test_creates_output_dir_if_missing(self, sample_weather_record, tmp_path):
        nested_dir = tmp_path / "deep" / "nested" / "path"

        output_path = save_weather_record(sample_weather_record, nested_dir)

        assert nested_dir.exists()
        assert output_path.exists()

    def test_multiple_saves_create_distinct_files(self, sample_weather_record, tmp_path):
        # Sleep would slow down tests; instead mock utc_now_compact
        with patch("scripts.extract_weather.utc_now_compact") as mock_ts:
            mock_ts.side_effect = ["20240701T120000Z", "20240701T120001Z"]
            path1 = save_weather_record(sample_weather_record, tmp_path)
            path2 = save_weather_record(sample_weather_record, tmp_path)

        assert path1 != path2
        assert path1.exists()
        assert path2.exists()


# ── ingest_weather integration ────────────────────────────────────────────────

class TestIngestWeather:
    def test_happy_path_all_cities_succeed(self, tmp_path, geocoding_api_response, weather_api_response):
        mock_session = MagicMock()
        mock_session.get.side_effect = [
            _make_mock_response(200, geocoding_api_response),  # geocode London
            _make_mock_response(200, weather_api_response),    # weather London
        ]

        with patch("scripts.extract_weather._create_session", return_value=mock_session):
            files, failures = ingest_weather(cities=["London"], output_dir=tmp_path)

        assert len(files) == 1
        assert len(failures) == 0
        assert files[0].exists()

    def test_partial_failure_city_skipped(self, tmp_path, geocoding_api_response, weather_api_response):
        bad_geo_response = {"results": []}  # BadCity not found

        mock_session = MagicMock()
        mock_session.get.side_effect = [
            _make_mock_response(200, bad_geo_response),         # geocode BadCity → fails
            _make_mock_response(200, geocoding_api_response),   # geocode London → ok
            _make_mock_response(200, weather_api_response),     # weather London → ok
        ]

        with patch("scripts.extract_weather._create_session", return_value=mock_session):
            files, failures = ingest_weather(cities=["BadCity", "London"], output_dir=tmp_path)

        assert len(files) == 1
        assert "BadCity" in failures

    def test_all_cities_fail_returns_empty_files(self, tmp_path):
        mock_session = MagicMock()
        mock_session.get.return_value = _make_mock_response(200, {"results": []})

        with patch("scripts.extract_weather._create_session", return_value=mock_session):
            files, failures = ingest_weather(cities=["XYZ1", "XYZ2"], output_dir=tmp_path)

        assert len(files) == 0
        assert len(failures) == 2

    def test_uses_settings_cities_when_none_passed(self, tmp_path, geocoding_api_response, weather_api_response):
        mock_session = MagicMock()
        # Return one geocode + one weather response per city (5 cities in settings)
        responses = []
        for _ in range(5):
            responses.append(_make_mock_response(200, geocoding_api_response))
            responses.append(_make_mock_response(200, weather_api_response))
        mock_session.get.side_effect = responses

        with patch("scripts.extract_weather._create_session", return_value=mock_session):
            with patch("scripts.extract_weather.settings") as mock_settings:
                mock_settings.cities = ["London", "Paris", "New York", "Tokyo", "Mumbai"]
                files, failures = ingest_weather(output_dir=tmp_path)

        assert len(files) == 5
        assert len(failures) == 0

    def test_output_files_have_correct_json_schema(self, tmp_path, geocoding_api_response, weather_api_response):
        mock_session = MagicMock()
        mock_session.get.side_effect = [
            _make_mock_response(200, geocoding_api_response),
            _make_mock_response(200, weather_api_response),
        ]

        with patch("scripts.extract_weather._create_session", return_value=mock_session):
            files, _ = ingest_weather(cities=["London"], output_dir=tmp_path)

        content = json.loads(files[0].read_text(encoding="utf-8"))
        required_keys = {
            "city", "city_normalized", "country", "country_code",
            "latitude", "longitude", "timezone", "timestamp", "ingested_at",
            "temperature_celsius", "relative_humidity_pct",
            "wind_speed_kmh", "pressure_msl_hpa",
        }
        for key in required_keys:
            assert key in content, f"Missing key in output JSON: {key}"

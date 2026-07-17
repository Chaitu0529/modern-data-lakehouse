"""
tests/test_fastapi.py
----------------------
Unit tests for the FastAPI application.

All tests use FastAPI's TestClient (in-process ASGI).
No real HTTP server is started.

Coverage:
  • GET /health
  • GET /weather/health  — with and without data.json
  • GET /weather/summary — success, 404, malformed JSON
  • GET /weather/cities  — returns sorted list
  • GET /weather/summary/{city} — found and not-found
  • CORS headers present
"""

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from api.main import app

client = TestClient(app)


# ── Fixtures ──────────────────────────────────────────────────────────────────

SAMPLE_GOLD_DATA = [
    {
        "city": "London",
        "city_normalized": "london",
        "record_date": "2026-07-09",
        "avg_temperature_celsius": 19.0,
        "avg_relative_humidity_pct": 75.0,
        "avg_wind_speed_kmh": 12.0,
        "max_temperature_celsius": 21.0,
        "min_temperature_celsius": 17.0,
        "total_precipitation_mm": 0.5,
        "avg_pressure_msl_hpa": 1015.0,
        "observation_count": 1,
        "dominant_weather_code": 0,
        "dominant_wind_category": "Breeze",
    },
    {
        "city": "Tokyo",
        "city_normalized": "tokyo",
        "record_date": "2026-07-09",
        "avg_temperature_celsius": 31.0,
        "avg_relative_humidity_pct": 82.0,
        "avg_wind_speed_kmh": 18.0,
        "max_temperature_celsius": 34.0,
        "min_temperature_celsius": 28.0,
        "total_precipitation_mm": 2.0,
        "avg_pressure_msl_hpa": 1008.0,
        "observation_count": 1,
        "dominant_weather_code": 61,
        "dominant_wind_category": "Breeze",
    },
]


@pytest.fixture
def gold_data_file(tmp_path):
    """Write sample gold data.json to tmp_path and chdir into it."""
    gold_dir = tmp_path / "data" / "processed" / "gold"
    gold_dir.mkdir(parents=True, exist_ok=True)
    data_path = gold_dir / "data.json"
    data_path.write_text(json.dumps(SAMPLE_GOLD_DATA), encoding="utf-8")
    return tmp_path


# ── GET /health ───────────────────────────────────────────────────────────────

class TestHealthEndpoint:
    def test_returns_200(self):
        response = client.get("/health")
        assert response.status_code == 200

    def test_status_ok(self):
        response = client.get("/health")
        assert response.json()["status"] == "ok"

    def test_service_name_in_response(self):
        response = client.get("/health")
        assert "modern-data-lakehouse" in response.json()["service"]


# ── GET /weather/health ───────────────────────────────────────────────────────

class TestWeatherHealth:
    def test_returns_200(self):
        response = client.get("/weather/health")
        assert response.status_code == 200

    def test_status_ok(self):
        response = client.get("/weather/health")
        assert response.json()["status"] == "ok"

    def test_data_available_false_when_no_file(self, monkeypatch, tmp_path):
        monkeypatch.chdir(tmp_path)
        response = client.get("/weather/health")
        assert response.json()["data_available"] is False

    def test_data_available_true_when_file_exists(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        response = client.get("/weather/health")
        assert response.json()["data_available"] is True


# ── GET /weather/summary ──────────────────────────────────────────────────────

class TestWeatherSummary:
    def test_returns_200_with_valid_data(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        response = client.get("/weather/summary")
        assert response.status_code == 200

    def test_returns_list(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        response = client.get("/weather/summary")
        assert isinstance(response.json(), list)

    def test_returns_correct_city_count(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        response = client.get("/weather/summary")
        assert len(response.json()) == 2

    def test_city_field_present(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        response = client.get("/weather/summary")
        cities = [item["city"] for item in response.json()]
        assert "London" in cities
        assert "Tokyo" in cities

    def test_temperature_alias_maps_correctly(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        response = client.get("/weather/summary")
        london = next(i for i in response.json() if i["city"] == "London")
        assert london["temperature"] == 19.0

    def test_humidity_alias_maps_correctly(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        response = client.get("/weather/summary")
        london = next(i for i in response.json() if i["city"] == "London")
        assert london["humidity"] == 75.0

    def test_returns_404_when_no_data(self, monkeypatch, tmp_path):
        monkeypatch.chdir(tmp_path)
        response = client.get("/weather/summary")
        assert response.status_code == 404
        assert "pipeline" in response.json()["detail"].lower() or \
               "not found" in response.json()["detail"].lower()

    def test_returns_500_on_malformed_json(self, monkeypatch, tmp_path):
        gold_dir = tmp_path / "data" / "processed" / "gold"
        gold_dir.mkdir(parents=True)
        (gold_dir / "data.json").write_text("NOT VALID JSON", encoding="utf-8")
        monkeypatch.chdir(tmp_path)
        response = client.get("/weather/summary")
        assert response.status_code == 500


# ── GET /weather/cities ───────────────────────────────────────────────────────

class TestWeatherCities:
    def test_returns_sorted_city_list(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        response = client.get("/weather/cities")
        assert response.status_code == 200
        cities = response.json()
        assert cities == sorted(cities)

    def test_contains_expected_cities(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        cities = client.get("/weather/cities").json()
        assert "London" in cities
        assert "Tokyo" in cities

    def test_no_duplicates(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        cities = client.get("/weather/cities").json()
        assert len(cities) == len(set(cities))


# ── GET /weather/summary/{city} ───────────────────────────────────────────────

class TestWeatherSummaryCity:
    def test_returns_single_city(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        response = client.get("/weather/summary/London")
        assert response.status_code == 200
        assert response.json()["city"] == "London"

    def test_case_insensitive(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        for variant in ["london", "LONDON", "London"]:
            response = client.get(f"/weather/summary/{variant}")
            assert response.status_code == 200, f"Failed for: {variant}"

    def test_normalized_name_works(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        response = client.get("/weather/summary/tokyo")
        assert response.status_code == 200
        assert response.json()["city"] == "Tokyo"

    def test_unknown_city_returns_404(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        response = client.get("/weather/summary/Atlantis")
        assert response.status_code == 404

    def test_404_message_lists_available_cities(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        response = client.get("/weather/summary/Nowhere")
        assert "London" in response.json()["detail"] or "Tokyo" in response.json()["detail"]


# ── Schema validation ─────────────────────────────────────────────────────────

class TestWeatherSummarySchema:
    def test_required_fields_present(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        item = client.get("/weather/summary").json()[0]
        required = {"city", "city_normalized", "record_date",
                    "avg_temperature_celsius", "avg_humidity_pct"}
        for field in required:
            assert field in item, f"Missing field: {field}"

    def test_temperature_celsius_is_float(self, monkeypatch, gold_data_file):
        monkeypatch.chdir(gold_data_file)
        london = next(
            i for i in client.get("/weather/summary").json()
            if i["city"] == "London"
        )
        assert isinstance(london["avg_temperature_celsius"], float)


# ── CORS ──────────────────────────────────────────────────────────────────────

class TestCORS:
    def test_cors_header_present(self):
        response = client.get(
            "/health",
            headers={"Origin": "http://localhost:3000"},
        )
        assert "access-control-allow-origin" in response.headers

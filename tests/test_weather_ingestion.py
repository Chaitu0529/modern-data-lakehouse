import json
from pathlib import Path
from unittest.mock import patch

from scripts.extract_weather import ingest_weather


def test_ingest_weather_writes_json(tmp_path):
    with patch("scripts.extract_weather.requests.get") as mock_get:
        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "name": "London",
            "sys": {"country": "GB", "sunrise": 1710000000, "sunset": 1710050000},
            "main": {"temp": 18.0, "feels_like": 17.5, "humidity": 70, "pressure": 1012},
            "wind": {"speed": 5.0, "deg": 90},
            "weather": [{"main": "Clouds", "description": "scattered clouds"}],
            "coord": {"lon": -0.1, "lat": 51.5},
        }

        saved_files = ingest_weather(
            cities=["London"],
            output_dir=tmp_path,
            api_key="fake-key",
        )

        assert len(saved_files) == 1
        assert saved_files[0].exists()

        content = json.loads(saved_files[0].read_text())
        assert content["city"] == "London"
        assert content["country"] == "GB"
        assert content["temperature"] == 18.0
        assert content["humidity"] == 70

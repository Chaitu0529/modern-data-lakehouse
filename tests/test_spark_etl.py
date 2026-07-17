from pathlib import Path

from spark.transform_weather import run_weather_etl


def test_run_weather_etl_builds_bronze_silver_and_gold(tmp_path):
    raw_file = tmp_path / "weather.json"
    raw_file.write_text(
        '{"city":"London","country":"GB","temperature":18.0,"humidity":70,"pressure":1012,"wind_speed":5.0,"wind_deg":90,"weather_main":"Clouds","weather_description":"scattered clouds","latitude":51.5,"longitude":-0.1,"sunrise":1710000000,"sunset":1710050000,"ingested_at":"2024-01-01T00:00:00+00:00"}',
        encoding="utf-8",
    )

    output_dir = tmp_path / "etl-output"
    pipeline_output = run_weather_etl([str(raw_file)], output_dir=str(output_dir))

    assert pipeline_output["bronze"].count() == 1
    assert pipeline_output["silver"].count() == 1
    assert pipeline_output["gold"].count() == 1
    assert (output_dir / "bronze").exists()
    assert (output_dir / "silver").exists()
    assert (output_dir / "gold").exists()

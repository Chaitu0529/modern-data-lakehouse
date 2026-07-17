from pathlib import Path

from spark.clean_data import build_bronze_dataframe


def test_build_bronze_dataframe_from_records(tmp_path):
    raw_file = tmp_path / "weather.json"
    raw_file.write_text(
        '{"city":"London","country":"GB","temperature":18.0,"humidity":70,"pressure":1012,"wind_speed":5.0,"wind_deg":90,"weather_main":"Clouds","weather_description":"scattered clouds","latitude":51.5,"longitude":-0.1,"sunrise":1710000000,"sunset":1710050000,"ingested_at":"2024-01-01T00:00:00+00:00"}',
        encoding="utf-8",
    )

    df = build_bronze_dataframe([str(raw_file)])

    assert df.count() == 1
    assert df.select("city").collect()[0][0] == "London"
    assert df.select("country").collect()[0][0] == "GB"
    assert df.select("temperature").collect()[0][0] == 18.0

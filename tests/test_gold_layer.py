from datetime import date

from spark.clean_data import build_bronze_dataframe, build_gold_dataframe, build_silver_dataframe


def test_build_gold_dataframe_creates_daily_city_summary(tmp_path):
    first_file = tmp_path / "weather-1.json"
    first_file.write_text(
        '{"city":"London","country":"GB","temperature":18.0,"humidity":70,"pressure":1012,"wind_speed":5.0,"wind_deg":90,"weather_main":"Clouds","weather_description":"scattered clouds","latitude":51.5,"longitude":-0.1,"sunrise":1710000000,"sunset":1710050000,"ingested_at":"2024-01-01T00:00:00+00:00"}',
        encoding="utf-8",
    )

    second_file = tmp_path / "weather-2.json"
    second_file.write_text(
        '{"city":"London","country":"GB","temperature":20.0,"humidity":80,"pressure":1013,"wind_speed":6.0,"wind_deg":95,"weather_main":"Rain","weather_description":"light rain","latitude":51.5,"longitude":-0.1,"sunrise":1710000000,"sunset":1710050000,"ingested_at":"2024-01-01T00:00:00+00:00"}',
        encoding="utf-8",
    )

    bronze_df = build_bronze_dataframe([str(first_file), str(second_file)])
    silver_df = build_silver_dataframe(bronze_df)
    gold_df = build_gold_dataframe(silver_df)

    assert gold_df.count() == 1
    row = gold_df.collect()[0]
    assert row["city"] == "London"
    assert row["city_normalized"] == "london"
    assert row["record_date"] == date(2024, 1, 1)
    assert row["avg_temperature_celsius"] == 19.0
    assert row["avg_humidity_pct"] == 75.0
    assert row["max_temperature_celsius"] == 20.0

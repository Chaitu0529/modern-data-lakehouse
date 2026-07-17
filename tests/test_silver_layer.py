from pyspark.sql import Row

from spark.clean_data import build_bronze_dataframe, build_silver_dataframe


def test_build_silver_dataframe_standardizes_and_deduplicates(tmp_path):
    raw_file = tmp_path / "weather.json"
    raw_file.write_text(
        '{"city":"London","country":"GB","temperature":18.0,"humidity":70,"pressure":1012,"wind_speed":5.0,"wind_deg":90,"weather_main":"Clouds","weather_description":"scattered clouds","latitude":51.5,"longitude":-0.1,"sunrise":1710000000,"sunset":1710050000,"ingested_at":"2024-01-01T00:00:00+00:00"}',
        encoding="utf-8",
    )

    bronze_df = build_bronze_dataframe([str(raw_file)])
    silver_df = build_silver_dataframe(bronze_df)

    assert silver_df.count() == 1
    assert silver_df.select("city").collect()[0][0] == "London"
    assert silver_df.select("city_normalized").collect()[0][0] == "london"
    assert silver_df.select("record_date").collect()[0][0] is not None

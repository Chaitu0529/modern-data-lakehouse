from pyspark.sql import DataFrame

from spark.clean_data import build_gold_dataframe


def run_silver_to_gold(silver_df: DataFrame):
    """Build the Gold daily summary from Silver data."""
    return build_gold_dataframe(silver_df)

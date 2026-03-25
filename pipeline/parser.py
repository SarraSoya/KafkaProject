"""Parse raw Kafka log lines into structured Spark columns."""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, size, split, to_timestamp, trim


def parse_logs(raw_df: DataFrame) -> DataFrame:
    string_df = raw_df.selectExpr("CAST(value AS STRING) AS raw")

    split_df = string_df.select(split(col("raw"), r"\s*\|\s*").alias("parts"))

    parsed_df = split_df.filter(size(col("parts")) >= 4).select(
        to_timestamp(trim(col("parts")[0]), "yyyy-MM-dd HH:mm:ss").alias("event_time"),
        trim(col("parts")[1]).alias("service"),
        trim(col("parts")[2]).alias("level"),
        trim(col("parts")[3]).alias("message"),
    )

    return parsed_df.filter(
        col("event_time").isNotNull()
        & col("service").isNotNull()
        & col("level").isNotNull()
        & col("message").isNotNull()
    )

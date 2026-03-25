"""Compute streaming error metrics per service."""

from __future__ import annotations

import os

from dotenv import load_dotenv
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, round as spark_round, when, window


load_dotenv()


def compute_error_rates(parsed_df: DataFrame) -> DataFrame:
    window_duration = os.getenv("SPARK_WINDOW_DURATION", "60") + " seconds"
    slide_interval = os.getenv("SPARK_SLIDE_INTERVAL", "10") + " seconds"
    watermark = "30 seconds"

    metrics_df = (
        parsed_df.withWatermark("event_time", watermark)
        .groupBy(window(col("event_time"), window_duration, slide_interval), col("service"))
        .agg(
            count("*").alias("total_logs"),
            count(when(col("level") == "ERROR", 1)).alias("error_count"),
            count(when(col("level") == "WARN", 1)).alias("warn_count"),
        )
        .withColumn(
            "error_rate",
            spark_round(col("error_count") / col("total_logs"), 4),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("service"),
            col("total_logs"),
            col("error_count"),
            col("warn_count"),
            col("error_rate"),
        )
    )

    return metrics_df

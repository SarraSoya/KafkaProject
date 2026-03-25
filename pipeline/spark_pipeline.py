"""Spark Structured Streaming pipeline for log monitoring."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from pyspark.sql import SparkSession


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

from pipeline.alerts import check_alerts
from pipeline.metrics import compute_error_rates
from pipeline.parser import parse_logs
from storage.elasticsearch_sink import (
    create_index_if_missing,
    wait_for_elasticsearch,
    write_to_elasticsearch,
)


def build_spark_session() -> SparkSession:
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")

    builder = (
        SparkSession.builder.appName(os.getenv("SPARK_APP_NAME", "LogMonitoring"))
        .master("local[*]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.executorEnv.SPARK_LOCAL_IP", "127.0.0.1")
        .config("spark.executorEnv.SPARK_LOCAL_HOSTNAME", "localhost")
        .config("spark.ui.port", os.getenv("SPARK_UI_PORT", "4040"))
        .config("spark.ui.bindAddress", os.getenv("SPARK_UI_BIND_ADDRESS", "0.0.0.0"))
    )

    jars_path = PROJECT_ROOT / "pipeline" / "jars" / "spark-sql-kafka-0-10_2.12-3.4.0.jar"
    if jars_path.exists():
        builder = builder.config("spark.jars", str(jars_path))
    else:
        builder = builder.config(
            "spark.jars.packages",
            os.getenv(
                "SPARK_KAFKA_PACKAGE",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0",
            ),
        )

    checkpoint_dir = Path(os.getenv("SPARK_CHECKPOINT_DIR", "./tmp/checkpoint"))
    if not checkpoint_dir.is_absolute():
        checkpoint_dir = PROJECT_ROOT / checkpoint_dir

    spark = (
        builder.config("spark.sql.streaming.checkpointLocation", str(checkpoint_dir))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def process_batch(batch_df, epoch_id: int) -> None:
    rows = [row.asDict(recursive=True) for row in batch_df.collect()]
    if not rows:
        return

    pdf = pd.DataFrame(rows)
    if pdf.empty:
        return

    for column in ("window_start", "window_end"):
        if column in pdf.columns:
            pdf[column] = pd.to_datetime(pdf[column], errors="coerce")

    check_alerts(pdf, epoch_id)
    write_to_elasticsearch(pdf, epoch_id)


def main() -> None:
    if wait_for_elasticsearch():
        create_index_if_missing()
    else:
        print("[ES] Elasticsearch not ready at startup, streaming will continue and retry on each batch")

    spark = build_spark_session()

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.getenv("KAFKA_BROKER", "localhost:9092"))
        .option("subscribe", os.getenv("KAFKA_TOPIC", "app-logs"))
        .option("kafka.group.id", os.getenv("SPARK_KAFKA_GROUP_ID", "spark-consumer"))
        .option("startingOffsets", os.getenv("SPARK_STARTING_OFFSETS", "latest"))
        .load()
    )

    parsed_stream = parse_logs(raw_stream)
    metrics_stream = compute_error_rates(parsed_stream)

    query = (
        metrics_stream.writeStream.outputMode("update")
        .foreachBatch(process_batch)
        .trigger(processingTime=os.getenv("SPARK_SLIDE_INTERVAL", "10") + " seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()

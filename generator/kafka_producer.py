"""Kafka producer utilities for publishing generated logs."""

from __future__ import annotations

import os
from pathlib import Path

from confluent_kafka import Producer
from dotenv import load_dotenv


load_dotenv(Path(__file__).resolve().parents[1] / ".env")

_producer: Producer | None = None


def _delivery_report(err, msg) -> None:
    if err is not None:
        print(f"[Kafka] delivery failed: {err}")


def get_producer() -> Producer:
    global _producer
    if _producer is None:
        broker = os.getenv("KAFKA_BROKER", "localhost:9092")
        _producer = Producer({"bootstrap.servers": broker})
    return _producer


def send_log(message: str) -> None:
    topic = os.getenv("KAFKA_TOPIC", "app-logs")
    producer = get_producer()
    producer.produce(topic, value=message.encode("utf-8"), callback=_delivery_report)
    producer.poll(0)


def flush(timeout: float = 5.0) -> None:
    if _producer is not None:
        _producer.flush(timeout)

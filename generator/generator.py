"""Generate realistic logs and publish them to Kafka."""

from __future__ import annotations

import datetime as dt
import os
import random
import time
from pathlib import Path

from dotenv import load_dotenv

from kafka_producer import flush, send_log


load_dotenv(Path(__file__).resolve().parents[1] / ".env")

SERVICES = [service.strip() for service in os.getenv("GENERATOR_SERVICES", "service-auth").split(",") if service.strip()]
ERROR_RATE = float(os.getenv("GENERATOR_ERROR_RATE", "0.08"))
INTERVAL_SECONDS = float(os.getenv("GENERATOR_INTERVAL_MS", "100")) / 1000.0

MESSAGES = {
    "INFO": [
        "Request processed",
        "Transaction completed",
        "Cache hit",
        "Session started",
    ],
    "WARN": [
        "High latency detected",
        "Cache miss",
        "Retry attempt",
        "Rate limit approaching",
    ],
    "ERROR": [
        "Connection timeout",
        "Database error",
        "Authentication failed",
        "Service unavailable",
    ],
}


def generate_log(service: str) -> str:
    value = random.random()
    if value < ERROR_RATE:
        level = "ERROR"
    elif value < ERROR_RATE + 0.1:
        level = "WARN"
    else:
        level = "INFO"

    timestamp = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    message = random.choice(MESSAGES[level])
    return f"{timestamp} | {service:<20} | {level:<5} | {message}"


def main() -> None:
    print(f"Generating logs for: {SERVICES}")
    try:
        while True:
            service = random.choice(SERVICES)
            log_line = generate_log(service)
            send_log(log_line)
            print(log_line)
            time.sleep(INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print("\nStopping generator...")
    finally:
        flush()


if __name__ == "__main__":
    main()

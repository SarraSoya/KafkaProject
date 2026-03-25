"""Persist aggregated metrics into Elasticsearch."""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path
import time

from dotenv import load_dotenv
from elasticsearch import Elasticsearch
from elastic_transport import ConnectionError as ElasticConnectionError
from pipeline.alerts import classify_alert


load_dotenv(Path(__file__).resolve().parents[1] / ".env")

INDEX = os.getenv("ES_INDEX", "logs-metrics")


def get_client() -> Elasticsearch:
    return Elasticsearch(
        [
            {
                "host": os.getenv("ES_HOST", "localhost"),
                "port": int(os.getenv("ES_PORT", "9200")),
                "scheme": "http",
            }
        ]
    )


def create_index_if_missing() -> None:
    try:
        client = get_client()
        if client.indices.exists(index=INDEX):
            return

        mapping = {
            "mappings": {
                "properties": {
                    "window_start": {"type": "date"},
                    "window_end": {"type": "date"},
                    "service": {"type": "keyword"},
                    "total_logs": {"type": "integer"},
                    "error_count": {"type": "integer"},
                    "warn_count": {"type": "integer"},
                    "error_rate": {"type": "float"},
                    "alert_level": {"type": "keyword"},
                    "indexed_at": {"type": "date"},
                }
            }
        }
        client.indices.create(index=INDEX, body=mapping)
        print(f"[ES] created index '{INDEX}'")
    except Exception as exc:
        print(f"[ES] index setup failed: {exc}")


def write_to_elasticsearch(batch_df, epoch_id: int) -> None:
    if batch_df.empty:
        return

    try:
        client = get_client()
        create_index_if_missing()

        for _, row in batch_df.iterrows():
            error_rate = float(row["error_rate"])
            alert_level = classify_alert(
                error_rate=error_rate,
                error_count=int(row["error_count"]),
                total_logs=int(row["total_logs"]),
            )

            document = {
                "window_start": row["window_start"].isoformat(),
                "window_end": row["window_end"].isoformat(),
                "service": row["service"],
                "total_logs": int(row["total_logs"]),
                "error_count": int(row["error_count"]),
                "warn_count": int(row["warn_count"]),
                "error_rate": error_rate,
                "alert_level": alert_level,
                "indexed_at": datetime.now().isoformat(),
            }
            client.index(index=INDEX, document=document)

        print(f"[ES] {len(batch_df)} metrics indexed (batch #{epoch_id})")
    except Exception as exc:
        print(f"[ES] indexing failed on batch #{epoch_id}: {exc}")


def wait_for_elasticsearch(timeout_seconds: int = 60) -> bool:
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        try:
            if get_client().ping():
                return True
        except ElasticConnectionError:
            pass
        except Exception:
            pass
        time.sleep(2)

    return False

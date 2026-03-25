"""Stateful alerting logic with noise reduction and Slack notifications."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import requests
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

SLACK_WEBHOOK = os.getenv("SLACK_WEBHOOK_URL", "")
STATE_PATH = PROJECT_ROOT / os.getenv("ALERT_STATE_FILE", "tmp/alert_state.json")
MIN_TOTAL_LOGS = int(os.getenv("ALERT_MIN_TOTAL_LOGS", "20"))
MEDIUM_MIN_ERRORS = int(os.getenv("ALERT_MEDIUM_MIN_ERRORS", "3"))
HIGH_MIN_ERRORS = int(os.getenv("ALERT_HIGH_MIN_ERRORS", "5"))
CRITICAL_MIN_ERRORS = int(os.getenv("ALERT_CRITICAL_MIN_ERRORS", "10"))
CONSECUTIVE_WINDOWS = int(os.getenv("ALERT_CONSECUTIVE_WINDOWS", "2"))
RECOVERY_WINDOWS = int(os.getenv("ALERT_RECOVERY_WINDOWS", "2"))
COOLDOWN_SECONDS = int(os.getenv("ALERT_NOTIFICATION_COOLDOWN_SECONDS", "300"))
THRESHOLD = float(os.getenv("ALERT_THRESHOLD", "0.10"))

SEVERITY_ORDER = {"LOW": 0, "MEDIUM": 1, "HIGH": 2, "CRITICAL": 3}
ALERT_THRESHOLDS = [
    ("CRITICAL", 0.20, CRITICAL_MIN_ERRORS),
    ("HIGH", max(THRESHOLD, 0.10), HIGH_MIN_ERRORS),
    ("MEDIUM", 0.05, MEDIUM_MIN_ERRORS),
]


@dataclass(frozen=True)
class AlertEvaluation:
    service: str
    level: str | None
    error_rate: float
    error_count: int
    total_logs: int
    warn_count: int


def classify_alert(error_rate: float, error_count: int, total_logs: int) -> str:
    if total_logs < MIN_TOTAL_LOGS:
        return "LOW"

    for level, min_rate, min_errors in ALERT_THRESHOLDS:
        if error_rate >= min_rate and error_count >= min_errors:
            return level
    return "LOW"


def _now_utc() -> datetime:
    return datetime.now(UTC)


def _load_state() -> dict[str, dict[str, object]]:
    if not STATE_PATH.exists():
        return {}

    try:
        return json.loads(STATE_PATH.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}


def _save_state(state: dict[str, dict[str, object]]) -> None:
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    STATE_PATH.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")


def _seconds_since(timestamp: str | None) -> float | None:
    if not timestamp:
        return None

    try:
        return (_now_utc() - datetime.fromisoformat(timestamp)).total_seconds()
    except ValueError:
        return None


def _format_summary(evaluation: AlertEvaluation) -> str:
    return (
        f"`{evaluation.service}` error rate {evaluation.error_rate:.1%} "
        f"({evaluation.error_count}/{evaluation.total_logs} errors, "
        f"{evaluation.warn_count} warnings)"
    )


def _send_slack_message(text: str) -> None:
    if not SLACK_WEBHOOK:
        return

    try:
        response = requests.post(SLACK_WEBHOOK, json={"text": text}, timeout=5)
        response.raise_for_status()
    except requests.RequestException as exc:
        print(f"[Slack] webhook failed: {exc}")


def _send_alert_notification(evaluation: AlertEvaluation, reason: str) -> None:
    message = f"[{evaluation.level}] {_format_summary(evaluation)} | {reason}"
    print(message)
    _send_slack_message(message)


def _send_recovery_notification(service: str, previous_level: str) -> None:
    message = f"[RECOVERY] `{service}` is back to normal after {previous_level} alerting"
    print(message)
    _send_slack_message(message)


def _evaluate_row(row) -> AlertEvaluation:
    error_rate = float(row["error_rate"])
    error_count = int(row["error_count"])
    total_logs = int(row["total_logs"])
    warn_count = int(row.get("warn_count", 0))
    level = classify_alert(error_rate, error_count, total_logs)
    return AlertEvaluation(
        service=str(row["service"]),
        level=None if level == "LOW" else level,
        error_rate=error_rate,
        error_count=error_count,
        total_logs=total_logs,
        warn_count=warn_count,
    )


def _should_repeat_notification(service_state: dict[str, object], level: str) -> bool:
    active_level = str(service_state.get("active_level") or "")
    if active_level != level:
        return False

    seconds = _seconds_since(service_state.get("last_notified_at"))
    if seconds is None:
        return True
    return seconds >= COOLDOWN_SECONDS


def check_alerts(batch_df, epoch_id: int) -> None:
    if batch_df.empty:
        return

    evaluations = [_evaluate_row(row) for _, row in batch_df.iterrows()]
    state = _load_state()
    emitted_messages = False

    print("\n" + "=" * 60)
    print(f"[ALERTS] Batch #{epoch_id} - {datetime.now().strftime('%H:%M:%S')}")
    print("=" * 60)

    for evaluation in evaluations:
        service_state = state.get(
            evaluation.service,
            {
                "active_level": None,
                "pending_level": None,
                "pending_count": 0,
                "recovery_count": 0,
                "last_notified_at": None,
            },
        )

        active_level = service_state.get("active_level")

        if evaluation.level is None:
            service_state["pending_level"] = None
            service_state["pending_count"] = 0
            service_state["recovery_count"] = int(service_state.get("recovery_count", 0)) + 1

            if active_level and int(service_state["recovery_count"]) >= RECOVERY_WINDOWS:
                _send_recovery_notification(evaluation.service, str(active_level))
                emitted_messages = True
                service_state["active_level"] = None
                service_state["last_notified_at"] = _now_utc().isoformat()
            state[evaluation.service] = service_state
            continue

        service_state["recovery_count"] = 0
        previous_pending = service_state.get("pending_level")
        if previous_pending == evaluation.level:
            service_state["pending_count"] = int(service_state.get("pending_count", 0)) + 1
        else:
            service_state["pending_level"] = evaluation.level
            service_state["pending_count"] = 1

        pending_count = int(service_state["pending_count"])
        if pending_count < CONSECUTIVE_WINDOWS:
            state[evaluation.service] = service_state
            continue

        should_notify = False
        reason = f"threshold met for {pending_count} consecutive windows"
        if active_level is None:
            should_notify = True
        elif SEVERITY_ORDER[evaluation.level] > SEVERITY_ORDER[str(active_level)]:
            should_notify = True
            reason = f"escalated from {active_level}"
        elif _should_repeat_notification(service_state, evaluation.level):
            should_notify = True
            reason = f"still active after cooldown ({COOLDOWN_SECONDS}s)"

        if should_notify:
            _send_alert_notification(evaluation, reason)
            emitted_messages = True
            service_state["active_level"] = evaluation.level
            service_state["last_notified_at"] = _now_utc().isoformat()
        elif active_level is None:
            service_state["active_level"] = evaluation.level

        state[evaluation.service] = service_state

    if not emitted_messages:
        print("[ALERTS] no actionable state changes")

    print("=" * 60 + "\n")
    _save_state(state)

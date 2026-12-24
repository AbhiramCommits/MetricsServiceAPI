"""Writes an alert when a task has failed for good. No Airflow imports, so it is easy to test."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger("metrics_service.alerts")

ALERTS_PATH = Path(os.environ.get("AIRFLOW_HOME", ".")) / "logs/alerts.jsonl"


def write_alert(alert_type: str, message: str, **extra) -> dict:
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "type": alert_type,
        "message": message,
    }
    record.update(extra)
    ALERTS_PATH.parent.mkdir(parents=True, exist_ok=True)
    with ALERTS_PATH.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record) + "\n")
    logger.error("ALERT [%s]: %s", alert_type, message)
    return record


def on_failure_callback(context) -> None:
    ti = context.get("task_instance")
    write_alert(
        "TASK_FAILURE",
        f"Task {ti.task_id} failed in DAG {ti.dag_id} on run {ti.run_id}",
        task_id=ti.task_id,
        dag_id=ti.dag_id,
        run_id=ti.run_id,
        exception=str(context.get("exception", "")),
    )

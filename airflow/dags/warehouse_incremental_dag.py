"""Every 15 minutes: read the shop's log, load the warehouse, check the result.

The tasks run in their own Python environment (see docker/airflow/Dockerfile), because
Airflow pins older versions of libraries that the service uses.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from alerting import on_failure_callback

API = os.environ.get("METRICS_API_URL", "http://api:8000")


def step(name: str) -> str:
    return f"cd /opt/etl && .venv/bin/python scripts/run_load.py --step {name}"


with DAG(
    dag_id="warehouse_incremental",
    description="Copies changes from the shop's database into the warehouse",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=14),
    default_args={
        "retries": 3,
        "retry_delay": timedelta(seconds=30),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(minutes=5),
        "on_failure_callback": on_failure_callback,
    },
) as dag:
    capture = BashOperator(task_id="capture_changes", bash_command=step("capture"))
    customers = BashOperator(
        task_id="load_dim_customer", bash_command=step("dim_customer")
    )
    orders = BashOperator(task_id="load_fact_orders", bash_command=step("fact_orders"))
    cache = BashOperator(
        task_id="refresh_metrics_cache",
        bash_command=f"curl -fsS -X POST {API}/admin/cache/invalidate",
    )
    # Fails when a load failed, is too old, or left changes waiting.
    health = BashOperator(
        task_id="check_pipeline_health",
        bash_command="cd /opt/etl && .venv/bin/python scripts/check_health.py "
        f"{API}/health/pipelines",
    )

    capture >> customers >> orders >> cache >> health

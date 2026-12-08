"""Shared configuration for the staged DataOps orchestration DAGs."""

import sys
from datetime import timedelta
from pathlib import Path

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from common.alerting import notify_sla_miss, notify_task_failure

CONTAINER_SRC_DIR = Path("/opt/airflow/src")
REPOSITORY_SRC_DIR = Path(__file__).resolve().parents[3] / "src"
SRC_DIR = CONTAINER_SRC_DIR if CONTAINER_SRC_DIR.is_dir() else REPOSITORY_SRC_DIR

if not SRC_DIR.is_dir():
    raise FileNotFoundError(f"Project source directory not found: {SRC_DIR}")

if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

RUN_CONTEXT_ARGS = [
    "--batch-code",
    "{{ run_id }}",
    "--dag-id",
    "{{ dag.dag_id }}",
    "--task-id",
    "{{ task.task_id }}",
    "--try-number",
    "{{ ti.try_number }}",
]


def default_args(execution_timeout: timedelta) -> dict:
    return {
        "owner": "dataops",
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": execution_timeout,
        "on_failure_callback": notify_task_failure,
    }


def spark_task(
    task_id: str,
    application: str,
    *,
    extra_args: list[str] | None = None,
    config_path: Path | None = None,
    sla: timedelta,
    outlets: list | None = None,
) -> SparkSubmitOperator:
    application_args = []
    if config_path is not None:
        application_args.extend(["--config", str(config_path)])
    application_args.extend(extra_args or [])
    application_args.extend(RUN_CONTEXT_ARGS)

    return SparkSubmitOperator(
        task_id=task_id,
        application=str(SRC_DIR / application),
        conn_id="spark_default",
        deploy_mode="client",
        application_args=application_args,
        sla=sla,
        outlets=outlets or [],
    )

"""Ops reports for child DAG status, duration, Spark resources, and latency."""

import json
import logging
import os
import re
from pathlib import Path
from typing import Any

from airflow.models import DagRun
from airflow.utils.session import create_session


LOGGER = logging.getLogger("retail_pipeline.ops")
CHILD_DAGS = {
    "ingest_oracle_bronze": "ingest_bronze",
    "transform_silver": "silver",
    "build_gold_star": "gold",
}


def _batch_id(context: dict[str, Any]) -> str:
    run_id = context["dag_run"].run_id
    safe_id = re.sub(r"[^A-Za-z0-9._-]", "_", run_id)
    if not safe_id:
        raise ValueError("Unable to derive a safe metrics batch id from the DAG run")
    return safe_id


def _child_runs(batch_id: str) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    with create_session() as session:
        for dag_id in CHILD_DAGS:
            row = (
                session.query(DagRun)
                .filter(DagRun.dag_id == dag_id, DagRun.run_id == batch_id)
                .one_or_none()
            )
            result[dag_id] = (
                {
                    "state": row.state,
                    "start_date": row.start_date.isoformat() if row.start_date else None,
                    "end_date": row.end_date.isoformat() if row.end_date else None,
                    "duration_seconds": row.duration,
                }
                if row
                else {
                    "state": "missing",
                    "start_date": None,
                    "end_date": None,
                    "duration_seconds": None,
                }
            )
    return result


def check_status(**context: Any) -> dict[str, str]:
    runs = _child_runs(_batch_id(context))
    states = {dag_id: run["state"] for dag_id, run in runs.items()}
    LOGGER.info("OPS_STATUS %s", json.dumps(states, sort_keys=True))
    for dag_id, state in states.items():
        if state != "success":
            LOGGER.error("OPS_STATUS_FAIL dag_id=%s state=%s", dag_id, state)
    return states


def report_duration(**context: Any) -> dict[str, Any]:
    runs = _child_runs(_batch_id(context))
    durations = {
        dag_id: run["duration_seconds"] for dag_id, run in runs.items()
    }
    valid = [value for value in durations.values() if value is not None]
    pipeline_seconds = round(sum(valid), 3) if valid else None
    report = {"stage_duration_seconds": durations, "sum_stage_duration_seconds": pipeline_seconds}
    LOGGER.info("OPS_DURATION %s", json.dumps(report, sort_keys=True))
    return report


def _read_stage_metrics(
    batch_id: str, runs: dict[str, dict[str, Any]]
) -> dict[str, dict[str, Any]]:
    root = Path(os.environ.get("OPS_METRICS_DIR", "/opt/airflow/logs/ops_metrics"))
    metrics: dict[str, dict[str, Any]] = {}
    for dag_id, stage in CHILD_DAGS.items():
        path = root / batch_id / f"{stage}.json"
        if not path.exists():
            if runs[dag_id]["state"] == "success":
                raise RuntimeError(
                    f"Successful stage {dag_id} did not publish its Ops metrics: {path}"
                )
            LOGGER.warning("OPS_METRICS_MISSING stage=%s path=%s", stage, path)
            continue
        metrics[stage] = json.loads(path.read_text(encoding="utf-8"))
    return metrics


def report_resources(**context: Any) -> dict[str, dict[str, Any]]:
    batch_id = _batch_id(context)
    metrics = _read_stage_metrics(batch_id, _child_runs(batch_id))
    resource_fields = (
        "spark_application_id",
        "spark_executor_count",
        "spark_total_cores",
        "spark_executor_run_time_ms",
        "spark_executor_cpu_time_ns",
        "spark_input_bytes",
        "spark_output_bytes",
        "spark_shuffle_read_bytes",
        "spark_shuffle_write_bytes",
        "spark_memory_bytes_spilled",
        "spark_disk_bytes_spilled",
        "spark_peak_execution_memory_bytes",
        "spark_executor_storage_memory_used_bytes",
    )
    report = {
        stage: {key: metrics[stage].get(key) for key in resource_fields}
        for stage in metrics
    }
    LOGGER.info("OPS_SPARK_RESOURCES %s", json.dumps(report, sort_keys=True))
    return report


def report_latency(**context: Any) -> dict[str, Any]:
    batch_id = _batch_id(context)
    metrics = _read_stage_metrics(batch_id, _child_runs(batch_id))
    report = {
        stage: {
            "duration_seconds": item.get("duration_seconds"),
            "oracle_read_seconds": item.get("oracle_read_seconds"),
            "iceberg_write_seconds": item.get("iceberg_write_seconds"),
            "input_rows": item.get("input_rows"),
            "output_rows": item.get("output_rows"),
        }
        for stage, item in metrics.items()
    }
    LOGGER.info(
        "OPS_LATENCY %s",
        json.dumps(
            {
                "definition": (
                    "stage wall time and Oracle read/Iceberg write time; "
                    "source freshness is unavailable because source tables have no UPDATED_AT"
                ),
                "stages": report,
            },
            sort_keys=True,
        ),
    )
    return report


def summarize_ops(**context: Any) -> None:
    ti = context["ti"]
    status = ti.xcom_pull(task_ids="ops_check_status") or {}
    durations = ti.xcom_pull(task_ids="ops_report_duration") or {}
    resources = ti.xcom_pull(task_ids="ops_report_resources") or {}
    latency = ti.xcom_pull(task_ids="ops_report_latency") or {}
    summary = {
        "status": status,
        "duration": durations,
        "resource_stage_count": len(resources),
        "latency_stage_count": len(latency),
    }
    LOGGER.info("OPS_SUMMARY %s", json.dumps(summary, sort_keys=True))
    if any(state != "success" for state in status.values()) or len(status) != len(CHILD_DAGS):
        raise RuntimeError("One or more pipeline stage DAGs did not complete successfully")

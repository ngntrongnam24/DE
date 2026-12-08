"""Staged Silver transformation DAG; triggered after both Bronze sources update."""

import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common.config_loader import load_table_configs
from task1_common import SRC_DIR, default_args, notify_sla_miss, spark_task

BRONZE_ORACLE = Dataset("lakehouse://bronze/oracle")
BRONZE_CSV = Dataset("lakehouse://bronze/csv")
SILVER = Dataset("lakehouse://silver")
SILVER_CONFIG = SRC_DIR / "config" / "silver_tables.yaml"

with DAG(
    dag_id="silver_transformation_test",
    description="Transform Bronze tables into Silver",
    start_date=datetime(2026, 1, 1),
    schedule=(BRONZE_ORACLE & BRONZE_CSV),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(hours=4),
    tags=["dataops", "silver", "staged"],
    default_args=default_args(execution_timeout=timedelta(hours=3)),
    sla_miss_callback=notify_sla_miss,
) as dag:
    configs = load_table_configs(SILVER_CONFIG)
    tasks = {
        cfg["name"]: spark_task(
            task_id=f"silver_{cfg['name']}",
            application="transform/silver_runner.py",
            extra_args=["--tables", cfg["name"]],
            sla=timedelta(hours=3),
        )
        for cfg in configs
    }

    for cfg in configs:
        for dependency in cfg.get("depends_on") or []:
            if dependency in tasks:
                tasks[dependency] >> tasks[cfg["name"]]

    silver_done = EmptyOperator(task_id="silver_done", outlets=[SILVER])
    list(tasks.values()) >> silver_done

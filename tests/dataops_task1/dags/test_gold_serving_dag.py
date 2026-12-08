"""Staged Gold serving DAG; triggered after the Silver Dataset is updated."""

import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common.config_loader import load_table_configs
from task1_common import SRC_DIR, default_args, notify_sla_miss, spark_task

SILVER = Dataset("lakehouse://silver")
GOLD = Dataset("lakehouse://gold")
GOLD_CONFIG = SRC_DIR / "config" / "gold_tables.yaml"

with DAG(
    dag_id="gold_serving_test",
    description="Build Gold serving tables from Silver",
    start_date=datetime(2026, 1, 1),
    schedule=[SILVER],
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(hours=4),
    tags=["dataops", "gold", "staged"],
    default_args=default_args(execution_timeout=timedelta(hours=2)),
    sla_miss_callback=notify_sla_miss,
) as dag:
    configs = load_table_configs(GOLD_CONFIG)
    tasks = {
        cfg["name"]: spark_task(
            task_id=f"gold_{cfg['name']}",
            application="serving/gold_runner.py",
            extra_args=["--tables", cfg["name"]],
            sla=timedelta(hours=2),
        )
        for cfg in configs
    }

    for cfg in configs:
        for dependency in cfg.get("depends_on") or []:
            if dependency in tasks:
                tasks[dependency] >> tasks[cfg["name"]]

    gold_done = EmptyOperator(task_id="gold_done", outlets=[GOLD])
    list(tasks.values()) >> gold_done

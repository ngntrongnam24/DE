"""Staged Bronze ingestion DAG; intentionally outside the mounted Airflow DAG folder."""

import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.datasets import Dataset

sys.path.insert(0, str(Path(__file__).resolve().parent))

from task1_common import SRC_DIR, default_args, notify_sla_miss, spark_task

BRONZE_ORACLE = Dataset("lakehouse://bronze/oracle")
BRONZE_CSV = Dataset("lakehouse://bronze/csv")

with DAG(
    dag_id="bronze_ingestion_test",
    description="Ingest Oracle and CSV sources into Iceberg Bronze",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(hours=4),
    tags=["dataops", "bronze", "staged"],
    default_args=default_args(execution_timeout=timedelta(hours=3)),
    sla_miss_callback=notify_sla_miss,
) as dag:
    ingest_oracle = spark_task(
        task_id="submit_oracle_bronze",
        application="ingestion/oracle_ingestor.py",
        config_path=SRC_DIR / "config" / "bronze_tables.yaml",
        sla=timedelta(hours=3),
        outlets=[BRONZE_ORACLE],
    )

    ingest_csv = spark_task(
        task_id="submit_csv_bronze",
        application="ingestion/csv_ingestor.py",
        config_path=SRC_DIR / "config" / "bronze_csv_tables.yaml",
        sla=timedelta(hours=1),
        outlets=[BRONZE_CSV],
    )

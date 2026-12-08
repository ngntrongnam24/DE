import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from airflow import DAG

from pipeline_dag_common import spark_job


with DAG(
    dag_id="build_gold_star",
    description="Build fact and dimension tables from validated Silver data",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "gold", "star-schema"],
    default_args={
        "owner": "dataops",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=60),
    },
) as dag:
    spark_job("build_gold_star_schema", "build_gold_star.py")

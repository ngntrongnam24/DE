from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

with DAG(
    dag_id="test_bronze_connectivity",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    # Các job kiểm tra dùng cùng cấu hình và hàng đợi Spark với job nghiệp vụ.
    default_args={"conn_id": "spark_default", "deploy_mode": "client"},
    tags=["test"],
) as dag:
    submit_test_job = SparkSubmitOperator(
        task_id="submit_test_job",
        application="/opt/airflow/jobs/test_bronze_connectivity.py",
    )

    submit_silver_test_job = SparkSubmitOperator(
        task_id="submit_silver_test_job",
        application="/opt/airflow/jobs/test_silver_connectivity.py",
    )

    submit_gold_test_job = SparkSubmitOperator(
        task_id="submit_gold_test_job",
        application="/opt/airflow/jobs/test_gold_connectivity.py",
    )

    submit_test_job >> submit_silver_test_job >> submit_gold_test_job

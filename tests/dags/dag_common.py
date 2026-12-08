"""Cấu hình SparkSubmitOperator dùng chung cho các DAG ingestion bronze.

File này chứa:
- Danh sách Maven packages (Iceberg, Hadoop-AWS, Oracle JDBC)
- Spark conf mặc định
- Tham số audit (truyền batch_id, dag_id, task_id, try_number vào run_audit.py)
- Hàm helper `spark_ingest_task()` để tạo SparkSubmitOperator nhanh
"""

import os
from datetime import timedelta
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# ──────────────────────────────────────────────────────────────────────
# Maven packages – phải khớp với bản Spark 3.5 đang dùng
# ──────────────────────────────────────────────────────────────────────
SPARK_PACKAGES = (
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,"
    "org.apache.iceberg:iceberg-aws-bundle:1.6.1,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.620,"
    "com.oracle.database.jdbc:ojdbc11:23.4.0.24.05"
)

# ──────────────────────────────────────────────────────────────────────
# Spark conf dùng chung
# ──────────────────────────────────────────────────────────────────────
SPARK_CONF = {
    "spark.driver.extraJavaOptions": "-Daws.region=us-east-1",
    "spark.executor.extraJavaOptions": "-Daws.region=us-east-1",
    "spark.pyspark.python": "/usr/local/bin/python3.12",
    "spark.sql.shuffle.partitions": "8",
}

DEFAULT_ARGS = {
    "owner": "dataops",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# ──────────────────────────────────────────────────────────────────────
# Tham số audit context – Airflow template → truyền cho run_audit.py
# (batch_id, dag_id, task_id, try_number)
# ──────────────────────────────────────────────────────────────────────
RUN_CONTEXT_ARGS = [
    "--batch-code",    "{{ run_id }}",
    "--dag-id",      "{{ dag.dag_id }}",
    "--task-id",     "{{ task.task_id }}",
    "--try-number",  "{{ ti.try_number }}",
]

ORACLE_ENV = {
    "ORACLE_HOST": os.environ.get("ORACLE_HOST", "oracle-db").strip(),
    "ORACLE_PORT": os.environ.get("ORACLE_PORT", "1521"),
    "ORACLE_SERVICE": os.environ.get("ORACLE_SERVICE", os.environ.get("ORACLE_SERVICE_NAME", "XEPDB1")),
    "ORACLE_APP_USER": os.environ.get("ORACLE_APP_USER", ""),
    "ORACLE_APP_USER_PASSWORD": os.environ.get("ORACLE_APP_USER_PASSWORD", ""),
}

def spark_task(task_id, application, extra_args=None, with_run_context=True,
               env_vars=None, extra_conf=None):
    args = (RUN_CONTEXT_ARGS if with_run_context else []) + (extra_args or [])
    return SparkSubmitOperator(
        task_id=task_id,
        application=application,
        application_args=args,
        conn_id="spark_default",
        deploy_mode="client",
        conf={**SPARK_CONF, **(extra_conf or {})},
        env_vars=env_vars or {},
    )



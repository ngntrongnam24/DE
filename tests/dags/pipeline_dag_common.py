"""Shared SparkSubmit configuration for the isolated retail pipeline DAGs."""

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


SPARK_PACKAGES = (
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,"
    "org.apache.iceberg:iceberg-aws-bundle:1.6.1,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.620,"
    "com.oracle.database.jdbc:ojdbc11:23.4.0.24.05"
)

SPARK_CONF = {
    "spark.driver.extraJavaOptions": "-Daws.region=us-east-1",
    "spark.executor.extraJavaOptions": "-Daws.region=us-east-1",
    "spark.pyspark.python": "/usr/local/bin/python3.12",
    "spark.sql.shuffle.partitions": "8",
}


def spark_job(task_id: str, application: str) -> SparkSubmitOperator:
    return SparkSubmitOperator(
        task_id=task_id,
        application=f"/opt/airflow/jobs/{application}",
        application_args=[
            "--batch-id",
            "{{ dag_run.conf.get('batch_id', dag_run.run_id) }}",
            "--source-mode",
            "{{ dag_run.conf.get('source_mode', 'oracle') }}",
            "--target-suffix",
            "{{ dag_run.conf.get('target_suffix', '') }}",
        ],
        conn_id="spark_default",
        deploy_mode="client",
        packages=SPARK_PACKAGES,
        repositories="https://repo.maven.apache.org/maven2",
        conf=SPARK_CONF,
    )

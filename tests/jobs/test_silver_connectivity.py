"""Test doc tang bronze, transform don gian, ghi sang tang silver tren Iceberg/MinIO."""

from pyspark.sql import functions as F

from common.spark_session import get_spark_session


def test_read_bronze(spark):
    print(">>> [1/2] Doc bang lakehouse.bronze.test_connectivity")
    df = spark.table("lakehouse.bronze.test_connectivity")
    df.show()
    return df


def test_write_silver(spark, bronze_df):
    print(">>> [2/2] Transform va ghi sang lakehouse.silver.test_connectivity")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    silver_df = (
        bronze_df
        .filter(F.col("status") == "ok")
        .withColumnRenamed("status", "status_std")
        .withColumn("loaded_at", F.current_timestamp())
    )
    silver_df.writeTo("lakehouse.silver.test_connectivity").createOrReplace()
    spark.table("lakehouse.silver.test_connectivity").show()


if __name__ == "__main__":
    spark = get_spark_session("test_silver_connectivity")
    try:
        bronze_df = test_read_bronze(spark)
        test_write_silver(spark, bronze_df)
        print(">>> TAT CA TEST PASS")
    finally:
        spark.stop()

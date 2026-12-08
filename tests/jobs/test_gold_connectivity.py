"""Test doc tang silver, aggregate don gian, ghi sang tang gold tren Iceberg/MinIO."""

from pyspark.sql import functions as F

from common.spark_session import get_spark_session


def test_read_silver(spark):
    print(">>> [1/2] Doc bang lakehouse.silver.test_connectivity")
    df = spark.table("lakehouse.silver.test_connectivity")
    df.show()
    return df


def test_write_gold(spark, silver_df):
    print(">>> [2/2] Aggregate va ghi sang lakehouse.gold.test_connectivity")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")
    gold_df = (
        silver_df
        .groupBy("status_std")
        .agg(
            F.count("*").alias("total_count"),
            F.max("loaded_at").alias("last_loaded_at"),
        )
    )
    gold_df.writeTo("lakehouse.gold.test_connectivity").createOrReplace()
    spark.table("lakehouse.gold.test_connectivity").show()


if __name__ == "__main__":
    spark = get_spark_session("test_gold_connectivity")
    try:
        silver_df = test_read_silver(spark)
        test_write_gold(spark, silver_df)
        print(">>> TAT CA TEST PASS")
    finally:
        spark.stop()

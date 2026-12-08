"""Test ket noi Spark <-> Iceberg (MinIO) va Spark <-> Oracle truoc khi viet job ingest bronze thuc."""

import os

from common.spark_session import get_spark_session


def test_sql_sanity(spark):
    print(">>> [1/3] Spark SQL co ban")
    spark.sql("SELECT 1 AS test_col").show()


def test_iceberg_write_read(spark):
    print(">>> [2/3] Ghi/doc Iceberg tren MinIO (namespace bronze)")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
    df = spark.createDataFrame([(1, "ok"), (2, "ok")], ["id", "status"])
    df.writeTo("lakehouse.bronze.test_connectivity").createOrReplace()
    spark.table("lakehouse.bronze.test_connectivity").show()


def test_oracle_jdbc(spark):
    print(">>> [3/3] Ket noi JDBC toi Oracle")
    df = (
        spark.read.format("jdbc")
        .option("url", "jdbc:oracle:thin:@oracle-db:1521/XEPDB1")
        .option("driver", "oracle.jdbc.OracleDriver")
        .option("dbtable", "(SELECT 1 AS test_col FROM DUAL)")
        .option("user", os.environ["ORACLE_APP_USER"])
        .option("password", os.environ["ORACLE_APP_USER_PASSWORD"])
        .load()
    )
    df.show()


if __name__ == "__main__":
    spark = get_spark_session("test_bronze_connectivity")
    try:
        test_sql_sanity(spark)
        test_iceberg_write_read(spark)
        test_oracle_jdbc(spark)
        print(">>> TAT CA TEST PASS")
    finally:
        spark.stop()

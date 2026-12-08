"""Tiện ích test dùng chung cho tests/silver và tests/gold (import được nhờ `pythonpath = src tests` trong pytest.ini).

- SparkSession local[1] + Iceberg InMemoryCatalog tên `test_lh` (không cần MinIO / Iceberg REST / Docker).
- Jar Iceberg nạp qua extraClassPath (trên Windows `spark.jars.packages` đòi winutils);
  tự tải về ~/.cache/spark-test-jars lần đầu, hoặc chỉ định sẵn bằng biến môi trường ICEBERG_SPARK_JAR.
- Dữ liệu test tạo bằng file JSON + schema thay vì createDataFrame(list) để chạy được cả
  trên Python mới (PySpark 3.5 không pickle được trên Python 3.13+).
"""

import json
import os
import sys
import urllib.request
from itertools import count
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from common.ddl import ensure_table

CATALOG = "test_lh"
ICEBERG_VERSION = "1.6.1"
ICEBERG_JAR_NAME = f"iceberg-spark-runtime-3.5_2.12-{ICEBERG_VERSION}.jar"
ICEBERG_JAR_URL = (
    f"https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/{ICEBERG_VERSION}/{ICEBERG_JAR_NAME}"
)
# Để ngoài project: extraClassPath của Spark hỏng với đường dẫn có dấu cách / ký tự Unicode ("slide TPBank", "Học")
CACHE_DIR = Path.home() / ".cache" / "spark-test-jars"

_file_seq = count()


def _iceberg_jar() -> str:
    env_jar = os.environ.get("ICEBERG_SPARK_JAR")
    if env_jar:
        return env_jar
    jar = CACHE_DIR / ICEBERG_JAR_NAME
    if not jar.exists():
        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        tmp = jar.with_suffix(".part")
        urllib.request.urlretrieve(ICEBERG_JAR_URL, tmp)
        tmp.replace(jar)
    return jar.as_posix()


def build_spark_session() -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[1]")
        .appName("lakehouse_tests")
        .config("spark.driver.extraClassPath", _iceberg_jar())
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.inmemory.InMemoryCatalog")
        # Giống spark-defaults.conf: vectorized reader Iceberg 1.6.1 làm hỏng dữ liệu cột chuỗi rồi crash JVM
        # (tái hiện cả trên Java 17 khi đọc gold.dim_date)
        .config("spark.sql.iceberg.vectorization.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    return session


def df_from_rows(spark: SparkSession, tmp_dir: Path, rows: list[dict], schema: str | StructType) -> DataFrame:
    """Dựng DataFrame từ list dict qua file JSON. Timestamp viết dạng 'YYYY-MM-DDTHH:MM:SS' (UTC)."""
    path = tmp_dir / f"data_{next(_file_seq)}.json"
    path.write_text("\n".join(json.dumps(r) for r in rows), encoding="utf-8")
    return spark.read.schema(schema).json(str(path))


def append_rows(spark: SparkSession, tmp_dir: Path, full_table: str, rows: list[dict], defaults: dict | None = None) -> None:
    """Append dòng vào 1 bảng Iceberg đã có, schema lấy từ chính bảng; cột không truyền lấy từ `defaults` hoặc NULL."""
    schema = spark.table(full_table).schema
    full_rows = [{**(defaults or {}), **r} for r in rows]
    df_from_rows(spark, tmp_dir, full_rows, schema).writeTo(full_table).append()


def build_bronze_df(spark: SparkSession, tmp_dir: Path, entity: str, rows: list[dict], source_system: str,
                    ingested_at: str, batch: str = "b1") -> DataFrame:
    """DataFrame đúng schema Bronze (cột và thứ tự lấy từ src/sql/ddl/bronze/<entity>.sql).

    Cột không truyền -> NULL, riêng is_deleted mặc định False.
    """
    # Tạo 1 bảng mẫu từ DDL thật để lấy schema, giống cách ingestor làm
    template = ensure_table(spark, "bronze", f"ddl_{entity}", CATALOG, "testkit_bronze", ddl_name=entity)
    schema = spark.table(template).schema
    is_csv = source_system == "csv"
    full_rows = [
        {
            "is_deleted": False,
            **r,
            "_ingested_at": ingested_at,
            "_batch_code": f"test_{batch}",
            "_batch_id": f"uuid-{batch}",
            "_source_system": source_system,
            "_source_file": f"{ingested_at[:10]}.csv" if is_csv else None,
            "_file_date": ingested_at[:10] if is_csv else None,
        }
        for r in rows
    ]
    return df_from_rows(spark, tmp_dir, full_rows, schema)

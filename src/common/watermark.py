"""Tìm mốc đã nạp (watermark), để lần sau chỉ đọc dữ liệu mới hơn mốc này."""

from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.logger import get_logger

logger = get_logger(__name__)


def get_table_max(spark: SparkSession, full_table: str, column: str, condition: str = "true"):
    """Lấy giá trị lớn nhất của một cột, chỉ tính các dòng thỏa điều kiện.
    Bảng chưa có hoặc không có dòng nào thì trả về None."""
    if not spark.catalog.tableExists(full_table):
        logger.info(f"Chưa có bảng {full_table}")
        return None

    value = spark.table(full_table).filter(condition).selectExpr(f"max({column})").first()[0]
    logger.info(f"Mốc đã nạp của {full_table}.{column}: {value}")
    return value


def get_last_watermark(spark: SparkSession, full_table: str, watermark_column: str, source_system: str):
    """Mốc của một nguồn (oracle | csv) trong bảng Bronze dùng chung, vd lakehouse.bronze.customers."""
    return get_table_max(spark, full_table, watermark_column, f"_source_system = '{source_system}'")


def get_silver_watermarks(spark: SparkSession, silver_table: str, quarantine_table: str, watermark_column: str) -> dict:
    """Mốc của một bảng Silver theo từng nguồn, vd {"oracle": <mốc>, "csv": <mốc>}.
    Nguồn chưa nạp lần nào thì không có trong kết quả.

    Tính cả dòng lỗi trong Quarantine, để dòng lỗi không bị đọc lại. Bảng Quarantine dùng chung cho
    mọi bảng Silver nên chỉ lấy dòng lỗi của đúng bảng này, nếu không sẽ lấy nhầm mốc của bảng khác.
    """
    columns = ["_source_system", watermark_column]
    loaded = []  # các dòng đã xử lý: dòng đúng (Silver) + dòng lỗi của bảng này (Quarantine)
    if spark.catalog.tableExists(silver_table):
        loaded.append(spark.table(silver_table).select(*columns))
    if spark.catalog.tableExists(quarantine_table):
        this_table = F.col("table_rejects") == silver_table.split(".")[-1]
        loaded.append(spark.table(quarantine_table).filter(this_table).select(*columns))
    if not loaded:
        return {}

    all_loaded = reduce(DataFrame.unionByName, loaded)
    per_source = all_loaded.groupBy("_source_system").agg(F.max(watermark_column).alias("watermark")).collect()

    watermarks = {row["_source_system"]: row["watermark"] for row in per_source if row["watermark"] is not None}
    logger.info(f"Mốc đã nạp của {silver_table}.{watermark_column} theo nguồn: {watermarks}")
    return watermarks


def build_incremental_predicate(watermark_column: str, last_value) -> str | None:
    """Tạo điều kiện WHERE cho Oracle để chỉ lấy dòng mới. Chưa có mốc thì trả về None."""
    if last_value is None:
        return None
    value = last_value.strftime("%Y-%m-%d %H:%M:%S.%f")
    return f"\"{watermark_column}\" > TO_TIMESTAMP('{value}', 'YYYY-MM-DD HH24:MI:SS.FF6')"

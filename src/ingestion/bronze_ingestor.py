"""Nạp dữ liệu nguồn (Oracle, file CSV) vào tầng Bronze.

Cách chạy (Airflow: mỗi bảng 1 DAG, mỗi nguồn 1 task):
    spark-submit bronze_ingestor.py --source oracle                    # mọi bảng có nguồn oracle
    spark-submit bronze_ingestor.py --source csv --tables customers    # chỉ bảng customers

"Lấy gì, đẩy vào đâu" không viết trong code mà khai báo ở 2 chỗ:
    config/bronze_tables.yaml     nguồn nào -> bảng Bronze nào, cột nguồn nào -> cột Bronze nào
    sql/ddl/bronze/<bảng>.sql     bảng Bronze có những cột nào, kiểu gì

Mỗi entity (customers, stores, products, sales) có đúng 1 bảng Bronze.
Oracle và CSV cùng ghi vào bảng đó, phân biệt bằng cột _source_system.

Các bước nạp 1 bảng (hàm load_table):
    1. Tạo bảng Bronze từ DDL nếu chưa có
    2. Tìm mốc đã nạp của nguồn này (mỗi nguồn một mốc riêng)
    3. Đọc phần mới hơn mốc                       <- read_oracle() hoặc read_csv()
    4. Đổi sang đúng cột, đúng kiểu của Bronze, thêm các cột metadata _*
    5. Ghi vào Bronze
    6. Ghi nhật ký chạy vào audit.etl_run_log

Mã thoát báo cho Airflow: 0 = có dữ liệu mới, 1 = có bảng lỗi, 99 = không có gì mới (task Skipped).
"""

import argparse
import os
import re
import sys
from pathlib import Path

from pyspark.sql import Column, DataFrame, DataFrameReader, SparkSession
from pyspark.sql import functions as F

from common.config_loader import load_table_configs
from common.ddl import ensure_table, require_columns
from common.iceberg_writer import latest_snapshot_id, write_bronze
from common.logger import get_logger
from common.run_audit import RunAuditLogger, RunContext, TableRunRecord, add_run_context_args
from common.spark_session import get_spark_session
from common.watermark import build_incremental_predicate, get_last_watermark

CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "bronze_tables.yaml"
DATA_ROOT = Path(__file__).resolve().parents[2] / "data"  # thư mục chứa file CSV

# Cột do pipeline thêm vào cuối mỗi dòng Bronze (không đến từ nguồn)
METADATA_COLUMNS = ["_ingested_at", "_batch_code", "_batch_id", "_source_system", "_source_file", "_file_date"]

ORACLE_URL = "jdbc:oracle:thin:@oracle-db:1521/XEPDB1"
# Spark gửi biên chia luồng dạng chuỗi -> Oracle phải hiểu đúng định dạng này (tránh lỗi ORA-01843)
ORACLE_SESSION_INIT = "ALTER SESSION SET NLS_TIMESTAMP_FORMAT='YYYY-MM-DD HH24:MI:SS.FF6'"
CSV_FILE_NAME = re.compile(r"\d{4}-\d{2}-\d{2}\.csv")  # vd 2026-11-23.csv

NO_NEW_DATA_EXIT_CODE = 99  # xem infrastructure/airflow/plugins/ingest_operator.py

logger = get_logger("bronze_ingestor")


# =====================================================================
# Cấu hình: đọc bronze_tables.yaml
# =====================================================================

def load_sources(system: str, tables: list[str] | None = None) -> list[tuple[dict, dict]]:
    """Danh sách (bảng Bronze, nguồn) của một hệ thống nguồn, theo thứ tự trong yaml.

    Cấu hình của 1 nguồn = phần chung defaults.<system> + phần khai báo riêng của nguồn (phần riêng đè lên).
    Vd system = "oracle" -> [(bảng customers, nguồn CUSTOMERS), (bảng stores, nguồn STORES), ...]
    tables: chỉ lấy các bảng này, None = mọi bảng.
    """
    pairs = []
    for table in load_table_configs(CONFIG_PATH):
        if tables is not None and table["name"] not in tables:
            continue
        for source in table["sources"]:
            if source["system"] == system:
                pairs.append((table, {**table.get(system, {}), **source}))
    return pairs


def describe_source(source: dict) -> str:
    """Tên nguồn ghi vào nhật ký, vd LAKEHOUSE.CUSTOMERS hoặc data/customers."""
    if source["system"] == "oracle":
        return f"{source['schema'].upper()}.{source['table']}"
    return f"data/{source['folder']}"


# =====================================================================
# Bước 1: tạo bảng Bronze
# =====================================================================

def prepare_table(spark: SparkSession, table: dict, source: dict) -> tuple[str, dict[str, str]]:
    """Tạo bảng Bronze từ sql/ddl/bronze/<tên bảng>.sql nếu chưa có.

    Trả về (tên đầy đủ của bảng, {cột dữ liệu: kiểu}), vd {"customer_key": "int", "birthday": "date", ...}.
    """
    target = ensure_table(spark, "bronze", table["name"], table["catalog"], table["namespace"])

    # Cột đích khai báo trong yaml phải có trong DDL, sai tên thì dừng ngay
    declared = [*source["columns"], *source.get("constants", {})]
    require_columns(spark, target, declared, CONFIG_PATH.name)

    schema = {
        field.name: field.dataType.simpleString()
        for field in spark.table(target).schema.fields
        if field.name not in METADATA_COLUMNS
    }
    return target, schema


# =====================================================================
# Bước 2: mốc nạp
# =====================================================================

def watermark_columns(source: dict) -> tuple[str, str]:
    """Cột dùng làm mốc nạp: (tên trong dữ liệu vừa đọc từ nguồn, tên trong bảng Bronze).

    - csv   : ngày trong tên file (_file_date), cùng tên ở cả 2 phía
    - oracle: watermark_column trong yaml (vd updated_at) và cột Bronze được ánh xạ từ nó
    """
    if source["system"] == "csv":
        return "_file_date", "_file_date"

    source_column = source["watermark_column"]
    for bronze_column, mapped_from in source["columns"].items():
        if mapped_from == source_column:
            return source_column, bronze_column
    raise ValueError(f"watermark_column '{source_column}' chưa được ánh xạ trong columns ({CONFIG_PATH.name})")


# =====================================================================
# Bước 3: đọc phần mới của nguồn
# Mỗi nguồn có 1 hàm đọc, cùng dạng: (spark, source, last_watermark) -> DataFrame, None = không có gì mới
# =====================================================================

def read_oracle(spark: SparkSession, source: dict, last_watermark) -> DataFrame:
    """Đọc từ Oracle các dòng có watermark_column mới hơn mốc. Chưa có mốc (lần đầu) thì đọc cả bảng."""
    query = _oracle_select(source)
    condition = build_incremental_predicate(source["watermark_column"], last_watermark)
    if condition:
        query += f" WHERE {condition}"

    reader = _jdbc_reader(spark, query).option("fetchsize", source["fetch_size"])
    if source["num_partitions"] > 1:
        reader = _read_in_parallel(spark, reader, query, source)
    return reader.load()


def _oracle_select(source: dict) -> str:
    """SELECT đúng các cột nguồn được ánh xạ trong yaml (thêm cột mốc / cột chia luồng nếu chưa có)."""
    columns = [*source["columns"].values(), source["watermark_column"], _partition_column(source)]
    unique_columns = dict.fromkeys(columns)  # bỏ trùng, giữ thứ tự
    return "SELECT " + ", ".join(f'"{c}"' for c in unique_columns) + f" FROM {source['table']}"


def _partition_column(source: dict) -> str:
    return source.get("partition_column", source["watermark_column"])


def _jdbc_reader(spark: SparkSession, query: str) -> DataFrameReader:
    """Chuẩn bị đọc kết quả của một câu SELECT trên Oracle."""
    return spark.read.format("jdbc").options(
        url=ORACLE_URL,
        driver="oracle.jdbc.OracleDriver",
        user=os.environ["ORACLE_APP_USER"],
        password=os.environ["ORACLE_APP_USER_PASSWORD"],
        sessionInitStatement=ORACLE_SESSION_INIT,
        dbtable=f"({query}) src",
    )


def _read_in_parallel(spark: SparkSession, reader: DataFrameReader, query: str, source: dict) -> DataFrameReader:
    """Bảng lớn: chia khoảng [MIN, MAX] của cột chia luồng thành num_partitions phần, mỗi phần 1 luồng đọc."""
    column = _partition_column(source)
    bounds = _jdbc_reader(spark, f'SELECT MIN("{column}") AS "low", MAX("{column}") AS "high" FROM ({query})').load().first()
    if bounds["low"] is None:  # không có dòng nào -> đọc 1 luồng là đủ
        return reader
    return reader.options(
        partitionColumn=column,
        lowerBound=bounds["low"],
        upperBound=bounds["high"],
        numPartitions=source["num_partitions"],
    )


def read_csv(spark: SparkSession, source: dict, last_watermark) -> DataFrame | None:
    """Đọc các file data/<folder>/YYYY-MM-DD.csv có ngày mới hơn mốc. Không có file mới thì trả về None.

    Mọi cột đọc lên đều là chuỗi (ép kiểu ở bước 4). Thêm tên file và ngày của file vào từng dòng.
    """
    files = _new_csv_files(DATA_ROOT / source["folder"], last_watermark)
    if not files:
        return None

    file_name = F.col("_metadata.file_name")  # cột ẩn Spark có sẵn khi đọc file
    return spark.read.csv(
        [str(f) for f in files],
        header=source["header"],
        sep=source["delimiter"],
        encoding=source["encoding"],
    ).withColumns({
        "_source_file": file_name,
        "_file_date": F.substring(file_name, 1, 10),  # 10 ký tự đầu của tên file: YYYY-MM-DD
    })


def _new_csv_files(folder: Path, last_date: str | None) -> list[Path]:
    """Các file đặt tên đúng dạng YYYY-MM-DD.csv và có ngày mới hơn ngày đã nạp (chưa nạp lần nào: lấy hết)."""
    new_files = []
    for file in sorted(folder.glob("*.csv")):
        if not CSV_FILE_NAME.fullmatch(file.name):
            logger.warning(f"Bỏ qua file sai tên (cần YYYY-MM-DD.csv): {file}")
        elif last_date is None or file.stem > last_date:  # file.stem = tên file bỏ đuôi .csv
            new_files.append(file)
    return new_files


READERS = {"oracle": read_oracle, "csv": read_csv}


# =====================================================================
# Bước 4: đổi sang đúng cột, đúng kiểu của Bronze
# =====================================================================

def map_columns(df: DataFrame, source: dict, schema: dict[str, str]) -> DataFrame:
    """Tạo từng cột của bảng Bronze theo ánh xạ trong yaml, đúng thứ tự và đúng kiểu của DDL.

    Giá trị của 1 cột Bronze lấy từ:
        columns   -> cột nguồn tương ứng            vd customer_key: customer_key
        constants -> giá trị cố định                vd is_deleted: false (CSV không có cột này)
        không có  -> NULL (kèm cảnh báo)
    """
    columns, constants = source["columns"], source.get("constants", {})

    missing = [c for c in columns.values() if c not in df.columns]
    if missing:
        raise ValueError(f"Nguồn thiếu cột {missing} (được ánh xạ trong {CONFIG_PATH.name})")

    unused = [c for c in df.columns if c not in columns.values() and c not in METADATA_COLUMNS]
    if unused:
        logger.warning(f"Bỏ qua cột nguồn không được ánh xạ: {unused}")
    no_source = [c for c in schema if c not in columns and c not in constants]
    if no_source:
        logger.warning(f"Cột Bronze không có nguồn, để NULL: {no_source}")

    def value_of(bronze_column: str) -> Column:
        if bronze_column in columns:
            return F.col(columns[bronze_column])
        if bronze_column in constants:
            return F.lit(constants[bronze_column])
        return F.lit(None)

    data = [value_of(c).cast(data_type).alias(c) for c, data_type in schema.items()]
    file_info = [c for c in ("_source_file", "_file_date") if c in df.columns]  # chỉ CSV có
    return df.select(*data, *file_info)


def add_metadata(df: DataFrame, ctx: RunContext, system: str) -> DataFrame:
    """Thêm các cột metadata _* vào cuối mỗi dòng: lúc nạp, lần chạy nào, từ nguồn nào, file nào."""
    for column in ("_source_file", "_file_date"):
        if column not in df.columns:  # Oracle không có file nên để trống
            df = df.withColumn(column, F.lit(None).cast("string"))

    df = df.withColumns({
        "_ingested_at": F.current_timestamp(),
        "_batch_code": F.lit(ctx.batch_code),
        "_batch_id": F.lit(ctx.batch_id),
        "_source_system": F.lit(system),
    })
    data_columns = [c for c in df.columns if c not in METADATA_COLUMNS]
    return df.select(*data_columns, *METADATA_COLUMNS)


def cast_failure_checks(df: DataFrame, source: dict, schema: dict[str, str]) -> list[Column]:
    """Với mỗi cột được ánh xạ: đếm số giá trị có dữ liệu nhưng ép sang kiểu Bronze thì thành NULL (vd quantity = "abc").
    Trả về danh sách phép đếm để gộp vào cùng 1 lần quét dữ liệu."""
    checks = []
    for bronze_column, source_column in source["columns"].items():
        data_type = schema[bronze_column]
        if data_type == "string":  # ép sang chuỗi không bao giờ lỗi
            continue
        value = F.col(source_column)
        failed = value.isNotNull() & value.cast(data_type).isNull()
        checks.append(F.count_if(failed).alias(f"cast_fail__{bronze_column}"))
    return checks


# =====================================================================
# Luồng nạp 1 bảng (bước 1 -> 5)
# =====================================================================

def load_table(spark: SparkSession, table: dict, source: dict, ctx: RunContext, record: TableRunRecord) -> None:
    """Nạp phần mới của 1 nguồn vào 1 bảng Bronze. Kết quả (số dòng, mốc, snapshot) ghi vào record."""
    system, name = source["system"], table["name"]

    # Bước 1
    target, schema = prepare_table(spark, table, source)

    # Bước 2: mốc chỉ tính trên các dòng của nguồn này
    source_watermark, bronze_watermark = watermark_columns(source)
    last_watermark = get_last_watermark(spark, target, bronze_watermark, system)

    # Bước 3
    rows = READERS[system](spark, source, last_watermark)
    if rows is None:
        logger.info(f"[{name}] {describe_source(source)}: không có dữ liệu mới")
        record.set_watermarks(last_watermark, last_watermark)
        record.mark_skipped()
        return

    rows = rows.cache()  # dùng 2 lần (đếm và ghi) nhưng chỉ đọc nguồn 1 lần
    try:
        # Đếm số dòng, mốc mới và giá trị sai kiểu trong 1 lần quét
        stats = rows.agg(
            F.count("*").alias("row_count"),
            F.max(source_watermark).alias("new_watermark"),
            *cast_failure_checks(rows, source, schema),
        ).first().asDict()

        record.rows_read = stats["row_count"]
        record.set_watermarks(last_watermark, stats["new_watermark"] or last_watermark)
        if system == "csv":
            record.source_file_count = rows.select("_source_file").distinct().count()

        if stats["row_count"] == 0:
            logger.info(f"[{name}] {describe_source(source)}: không có dòng mới")
            record.mark_skipped()
            return

        cast_failures = {k.removeprefix("cast_fail__"): v for k, v in stats.items() if k.startswith("cast_fail__") and v}
        if cast_failures:
            logger.warning(f"[{name}] Giá trị bị NULL do sai kiểu: {cast_failures}")

        # Bước 4
        bronze = add_metadata(map_columns(rows, source, schema), ctx, system)

        # Bước 5: thêm vào cuối. Lần nạp đầu của nguồn này (chưa có mốc) thì thay dữ liệu cũ của chính nguồn đó
        write_bronze(bronze, target, system, first_load=last_watermark is None)
    finally:
        rows.unpersist()

    record.rows_written = stats["row_count"]
    record.snapshot_id = latest_snapshot_id(spark, target)
    logger.info(f"[{name}] Đã ghi {stats['row_count']} dòng từ {describe_source(source)} vào {target}")


# =====================================================================
# Điểm chạy: spark-submit bronze_ingestor.py --source oracle|csv
# =====================================================================

def parse_args(table_names: list[str]) -> argparse.Namespace:
    # Airflow truyền thêm: --batch-code, --dag-id, --task-id, --try-number (để ghi nhật ký)
    parser = argparse.ArgumentParser(description="Nạp nguồn -> Bronze")
    parser.add_argument("--source", required=True, choices=list(READERS), help="Hệ thống nguồn cần nạp")
    parser.add_argument("--tables", nargs="+", choices=table_names, default=table_names,
                        help="Bảng cần nạp, bỏ trống = tất cả")
    add_run_context_args(parser)
    return parser.parse_args()


def main() -> None:
    args = parse_args([table["name"] for table in load_table_configs(CONFIG_PATH)])
    system = args.source
    ctx = RunContext.from_args(args, job_name=f"{system}_ingestor")
    logger.extra["batch_id"] = ctx.batch_code
    logger.info(f"source={system} tables={args.tables} batch_code={ctx.batch_code} batch_id={ctx.batch_id}")

    run_log = RunAuditLogger(ctx)  # Bước 6: nhật ký chạy -> audit.etl_run_log
    spark = get_spark_session(app_name=f"{system}_bronze_ingestor")
    failed_tables = []
    try:
        for table, source in load_sources(system, args.tables):
            target_table = f"{table['catalog']}.{table['namespace']}.{table['name']}"
            try:
                with run_log.track(target_table, system, describe_source(source), source["load_mode"]) as record:
                    load_table(spark, table, source, ctx, record)
            except Exception:
                # Một bảng lỗi thì ghi nhận rồi nạp tiếp các bảng còn lại
                logger.exception(f"[{table['name']}] Nạp lỗi")
                failed_tables.append(table["name"])
    finally:
        run_log.flush(spark)  # luôn ghi nhật ký, kể cả khi có bảng lỗi
        spark.stop()

    if failed_tables:
        logger.error(f"Các bảng nạp lỗi: {failed_tables}")
        sys.exit(1)  # Airflow đánh dấu task FAILED

    # Không bảng nào có dữ liệu mới -> Airflow đánh dấu Skipped, không kích hoạt Silver.
    # Chỉ xét lần chạy đầu: nếu lần 1 đã ghi một phần rồi lỗi thì lần chạy lại vẫn phải cho Silver chạy.
    if ctx.try_number == 1 and all(record.status == "SKIPPED" for record in run_log.records):
        logger.info("Không có dữ liệu mới")
        sys.exit(NO_NEW_DATA_EXIT_CODE)


if __name__ == "__main__":
    main()

"""Ingest Bronze: ánh xạ cột trong bronze_tables.yaml, 2 nguồn ghi chung 1 bảng, mốc nạp tách theo nguồn."""

import pytest

from common.ddl import require_columns
from common.iceberg_writer import write_bronze
from common.run_audit import RunContext, TableRunRecord
from common.watermark import get_last_watermark
from ingestion import bronze_ingestor as ingestor
from testkit import CATALOG, df_from_rows

NS = "unit_bronze"
CTX = RunContext(batch_id="uuid-1", batch_code="test_b1", job_name="test")
CSV_HEADER = "customer_key,gender,name,city,state_code,state,zip_code,country,continent,birthday,updated_at"


def source_of(system: str, name: str = "customers") -> tuple[dict, dict]:
    """Lấy cấu hình thật trong bronze_tables.yaml, chỉ đổi catalog / namespace sang catalog test."""
    for table, source in ingestor.load_sources(system):
        if table["name"] == name:
            return {**table, "catalog": CATALOG, "namespace": NS}, source
    raise KeyError(name)


@pytest.fixture
def fresh(spark):
    spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{NS}.customers")


@pytest.fixture
def data_root(tmp_path, monkeypatch):
    """Thư mục data/ tạm cho nguồn CSV."""
    root = tmp_path / "data"
    monkeypatch.setattr(ingestor, "DATA_ROOT", root)
    return root


def write_csv(root, day: str, lines: list[str]) -> None:
    folder = root / "customers"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"{day}.csv").write_text("\n".join([CSV_HEADER, *lines]) + "\n", encoding="utf-8")


def run_csv(spark) -> TableRunRecord:
    table, source = source_of("csv")
    record = TableRunRecord(f"{CATALOG}.{NS}.customers", "csv", "data/customers", source["load_mode"])
    ingestor.load_table(spark, table, source, CTX, record)
    return record


def oracle_rows(spark, tmp_path, rows: list[dict]):
    """Giả lập kết quả JDBC: cột nguồn Oracle, kiểu thô."""
    schema = ("customer_key int, gender string, name string, city string, state_code string, state string, "
              "zip_code string, country string, continent string, birthday date, is_deleted int, updated_at timestamp")
    return df_from_rows(spark, tmp_path, rows, schema)


def test_yaml_maps_every_ddl_column(spark):
    """Mọi cột dữ liệu trong DDL Bronze đều có nguồn (columns hoặc constants) ở cả oracle lẫn csv."""
    for system in ingestor.READERS:
        for table, source in ingestor.load_sources(system):
            _, schema = ingestor.prepare_table(spark, {**table, "catalog": CATALOG, "namespace": NS}, source)
            mapped = set(source["columns"]) | set(source.get("constants", {}))
            assert set(schema) - mapped == set(), f"{system}.{table['name']} thiếu ánh xạ"
            ingestor.watermark_columns(source)  # cột mốc phải được ánh xạ


def test_csv_first_load_then_only_new_files(spark, data_root, fresh):
    write_csv(data_root, "2026-01-01", ["1,Male,An,hanoi,HN,Ha Noi,100000,Vietnam,Asia,1990-06-15,2026-01-01 08:00:00"])
    first = run_csv(spark)
    assert (first.rows_read, first.rows_written, first.source_file_count) == (1, 1, 1)
    assert first.watermark_to == "2026-01-01"

    row = spark.table(f"{CATALOG}.{NS}.customers").first()
    assert row["customer_key"] == 1 and row["birthday"].isoformat() == "1990-06-15"
    assert row["is_deleted"] is False                                    # constants: CSV không có is_deleted
    assert (row["_source_system"], row["_file_date"], row["_source_file"]) == ("csv", "2026-01-01", "2026-01-01.csv")

    # Lần sau chỉ đọc file mới hơn mốc _file_date
    write_csv(data_root, "2026-01-02", ["2,Female,Binh,hue,HUE,Hue,530000,Vietnam,Asia,,2026-01-02 08:00:00"])
    second = run_csv(spark)
    assert (second.source_file_count, second.rows_written) == (1, 1)
    assert spark.table(f"{CATALOG}.{NS}.customers").count() == 2

    # Không có file mới -> SKIPPED
    assert run_csv(spark).status == "SKIPPED"


def test_oracle_and_csv_share_table_with_separate_watermarks(spark, tmp_path, data_root, fresh):
    write_csv(data_root, "2026-01-01", ["1,Male,An,hanoi,HN,Ha Noi,100000,Vietnam,Asia,1990-06-15,2026-01-01 08:00:00"])
    run_csv(spark)

    table, source = source_of("oracle")
    target, schema = ingestor.prepare_table(spark, table, source)
    assert target == f"{CATALOG}.{NS}.customers"                         # cùng bảng với CSV
    assert ingestor.watermark_columns(source) == ("updated_at", "updated_at")
    assert get_last_watermark(spark, target, "updated_at", "oracle") is None   # mốc Oracle chưa có dù bảng đã có dòng CSV

    raw = oracle_rows(spark, tmp_path, [
        {"customer_key": 1, "name": "An", "is_deleted": 0, "updated_at": "2026-02-01T00:00:00"},
        {"customer_key": 9, "name": "Chi", "is_deleted": 1, "updated_at": "2026-02-03T00:00:00"},
    ])
    bronze = ingestor.add_metadata(ingestor.map_columns(raw, source, schema), CTX, "oracle")
    write_bronze(bronze, target, "oracle", first_load=True)

    by_system = {r["_source_system"]: r["count"] for r in spark.table(target).groupBy("_source_system").count().collect()}
    assert by_system == {"csv": 1, "oracle": 2}                          # lần nạp đầu của Oracle không xóa dòng CSV
    newest_oracle = spark.table(target).filter("customer_key = 9").first()["updated_at"]   # dòng 2026-02-03
    assert get_last_watermark(spark, target, "updated_at", "oracle") == newest_oracle
    assert get_last_watermark(spark, target, "_file_date", "csv") == "2026-01-01"
    assert spark.table(target).filter("customer_key = 9").first()["is_deleted"] is True   # NUMBER(1) 0/1 -> boolean

    # Nạp lại lần đầu của Oracle (vd chạy lại toàn bộ) chỉ thay dòng Oracle
    write_bronze(bronze.limit(1), target, "oracle", first_load=True)
    by_system = {r["_source_system"]: r["count"] for r in spark.table(target).groupBy("_source_system").count().collect()}
    assert by_system == {"csv": 1, "oracle": 1}


def test_oracle_select_only_mapped_columns():
    _, source = source_of("oracle")
    query = ingestor._oracle_select(source)
    assert query.startswith('SELECT "customer_key", "gender"') and query.endswith("FROM CUSTOMERS")
    assert query.count('"updated_at"') == 1                              # cột mốc / chia luồng không bị lặp


def test_mapping_errors(spark, tmp_path, fresh):
    table, source = source_of("oracle")
    target, schema = ingestor.prepare_table(spark, table, source)

    # Cột đích không có trong DDL -> báo lỗi ngay
    with pytest.raises(ValueError, match="khong_co"):
        require_columns(spark, target, [*source["columns"], "khong_co"], "bronze_tables.yaml")

    # Nguồn thiếu cột được ánh xạ -> báo lỗi
    raw = oracle_rows(spark, tmp_path, [{"customer_key": 1}]).drop("zip_code")
    with pytest.raises(ValueError, match="zip_code"):
        ingestor.map_columns(raw, source, schema)

    # Cột nguồn khác tên cột đích: chỉ cần khai báo trong columns
    renamed = {**source, "columns": {**source["columns"], "name": "full_name"}}
    raw = oracle_rows(spark, tmp_path, [{"customer_key": 1, "name": "Dung"}]).withColumnRenamed("name", "full_name")
    out = ingestor.map_columns(raw, renamed, schema)
    assert out.first()["name"] == "Dung"
    assert out.columns == list(schema)                                   # đúng thứ tự cột của DDL

    # watermark_column chưa được ánh xạ -> báo lỗi
    with pytest.raises(ValueError, match="watermark_column"):
        ingestor.watermark_columns({**source, "watermark_column": "khong_co"})

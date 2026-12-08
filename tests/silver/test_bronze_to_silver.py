"""Integration test Bronze -> Silver: chạy đúng BaseSilver.run() của 4 bảng trên Iceberg (InMemoryCatalog).

Kịch bản 3 vòng trên cùng 1 bộ namespace riêng (it_bronze / it_silver / it_quarantine):
  Vòng 1  nạp lần đầu 2 nguồn oracle + csv -> kiểm tra MERGE, quarantine, FK, audit record.
  Vòng 2  chạy lại khi Bronze không có gì mới -> SKIPPED, không ghi trùng (kể cả quarantine).
  Vòng 3  Bronze có batch mới -> customers thêm phiên bản (SCD2), sales update theo updated_at, đồng bộ soft delete.
"""

import pytest
from pyspark.sql import functions as F

from common.config_loader import load_job_class, load_table_configs
from common.ddl import ensure_table
from common.dq_audit import PASS, DqAuditLogger
from common.run_audit import RunAuditLogger, RunContext
from transform.silver_runner import CONFIG_PATH

from testkit import CATALOG, build_bronze_df

pytestmark = pytest.mark.integration

BRONZE, SILVER, QUARANTINE = "it_bronze", "it_silver", "it_quarantine"
ROUND1, ROUND3 = "2026-11-01T00:00:00", "2026-11-02T00:00:00"
OLD, NEW = "2026-10-01T00:00:00", "2026-11-01T12:00:00"


def silver(table):
    return f"{CATALOG}.{SILVER}.{table}"


def rejects(spark, table):
    return spark.table(f"{CATALOG}.{QUARANTINE}.silver_rejects").filter(F.col("table_rejects") == table)


class Pipeline:
    def __init__(self, spark, bronze_df):
        self.spark = spark
        self.bronze_df = bronze_df
        self.cfgs = [
            {**c, "catalog": CATALOG, "source_space": BRONZE, "target_space": SILVER, "quarantine_space": QUARANTINE}
            for c in load_table_configs(CONFIG_PATH)
        ]
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{BRONZE}")

    def load_bronze(self, entity, rows, source_system, ingested_at, batch):
        """Thêm dòng vào bảng Bronze chung của entity (tạo từ DDL thật nếu chưa có), giống bronze_ingestor."""
        table = ensure_table(self.spark, "bronze", entity, CATALOG, BRONZE)
        self.bronze_df(entity, rows, source_system, ingested_at, batch).writeTo(table).append()

    def run(self, batch_code):
        """Chạy 4 bảng theo thứ tự trong silver_tables.yaml (master trước, sales sau) như silver_runner."""
        ctx = RunContext(batch_id=f"uuid-{batch_code}", batch_code=batch_code, job_name="silver_test")
        run_log, self.dq = RunAuditLogger(ctx), DqAuditLogger(ctx, CATALOG)
        for cfg in self.cfgs:
            load_job_class(cfg)(self.spark, cfg).run(run_log, self.dq)
        return {r.target_table.rsplit(".", 1)[-1]: r for r in run_log.records}

    def dq_checks(self):
        """{(bảng, check_name): DqCheck} của lần run gần nhất."""
        return {(c.table_name.rsplit(".", 1)[-1], c.check_name): c for c in self.dq.records}

    def count(self, table):
        return self.spark.table(table).count()


@pytest.fixture(scope="module")
def pipeline(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("bronze")
    p = Pipeline(spark, lambda *args: build_bronze_df(spark, tmp, *args))
    product = {"subcategory_key": 1, "subcategory": "Laptops", "category_key": 1, "category": "Computers",
               "updated_at": OLD}
    sale = {"line_item": 1, "order_date": "2026-10-10", "quantity": 2, "updated_at": OLD}

    p.load_bronze("customers", [
        {"customer_key": 1, "gender": "Male", "name": "An", "city": "hanoi", "updated_at": OLD},
        {"customer_key": 1, "gender": "Male", "name": "An", "city": "old city", "updated_at": "2026-09-01T00:00:00"},  # bản cũ -> 1 phiên bản
        {"customer_key": 2, "gender": "Female", "name": "Binh", "city": "hue", "updated_at": OLD},
        {"customer_key": 3, "gender": "Male", "name": None, "updated_at": OLD},                 # DQ-01
    ], "oracle", ROUND1, "b1")
    p.load_bronze("customers", [
        {"customer_key": 1, "gender": "Female", "name": "Chi", "city": "da nang", "updated_at": OLD},  # trùng key oracle
    ], "csv", ROUND1, "b1")
    p.load_bronze("stores", [
        {"store_key": 0, "country": "Online", "state": "Online", "open_date": "2010-01-01", "updated_at": OLD},
        {"store_key": 5, "country": "Vietnam", "state": "Hanoi", "square_meters": 800, "updated_at": OLD},
    ], "oracle", ROUND1, "b1")
    p.load_bronze("stores", [
        {"store_key": 0, "country": "Online", "state": "Online", "square_meters": 0, "updated_at": OLD},
    ], "csv", ROUND1, "b1")
    p.load_bronze("products", [
        {**product, "product_key": 10, "product_name": "Laptop", "unit_cost_usd": 300, "unit_price_usd": 600},
        {**product, "product_key": 11, "product_name": "Bad", "unit_cost_usd": 700, "unit_price_usd": 600},  # DQ-03
    ], "oracle", ROUND1, "b1")
    p.load_bronze("products", [
        {**product, "product_key": 10, "product_name": "Laptop csv", "unit_cost_usd": 100, "unit_price_usd": 200},
    ], "csv", ROUND1, "b1")
    p.load_bronze("sales", [
        {**sale, "order_number": "100", "customer_key": 1, "store_key": 5, "product_key": 10},
        {**sale, "order_number": "101", "customer_key": 2, "store_key": 0, "product_key": 10,
         "delivery_date": "2026-10-14"},
        {**sale, "order_number": "102", "customer_key": 1, "store_key": 5, "product_key": 11},  # FK tới SP bị loại
        {**sale, "order_number": "103", "customer_key": 1, "store_key": 5, "product_key": 10, "quantity": 0},
    ], "oracle", ROUND1, "b1")
    p.load_bronze("sales", [
        {**sale, "order_number": "100", "customer_key": 1, "store_key": 0, "product_key": 10},  # trùng NK oracle
    ], "csv", ROUND1, "b1")

    p.round1 = p.run("round1")
    p.round1_dq = p.dq_checks()
    return p


def test_round1_initial_load(pipeline):
    p, spark = pipeline, pipeline.spark

    assert {t: r.status for t, r in p.round1.items()} == {
        "customers": "SUCCESS", "stores": "SUCCESS", "products": "SUCCESS", "sales": "SUCCESS"}
    assert (p.round1["sales"].rows_read, p.round1["sales"].rows_written) == (5, 3)
    assert all(r.snapshot_id is not None for r in p.round1.values())

    # customers: cùng customer_key 1 ở 2 nguồn -> 2 surrogate key khác nhau; dòng thiếu name vào quarantine
    # SCD2: khách 1 nguồn oracle có 2 phiên bản (old city -> Hanoi)
    assert p.count(silver("customers")) == 4
    assert spark.table(silver("customers")).filter("is_current").count() == 3
    assert spark.table(silver("customers")).select("customer_id").distinct().count() == 3
    assert [r["_error_code"] for r in rejects(spark, "customers").collect()] == ["DQ-01"]

    # stores: Online của 2 nguồn chỉ còn 1 dòng
    assert spark.table(silver("stores")).filter("store_code = 0").count() == 1
    assert p.count(silver("stores")) == 2

    # products: SP giá vốn > giá bán bị loại
    assert p.count(silver("products")) == 2 and rejects(spark, "products").count() == 1

    # sales: 3 dòng hợp lệ (2 oracle + 1 csv cùng order_number '100' nhưng khác sales_line_id)
    sales = spark.table(silver("sales"))
    assert sales.count() == 3
    assert sales.select("sales_line_id").distinct().count() == 3
    assert sales.filter("customer_id IS NULL OR store_id IS NULL OR product_id IS NULL").count() == 0
    online = sales.filter("order_number = '101'").first()
    assert (online["delivery_status"], online["delivery_days"]) == ("DELIVERED", 4)

    rej = {r["k"]: r["_error_code"] for r in rejects(spark, "sales")
           .select(F.get_json_object("_source_key", "$.order_number").alias("k"), "_error_code").collect()}
    assert rej == {"102": "DQ-05", "103": "DQ-02"}


def test_round1_dq_checks(pipeline):
    dq = pipeline.round1_dq
    assert {c.status for c in dq.values()} == {PASS}
    for t in ("customers", "stores", "products", "sales"):
        assert (t, "duplicate_pk_in_target") in dq
        assert (t, "batch_keys_in_target") in dq
    for t in ("customers", "products"):
        assert (t, "one_current_per_key") in dq                          # chỉ bảng SCD2
    assert ("sales", "one_current_per_key") not in dq
    assert dq[("sales", "batch_keys_in_target")].rows_checked == 3      # 3 dòng hợp lệ, 2 vào quarantine


def test_rerun_then_incremental_batch(pipeline):
    p, spark = pipeline, pipeline.spark
    before = {t: p.count(silver(t)) for t in ("customers", "stores", "products", "sales")}
    before_rejects = {t: rejects(spark, t).count() for t in ("customers", "products", "sales")}

    # --- Vòng 2: Bronze không có gì mới -> mọi bảng SKIPPED, không ghi thêm dòng nào (kể cả quarantine)
    round2 = p.run("round2")
    assert {r.status for r in round2.values()} == {"SKIPPED"}
    assert {t: p.count(silver(t)) for t in before} == before
    assert {t: rejects(spark, t).count() for t in before_rejects} == before_rejects

    # --- Vòng 3: batch mới
    p.load_bronze("customers", [
        {"customer_key": 1, "gender": "Male", "name": "An", "city": "saigon", "updated_at": NEW},   # mới hơn -> update
        {"customer_key": 2, "gender": "Female", "name": "Binh", "city": "stale", "updated_at": "2026-09-01T00:00:00"},
    ], "oracle", ROUND3, "b3")
    p.load_bronze("sales", [
        {"order_number": "100", "line_item": 1, "order_date": "2026-10-10", "quantity": 2, "customer_key": 1,
         "store_key": 5, "product_key": 10, "is_deleted": True, "updated_at": NEW},                  # soft delete
    ], "oracle", ROUND3, "b3")

    round3 = p.run("round3")
    assert (round3["customers"].status, round3["sales"].status) == ("SUCCESS", "SUCCESS")
    assert (round3["stores"].status, round3["products"].status) == ("SKIPPED", "SKIPPED")

    rows = spark.table(silver("customers"))
    customers = {(r["_source_system"], r["customer_code"]): r for r in rows.filter("is_current").collect()}
    assert len(customers) == 3
    assert customers[("oracle", 1)]["city"] == "Saigon"
    assert customers[("oracle", 2)]["city"] == "Hue"              # bản đến muộn (09/2026) không thành bản hiện tại
    assert customers[("csv", 1)]["city"] == "Da Nang"             # nguồn khác không bị ảnh hưởng

    def history(code):
        picked = rows.filter(f"_source_system = 'oracle' AND customer_code = {code}").orderBy("valid_from").collect()
        return [(r["city"], r["is_current"]) for r in picked]

    assert history(1) == [("Old City", False), ("Hanoi", False), ("Saigon", True)]
    assert history(2) == [("Stale", False), ("Hue", True)]
    assert {c.status for c in p.dq.records} == {PASS}

    sales = spark.table(silver("sales"))
    assert sales.count() == 3
    deleted = sales.filter("order_number = '100' AND _source_system = 'oracle'").first()
    assert deleted["is_deleted"] is True and deleted["_batch_code"] == "test_b3"
    assert sales.filter("is_deleted = false").count() == 2

"""Integration test Silver -> Gold (4 dim + fact_sales) trên Iceberg InMemoryCatalog.

Dựng bảng Silver bằng DDL thật (src/sql/ddl/silver), nạp vài dòng, rồi chạy đúng các job_class trong gold_tables.yaml
theo thứ tự gold_tables.yaml. Các test đầu đọc trạng thái sau vòng nạp đầu; từ test BR-05 trở đi có thay đổi dữ liệu
nên giữ đúng thứ tự trong file (pytest chạy theo thứ tự khai báo).
"""

from datetime import date, datetime, timezone
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from common.config_loader import load_job_class, load_table_configs
from common.ddl import ensure_table
from common.dq_audit import BLOCKER, FAIL, PASS, DataQualityError, DqAuditLogger
from common.run_audit import RunAuditLogger, RunContext
from common.iceberg_writer import latest_snapshot_id
from serving.gold_runner import CONFIG_PATH, BaseGold

from testkit import CATALOG, append_rows

pytestmark = pytest.mark.integration

T1, T2, T3 = "2026-11-01T00:00:00", "2026-11-02T00:00:00", "2026-11-03T00:00:00"
META = {"is_deleted": False, "_ingested_at": T1, "_batch_code": "b1", "_batch_id": "u1",
        "_source_system": "oracle", "_silver_updated_at": T1}
CURRENT = {"valid_from": T1, "is_current": True}                                  # bảng Silver SCD2
OLD_VERSION = {"valid_from": "2026-10-01T00:00:00", "valid_to": T1, "is_current": False}


def silver(t):
    return f"{CATALOG}.silver.{t}"


def gold(t):
    return f"{CATALOG}.gold.{t}"


class Gold:
    def __init__(self, spark):
        self.spark = spark
        self.cfgs = {c["name"]: {**c, "catalog": CATALOG} for c in load_table_configs(CONFIG_PATH)}

    def run(self, *names, batch="run1"):
        ctx = RunContext(batch_id=f"uuid-{batch}", batch_code=batch, job_name="gold_test")
        self.run_log, self.dq = RunAuditLogger(ctx), DqAuditLogger(ctx, CATALOG)
        for name in names or self.cfgs:
            load_job_class(self.cfgs[name])(self.spark, self.cfgs[name]).run(self.run_log, self.dq)
        return {r.target_table.rsplit(".", 1)[-1]: r for r in self.run_log.records}

    def dq_checks(self):
        return {(c.table_name.rsplit(".", 1)[-1], c.check_name): c for c in self.dq.records}

    def rows(self, table, key):
        return {r[key]: r for r in self.spark.table(gold(table)).collect()}


def _sale(line_id, order, customer, store, product, qty, order_date, **kw):
    online = store == "s_online"
    return {
        "sales_line_id": line_id, "order_id": order, "order_number": order, "line_item": int(line_id[-1]),
        "order_date": order_date, "effective_delivery_date": kw.pop("delivery_date", None) if online else order_date,
        "delivery_days": kw.pop("delivery_days", None) if online else 0,
        "delivery_status": "DELIVERED" if online else "IN_STORE_PICKUP",
        "customer_id": customer, "customer_code": 1, "store_id": store, "store_code": 0 if online else 5,
        "product_id": product, "product_code": 1, "sales_channel": "ONLINE" if online else "IN_STORE",
        "quantity": qty, **kw,
    }


@pytest.fixture(scope="module")
def core(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("silver")
    for t in ("customers", "stores", "products", "sales"):
        ensure_table(spark, "silver", t, CATALOG, "silver")

    append_rows(spark, tmp, silver("customers"), [
        {"customer_id": "c1", "customer_code": 1, "name": "An", "birthday": "1990-06-15"},
        {"customer_id": "c1", "customer_code": 1, "name": "An cu", **OLD_VERSION},     # phiên bản cũ, Gold phải bỏ qua
        {"customer_id": "c2", "customer_code": 2, "name": "Binh"},                    # không có ngày sinh
        {"customer_id": "c3", "customer_code": 3, "name": "Chi"},                     # chưa mua
        {"customer_id": "c4", "customer_code": 4, "name": "Dung"},                    # chỉ có đơn đã xóa mềm
        {"customer_id": "c5", "customer_code": 5, "name": "Em"},
        {"customer_id": "x1", "customer_code": 1, "name": "Csv", "_source_system": "csv"},
    ], {**META, **CURRENT, "gender": "Unknown"})
    append_rows(spark, tmp, silver("stores"), [
        {"store_id": "s_online", "store_code": 0, "store_name": "Online Store", "store_type": "ONLINE",
         "country": "Online", "state": "Online", "square_meters": 0, "store_size_tier": "ONLINE",
         "open_date": "2010-01-01", "_source_system": "csv"},
        {"store_id": "s5", "store_code": 5, "store_name": "Hanoi - Vietnam", "store_type": "IN_STORE",
         "country": "Vietnam", "state": "Hanoi", "square_meters": 800, "store_size_tier": "MEDIUM",
         "open_date": "2015-03-01"},
    ], {**META, **CURRENT})
    product = {"unit_margin_usd": 0, "margin_pct": 0, "price_tier": "MID_RANGE", "subcategory_key": 1,
               "subcategory": "S", "category_key": 1, "category": "C"}
    # p1: giá 80 tới 01/01/2021 rồi lên 100 (fact lấy giá theo ngày đặt); p2, q1: chỉ có 1 phiên bản từ T1
    append_rows(spark, tmp, silver("products"), [
        {**product, "product_id": "p1", "product_code": 1, "product_name": "P1", "unit_price_usd": 100, "unit_cost_usd": 40,
         "valid_from": "2021-01-01T00:00:00"},
        {**product, "product_id": "p1", "product_code": 1, "product_name": "P1 cu", "unit_price_usd": 80, "unit_cost_usd": 30,
         "valid_from": "2019-01-01T00:00:00", "valid_to": "2021-01-01T00:00:00", "is_current": False},
        {**product, "product_id": "p2", "product_code": 2, "product_name": "P2", "unit_price_usd": 10, "unit_cost_usd": 5},
        {**product, "product_id": "q1", "product_code": 1, "product_name": "Q1", "unit_price_usd": 50, "unit_cost_usd": 20,
         "_source_system": "csv"},
    ], {**META, **CURRENT})
    append_rows(spark, tmp, silver("sales"), [
        _sale("L1", "O1", "c1", "s5", "p1", 2, "2020-01-15"),
        _sale("L2", "O1", "c1", "s5", "p2", 3, "2020-01-15"),
        _sale("L3", "O2", "c1", "s_online", "p1", 1, "2021-02-01", delivery_date="2021-02-05", delivery_days=4),
        _sale("L4", "O3", "c2", "s5", "p2", 1, "2021-03-01"),
        _sale("L5", "O4", "c4", "s5", "p2", 5, "2021-03-02", is_deleted=True),
        _sale("L6", "O6", "c5", "s5", "p2", 1, "2021-04-01"),
        _sale("L7", "O7", "c5", "s5", "p2", 1, "2021-05-01"),
        _sale("L8", "O1", "x1", "s_online", "q1", 4, "2026-11-05", delivery_date="2026-11-08", delivery_days=3,
              _source_system="csv"),
    ], META)

    g = Gold(spark)
    g.round1 = g.run()
    g.round1_dq = g.dq_checks()
    return g


def test_round1_statuses_and_order(core):
    assert list(core.round1) == ["dim_date", "dim_products", "dim_stores", "fact_sales", "dim_customers"]
    assert {r.status for r in core.round1.values()} == {"SUCCESS"}
    assert core.round1["fact_sales"].rows_read == 8
    assert core.round1["fact_sales"].watermark_from is None
    assert all(r.snapshot_id is not None for r in core.round1.values())


def test_round1_dq_checks(core):
    dq = core.round1_dq
    assert {c.status for c in dq.values()} == {PASS}
    for t in ("dim_date", "dim_products", "dim_stores", "fact_sales", "dim_customers"):
        assert (t, "duplicate_pk_in_target") in dq
    for t in ("dim_products", "dim_stores", "dim_customers"):
        assert dq[(t, "reconcile_rows")].rows_checked == 2               # đối soát theo 2 nguồn oracle / csv
    rows, qty = dq[("fact_sales", "reconcile_rows")], dq[("fact_sales", "reconcile_sum_quantity")]
    assert (rows.actual_value, rows.expected_value, rows.severity) == ("8", "8", BLOCKER)
    assert qty.actual_value == qty.expected_value == "18"


def test_dim_date_covers_full_years(core):
    rows = core.rows("dim_date", "date_key")
    # MIN(open_date) 2010-01-01 .. MAX(order_date) 2026 + 2 năm -> trọn năm 2010..2028
    assert min(rows) == 20100101 and max(rows) == 20281231
    assert len(rows) == (date(2028, 12, 31) - date(2010, 1, 1)).days + 1
    d = rows[20200115]
    assert (d["year_quarter"], d["year_month"], d["month_name"], d["day_name"]) == ("2020-Q1", "2020-01", "January", "Wednesday")
    assert rows[20261129]["is_weekend"] is True and rows[20261127]["is_weekend"] is False   # Chủ nhật / Thứ sáu
    assert rows[20240229]["is_month_end"] is True and rows[20240201]["is_month_start"] is True


def test_dim_stores_and_products(core):
    stores = core.rows("dim_stores", "store_id")
    online, s5 = stores["s_online"], stores["s5"]
    assert (online["is_online"], online["store_age_years"], online["is_default_open_date"]) == (True, None, True)
    assert (s5["is_online"], s5["is_default_open_date"]) == (False, False)
    assert s5["store_age_years"] > Decimal("11")
    assert set(core.rows("dim_products", "product_id")) == {"p1", "p2", "q1"}


def test_fact_initial_load(core, spark):
    fact = core.rows("fact_sales", "sales_line_id")
    assert len(fact) == 8
    l1 = fact["L1"]
    assert (l1["unit_price_usd"], l1["gross_revenue_usd"], l1["total_cost_usd"], l1["gross_profit_usd"]) == (
        Decimal("80.00"), Decimal("160.00"), Decimal("60.00"), Decimal("100.00"))
    assert (l1["order_date_key"], l1["delivery_date_key"]) == (20200115, 20200115)       # IN_STORE: giao = ngày đặt
    assert (fact["L3"]["delivery_date_key"], fact["L3"]["delivery_days"]) == (20210205, 4)
    assert fact["L8"]["_source_system"] == "csv" and fact["L8"]["gross_revenue_usd"] == Decimal("200.00")

    # Mọi khóa ngoại của fact đều có trong dim
    f = spark.table(gold("fact_sales"))
    for col, dim, key in [("order_date_key", "dim_date", "date_key"), ("delivery_date_key", "dim_date", "date_key"),
                          ("customer_id", "dim_customers", "customer_id"), ("store_id", "dim_stores", "store_id"),
                          ("product_id", "dim_products", "product_id")]:
        keys = spark.table(gold(dim)).select(F.col(key).alias("_dim_key"))
        orphans = f.filter(F.col(col).isNotNull()).join(keys, F.col(col) == F.col("_dim_key"), "left_anti")
        assert orphans.count() == 0, f"{col} mồ côi so với {dim}"


def test_fact_price_at_order_date(core):
    """Giá lấy theo phiên bản sản phẩm đang dùng vào ngày đặt, không phải giá hiện tại."""
    fact = core.rows("fact_sales", "sales_line_id")
    assert fact["L1"]["unit_price_usd"] == Decimal("80.00")     # 15/01/2020: phiên bản cũ (tới 01/01/2021)
    assert fact["L3"]["unit_price_usd"] == Decimal("100.00")    # 01/02/2021: phiên bản hiện tại
    assert fact["L2"]["unit_price_usd"] == Decimal("10.00")     # đặt trước phiên bản đầu tiên của p2 -> lấy bản đầu
    assert {r["sales_line_id"] for r in fact.values() if r["unit_price_usd"] is None} == set()


def test_write_mode_must_be_upsert_or_merge(core, spark):
    cfg = {**core.cfgs["dim_stores"], "write_mode": "overwrite"}
    with pytest.raises(ValueError, match="write_mode"):
        load_job_class(cfg)(spark, cfg)


def test_dim_customers_segment_and_age(core):
    c = core.rows("dim_customers", "customer_id")
    assert core.spark.table(gold("dim_customers")).count() == 6 and c["c1"]["name"] == "An"
    assert {k: r["customer_segment"] for k, r in c.items()} == {
        "c1": "VIP",              # LTV cao nhất trong nguồn oracle (290)
        "c5": "REPEAT",           # 2 đơn
        "c2": "ONE_TIME",         # 1 đơn
        "c3": "REGISTERED_ONLY",  # chưa mua
        "c4": "REGISTERED_ONLY",  # chỉ có đơn đã xóa mềm -> không tính
        "x1": "VIP",              # nguồn csv xếp hạng riêng
    }
    today = datetime.now(timezone.utc).date()
    expected_age = today.year - 1990 - ((today.month, today.day) < (6, 15))
    assert (c["c1"]["age"], c["c1"]["age_group"]) == (expected_age, "35-44")
    assert (c["c2"]["age"], c["c2"]["age_group"]) == (None, "Unknown")


def test_fact_incremental_keeps_snapshot_price(core, spark, tmp_path):
    """BR-05: giá đổi ở Silver không ảnh hưởng dòng đã nạp; dòng đổi quantity tính lại theo giá đã chụp.
    Dòng mới L9 (01/06/2021) lấy giá của phiên bản hiện tại, vừa bị sửa thành 999."""
    before = core.rows("fact_sales", "sales_line_id")

    spark.sql(f"UPDATE {silver('products')} SET unit_price_usd = 999 WHERE product_id = 'p1' AND is_current")
    spark.sql(f"UPDATE {silver('sales')} SET quantity = 5, _silver_updated_at = TIMESTAMP '2026-11-02 00:00:00' "
              f"WHERE sales_line_id = 'L1'")
    append_rows(spark, tmp_path, silver("sales"), [_sale("L9", "O9", "c2", "s5", "p1", 1, "2021-06-01")],
                {**META, "_silver_updated_at": T2})

    r = core.run("fact_sales", batch="run2")["fact_sales"]
    assert (r.status, r.rows_read) == ("SUCCESS", 2)

    after = core.rows("fact_sales", "sales_line_id")
    assert len(after) == 9
    l1 = after["L1"]
    assert (l1["quantity"], l1["unit_price_usd"], l1["gross_revenue_usd"], l1["gross_profit_usd"]) == (
        5, Decimal("80.00"), Decimal("400.00"), Decimal("250.00"))
    assert l1["price_snapshot_at"] == before["L1"]["price_snapshot_at"]
    assert after["L9"]["unit_price_usd"] == Decimal("999.00")                     # dòng mới chụp giá của ngày đặt
    assert after["L2"]["_gold_loaded_at"] == before["L2"]["_gold_loaded_at"]       # dòng không đổi không bị ghi lại

    # Chạy lại khi Silver không có gì mới -> SKIPPED
    assert core.run("fact_sales", batch="run3")["fact_sales"].status == "SKIPPED"


def test_dims_upsert_write_only_changes(core, spark):
    """write_mode upsert: dim chỉ MERGE dòng mới / thay đổi; không đổi -> SKIPPED, không sinh snapshot.
    Sau test BR-05: giá p1 đổi (dim_products 1 dòng); c2 thêm đơn L9 thành VIP, c1 tụt xuống REPEAT (2 dòng)."""
    dims = ("dim_date", "dim_products", "dim_stores", "dim_customers")
    snapshots = {t: spark.sql(f"SELECT count(*) FROM {gold(t)}.snapshots").first()[0] for t in dims}
    before = core.rows("dim_customers", "customer_id")

    runs = core.run(*dims, batch="run_dims")
    assert {t: (r.status, r.rows_written) for t, r in runs.items()} == {
        "dim_date": ("SKIPPED", 0), "dim_stores": ("SKIPPED", 0),
        "dim_products": ("SUCCESS", 1), "dim_customers": ("SUCCESS", 2),
    }
    assert runs["dim_customers"].rows_read == 6                         # vẫn tính đủ 6 khách, chỉ ghi 2
    after_snapshots = {t: spark.sql(f"SELECT count(*) FROM {gold(t)}.snapshots").first()[0] for t in dims}
    assert after_snapshots["dim_date"] == snapshots["dim_date"]          # SKIPPED -> không có snapshot mới
    assert after_snapshots["dim_stores"] == snapshots["dim_stores"]

    after = core.rows("dim_customers", "customer_id")
    assert (after["c2"]["customer_segment"], after["c1"]["customer_segment"]) == ("VIP", "REPEAT")
    assert after["c3"]["_gold_loaded_at"] == before["c3"]["_gold_loaded_at"]   # dòng không đổi không bị ghi lại
    assert after["c2"]["_gold_loaded_at"] > before["c2"]["_gold_loaded_at"]
    assert core.rows("dim_products", "product_id")["p1"]["unit_price_usd"] == Decimal("999.00")
    assert {c.status for c in core.dq.records} == {PASS}                 # đối soát vẫn khớp Silver


def test_rollback_when_check_fails(core, spark, tmp_path, monkeypatch):
    """Bước 5 lỗi sau khi đã MERGE -> Gold trả về snapshot trước khi chạy; chạy lại thì nạp đủ."""
    snapshot_before = latest_snapshot_id(spark, gold("fact_sales"))
    append_rows(spark, tmp_path, silver("sales"), [_sale("L10", "O10", "c5", "s5", "p2", 2, "2021-07-01")],
                {**META, "_silver_updated_at": T3})

    snapshot_at_check = []

    def broken_check(self, written, dq):
        snapshot_at_check.append(latest_snapshot_id(spark, self.target))
        raise RuntimeError("check lỗi")

    monkeypatch.setattr(BaseGold, "check_gold", broken_check)
    with pytest.raises(RuntimeError):
        core.run("fact_sales", batch="run_rollback")

    record = core.run_log.records[-1]
    assert (record.status, record.rows_read, record.rows_written) == ("FAILED", 1, 0)
    assert snapshot_at_check[0] != snapshot_before                       # đã MERGE xong trước khi kiểm tra
    assert latest_snapshot_id(spark, gold("fact_sales")) == snapshot_before
    assert "L10" not in core.rows("fact_sales", "sales_line_id")

    # Mốc nạp không tăng -> lần chạy sau đọc lại L10
    monkeypatch.undo()
    r = core.run("fact_sales", batch="run_rollback_retry")["fact_sales"]
    assert (r.status, r.rows_read, r.rows_written) == ("SUCCESS", 1, 1)
    assert core.rows("fact_sales", "sales_line_id")["L10"]["gross_revenue_usd"] == Decimal("20.00")


def test_fact_reconcile_blocker_when_gold_drifts(core, spark):
    """DQ-08: fact lệch Silver (mất 1 dòng) -> check chạy cả khi SKIPPED, FAIL mức BLOCKER, task FAILED."""
    spark.sql(f"DELETE FROM {gold('fact_sales')} WHERE sales_line_id = 'L2'")

    with pytest.raises(DataQualityError):
        core.run("fact_sales", batch="run4")

    record = core.run_log.records[-1]
    assert (record.status, record.rows_read) == ("FAILED", 0)          # không có dữ liệu mới nhưng vẫn FAILED
    rows, qty = core.dq_checks()[("fact_sales", "reconcile_rows")], core.dq_checks()[("fact_sales", "reconcile_sum_quantity")]
    assert (rows.status, rows.severity, rows.variance_value) == (FAIL, BLOCKER, -1.0)
    assert rows.sample_failed_keys == '["oracle"]'
    assert (qty.status, qty.variance_value) == (FAIL, -3.0)            # L2 có quantity 3

"""SCD Type 2 ở Silver: merge_scd2 trên DDL thật của customers."""

import pytest
from pyspark.sql import functions as F

from common.config_loader import load_table_configs
from common.ddl import ensure_table
from common.iceberg_writer import merge_scd2
from transform.silver_runner import CONFIG_PATH

from testkit import CATALOG, df_from_rows

pytestmark = pytest.mark.integration

NS = "scd2_silver"
T = f"{CATALOG}.{NS}.customers"
CFG = next(c for c in load_table_configs(CONFIG_PATH) if c["name"] == "customers")
BASE = {"customer_id": "C1", "customer_code": 1, "gender": "Male", "name": "An", "is_deleted": False,
        "_batch_code": "b", "_batch_id": "u", "_source_system": "csv"}


@pytest.fixture
def table(spark, tmp_path):
    ensure_table(spark, "silver", "customers", CATALOG, NS)
    spark.sql(f"DELETE FROM {T}")

    def merge(ingested, *rows):
        """rows: (ngày thay đổi ở nguồn, city, các cột khác...)"""
        data = [{**BASE, "updated_at": f"2026-{d}T00:00:00", "city": city, "_ingested_at": f"2026-{ingested}T00:00:00", **kw}
                for d, city, kw in [(r[0], r[1], r[2] if len(r) > 2 else {}) for r in rows]]
        df = df_from_rows(spark, tmp_path, data, spark.table(T).schema).withColumn("valid_from", F.col("updated_at"))
        return merge_scd2(spark, df, T, "customer_id", CFG["tracked_columns"])

    return merge


def history(spark, key="C1"):
    rows = spark.table(T).filter(F.col("customer_id") == key).orderBy("valid_from").collect()
    day = lambda v: v and v.strftime("%m-%d")  # noqa: E731
    return [(r["city"], day(r["valid_from"]), day(r["valid_to"]), r["is_current"]) for r in rows]


def test_change_closes_old_version(spark, table):
    table("01-02", ("01-01", "Hanoi"))
    table("03-11", ("03-10", "Da Nang"))
    assert history(spark) == [("Hanoi", "01-01", "03-10", False), ("Da Nang", "03-10", None, True)]


def test_late_data_is_inserted_in_the_middle(spark, table):
    table("01-02", ("01-01", "Hanoi"))
    table("03-11", ("03-10", "Da Nang"))
    assert table("03-15", ("02-20", "Hai Phong")) == 2          # sửa Hà Nội + thêm Hải Phòng, Đà Nẵng không ghi lại
    assert history(spark) == [("Hanoi", "01-01", "02-20", False), ("Hai Phong", "02-20", "03-10", False),
                              ("Da Nang", "03-10", None, True)]


def test_late_data_before_first_version(spark, table):
    table("03-11", ("03-10", "Da Nang"))
    table("03-15", ("01-01", "Hanoi"))
    assert history(spark) == [("Hanoi", "01-01", "03-10", False), ("Da Nang", "03-10", None, True)]


def test_late_data_same_as_next_version(spark, table):
    """Bản đến muộn trùng nội dung bản đứng sau: bản đứng sau vẫn phải là dòng hiện tại duy nhất."""
    table("01-02", ("01-01", "Hanoi"))
    table("03-11", ("03-10", "Da Nang"))
    table("03-15", ("02-20", "Da Nang"))
    assert history(spark) == [("Hanoi", "01-01", "02-20", False), ("Da Nang", "02-20", "03-10", False),
                              ("Da Nang", "03-10", None, True)]


def test_soft_delete_and_restore(spark, table):
    table("01-02", ("01-01", "Hanoi"))
    table("06-06", ("06-05", "Hanoi", {"is_deleted": True}))
    assert [r["is_deleted"] for r in spark.table(T).orderBy("valid_from").collect()] == [False, True]
    assert history(spark) == [("Hanoi", "01-01", "06-05", False), ("Hanoi", "06-05", None, True)]
    table("07-02", ("07-01", "Hanoi"))
    assert [r["is_deleted"] for r in spark.table(T).orderBy("valid_from").collect()] == [False, True, False]


def test_same_content_does_not_add_version(spark, table):
    table("01-02", ("01-01", "Hanoi"))
    assert table("02-06", ("02-05", "Hanoi")) == 1
    assert history(spark) == [("Hanoi", "01-01", None, True)]
    row = spark.table(T).first()
    # updated_at / _ingested_at tiến lên để lần sau không đọc lại từ Bronze
    assert (row["updated_at"].strftime("%m-%d"), row["_ingested_at"].strftime("%m-%d")) == ("02-05", "02-06")


def test_null_to_value_is_a_change(spark, table):
    table("01-02", ("01-01", None))
    table("02-06", ("02-05", "Hanoi"))
    table("03-06", ("03-05", None))
    assert [h[0] for h in history(spark)] == [None, "Hanoi", None]


def test_many_versions_in_one_batch(spark, table):
    table("04-01", ("03-01", "Hue"), ("01-01", "Hanoi"), ("02-01", "Hanoi"), ("03-15", "Hanoi"))
    assert history(spark) == [("Hanoi", "01-01", "03-01", False), ("Hue", "03-01", "03-15", False),
                              ("Hanoi", "03-15", None, True)]


def test_rerun_writes_nothing(spark, table):
    batch = ("04-01", ("01-01", "Hanoi"), ("03-01", "Hue"))
    assert table(*batch) == 2
    assert table(*batch) == 0
    assert len(history(spark)) == 2


def test_other_keys_untouched(spark, table):
    table("01-02", ("01-01", "Hanoi"), ("01-01", "Hue", {"customer_id": "C2", "customer_code": 2}))
    table("03-11", ("03-10", "Da Nang"))
    assert history(spark, "C2") == [("Hue", "01-01", None, True)]

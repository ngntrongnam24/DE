from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# Thông tin lần nạp: được cập nhật khi SCD2 nhận lại dòng có nội dung không đổi
INGEST_COLUMNS = ["_ingested_at", "_batch_code", "_batch_id", "_source_file"]


# ---------- Dùng chung ----------

def _merge(spark: SparkSession, source: DataFrame, target_table: str, on: str,
           update_set: str = "*", update_when: str = "true") -> None:
    """Dòng đã có (khớp điều kiện `on`) thì cập nhật nếu thỏa `update_when`, chưa có thì thêm mới."""
    view = f"_merge_src_{uuid4().hex[:8]}"
    source.createOrReplaceTempView(view)
    try:
        spark.sql(
            f"""
            MERGE INTO {target_table} AS target
            USING {view} AS source
            ON {on}
            WHEN MATCHED AND {update_when} THEN UPDATE SET {update_set}
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    finally:
        spark.catalog.dropTempView(view)


def latest_snapshot_id(spark: SparkSession, full_table: str) -> int | None:
    """Lấy snapshot (phiên bản) đang dùng của bảng Iceberg. None = bảng chưa được ghi lần nào."""
    row = spark.sql(f"SELECT snapshot_id FROM {full_table}.refs WHERE name = 'main'").first()
    return row["snapshot_id"] if row else None


def rollback_table(spark: SparkSession, full_table: str, snapshot_id: int | None) -> None:
    """Trả bảng về một snapshot trước đó. None = lúc đó bảng còn rỗng. Bảng chưa đổi thì không làm gì."""
    if latest_snapshot_id(spark, full_table) == snapshot_id:
        return
    if snapshot_id is None:
        spark.sql(f"DELETE FROM {full_table}")
    else:
        catalog, table = full_table.split(".", 1)
        spark.sql(f"CALL {catalog}.system.rollback_to_snapshot('{table}', {snapshot_id})")


# ---------- Bronze ----------

def write_bronze(df: DataFrame, target_table: str, source_system: str, first_load: bool) -> None:
    """Ghi vào bảng Bronze đã tạo sẵn từ DDL. Bảng dùng chung cho mọi nguồn (phân biệt bằng _source_system).
    first_load: lần nạp đầu của nguồn này -> chỉ thay dữ liệu cũ của chính nguồn đó; còn lại thêm vào cuối."""
    if first_load:
        df.writeTo(target_table).overwrite(F.col("_source_system") == source_system)
    else:
        df.writeTo(target_table).append()


# ---------- Silver ----------

def merge_silver(spark: SparkSession, df: DataFrame, target_table: str, key: str) -> None:
    """Ghi bảng không giữ lịch sử (SCD1): mỗi mã 1 dòng. Bản cũ hơn bản đang có thì không ghi đè."""
    df = df.withColumn("_silver_updated_at", F.current_timestamp())
    _merge(
        spark,
        df.select(*spark.table(target_table).columns),
        target_table,
        on=f"target.{key} = source.{key}",
        update_when="(source.updated_at >= target.updated_at OR target.updated_at IS NULL)",
    )


def merge_scd2(spark: SparkSession, new: DataFrame, target_table: str, key: str, tracked: list[str]) -> int:
    """Ghi bảng có giữ lịch sử (SCD2): mỗi mã có nhiều phiên bản, phân biệt bằng valid_from.
    `new` phải có sẵn cột valid_from. Trả về số dòng đã ghi.

    Ví dụ ngày 15/03 mới nhận tin khách đã chuyển sang Hải Phòng từ 20/02:

        city        valid_from  valid_to  is_current
        Hà Nội      01/01       20/02     false        <- sửa valid_to
        Hải Phòng   20/02       10/03     false        <- thêm mới
        Đà Nẵng     10/03       NULL      true         <- không đổi

    key: cột mã, vd customer_id. tracked: các cột thay đổi thì sinh phiên bản mới.
    """
    target = spark.table(target_table)
    old = target.join(new.select(key).distinct(), key, "left_semi")

    versions = _combine_versions(new, old, key)
    versions = _drop_unchanged(versions, key, tracked)
    versions = _set_validity(versions, key)

    # Chỉ ghi dòng mới hoặc khác với bảng đích
    cols = [c for c in target.columns if c != "_silver_updated_at"]
    changed = versions.select(*cols).subtract(old.select(*cols)).persist()
    try:
        count = changed.count()
        if count:
            _merge(
                spark,
                changed.withColumn("_silver_updated_at", F.current_timestamp()),
                target_table,
                on=f"target.{key} = source.{key} AND target.valid_from = source.valid_from",
            )
        return count
    finally:
        changed.unpersist()


def _combine_versions(new: DataFrame, old: DataFrame, key: str) -> DataFrame:
    """Gộp phiên bản mới với phiên bản đang có. Trùng (key, valid_from) thì lấy bản mới nhận.
    Cột _in_table = TRUE: phiên bản này đã nằm trong bảng đích."""
    cols = [c for c in old.columns if c not in ("_silver_updated_at", "valid_to", "is_current")]
    rows = new.select(*cols, F.lit(False).alias("_is_old")).unionByName(old.select(*cols, F.lit(True).alias("_is_old")))

    same_version = Window.partitionBy(key, "valid_from")
    newest_first = same_version.orderBy("_is_old", F.col("_ingested_at").desc())
    return (
        rows.withColumn("_in_table", F.max("_is_old").over(same_version))
        .withColumn("_rn", F.row_number().over(newest_first))
        .filter("_rn = 1")
        .drop("_rn", "_is_old")
    )


def _drop_unchanged(versions: DataFrame, key: str, tracked: list[str]) -> DataFrame:
    """Bỏ phiên bản mới có nội dung giống bản liền trước (dòng đã nằm trong bảng thì luôn giữ).
    Bản liền trước nhận updated_at và thông tin nạp của dòng bị bỏ, để lần sau không đọc lại dòng đó từ Bronze."""
    timeline = Window.partitionBy(key).orderBy("valid_from")
    content = F.struct(*tracked)
    previous = F.lag(content).over(timeline)  # NULL nếu là phiên bản đầu tiên

    versions = versions.withColumn("_keep", F.col("_in_table") | ~content.eqNullSafe(previous))

    # Mỗi nhóm = 1 dòng được giữ + các dòng giống hệt đứng ngay sau nó
    versions = versions.withColumn("_group", F.sum(F.col("_keep").cast("int")).over(timeline))
    group = Window.partitionBy(key, "_group")
    versions = (
        versions.withColumn("updated_at", F.max("updated_at").over(group))
        .withColumn("_last_ingest", F.max(F.struct(*INGEST_COLUMNS)).over(group))
        .filter("_keep")
    )
    return versions.withColumns({c: F.col(f"_last_ingest.{c}") for c in INGEST_COLUMNS})


def _set_validity(versions: DataFrame, key: str) -> DataFrame:
    """valid_to = valid_from của phiên bản kế tiếp; phiên bản cuối cùng là bản hiện tại."""
    timeline = Window.partitionBy(key).orderBy("valid_from")
    return (
        versions.withColumn("valid_to", F.lead("valid_from").over(timeline))
        .withColumn("is_current", F.col("valid_to").isNull())
    )


def write_quarantine(spark: SparkSession, rejects: DataFrame, quarantine_table: str, table_rejects: str) -> None:
    """Thêm các dòng lỗi vào bảng Quarantine. table_rejects: tên bảng Silver của các dòng này, vd sales."""
    rejects.withColumns({
        "table_rejects": F.lit(table_rejects),
        "_quarantined_at": F.current_timestamp(),
    }).writeTo(quarantine_table).append()


# ---------- Gold ----------

def merge_gold(spark: SparkSession, df: DataFrame, target_table: str, key: str, update_ts_col: str | None,
               preserve_cols: tuple[str, ...], update_exprs: dict[str, str]) -> None:
    """Ghi phần dữ liệu mới vào bảng Gold.

    - update_ts_col: chỉ cập nhật khi cột này mới hơn bản đang có (None = luôn cập nhật).
    - preserve_cols: cột giữ nguyên giá trị cũ khi cập nhật (vd giá chụp BR-05).
    - update_exprs: {cột: biểu thức SQL} dùng thay cho giá trị mới khi cập nhật.
    """
    target_cols = spark.table(target_table).columns
    df = df.select(*target_cols)

    # Lần nạp đầu bảng còn rỗng: thêm thẳng, không cần MERGE
    if spark.table(target_table).isEmpty():
        df.writeTo(target_table).append()
        return

    update_cols = [c for c in target_cols if c != key and c not in preserve_cols]
    _merge(
        spark,
        df,
        target_table,
        on=f"target.{key} = source.{key}",
        update_set=", ".join(f"target.{c} = {update_exprs.get(c, f'source.{c}')}" for c in update_cols),
        update_when=f"source.{update_ts_col} > target.{update_ts_col}" if update_ts_col else "true",
    )

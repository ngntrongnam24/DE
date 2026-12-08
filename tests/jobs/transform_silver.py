"""Clean and validate Oracle Bronze snapshots before writing Silver tables."""

import logging
import time
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType

from pipeline_common import (
    SOURCE_TABLES,
    build_spark,
    configure_logging,
    ensure_namespace,
    parse_pipeline_args,
    require,
    save_ops_metrics,
    target_table,
)


PRIMARY_KEYS = {
    "sales": ("order_number", "line_item"),
    "customers": ("customer_key",),
    "stores": ("store_key",),
    "products": ("product_key",),
}


def normalize_table(df: DataFrame, table: str) -> DataFrame:
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            df = df.withColumn(field.name, F.trim(F.col(field.name)))

    casts = {
        "sales": {
            "line_item": "long",
            "customer_key": "long",
            "store_key": "long",
            "product_key": "long",
            "quantity": "decimal(18,0)",
        },
        "customers": {"customer_key": "long"},
        "stores": {"store_key": "long"},
        "products": {
            "product_key": "long",
            "subcategory_key": "long",
            "category_key": "long",
            "unit_cost_usd": "decimal(18,2)",
            "unit_price_usd": "decimal(18,2)",
        },
    }
    for column, data_type in casts[table].items():
        if column in df.columns:
            df = df.withColumn(column, F.col(column).cast(data_type))
    return df.withColumn("_silver_processed_at", F.current_timestamp())


def assert_primary_key(df: DataFrame, table: str) -> None:
    keys = PRIMARY_KEYS[table]
    null_key = None
    for key in keys:
        predicate = F.col(key).isNull()
        null_key = predicate if null_key is None else null_key | predicate
    null_count = df.filter(null_key).count()
    duplicate_count = (
        df.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count()
    )
    require(null_count == 0, f"Silver {table}: {null_count} null primary-key rows")
    require(duplicate_count == 0, f"Silver {table}: duplicate primary keys detected")


def assert_referential_integrity(spark: SparkSession, target_suffix: str) -> None:
    sales = spark.table(target_table("silver", "sales", target_suffix))
    checks = (
        ("customer_key", "customers"),
        ("store_key", "stores"),
        ("product_key", "products"),
    )
    for key, dimension in checks:
        missing = (
            sales.select(key)
            .distinct()
            .join(
                spark.table(target_table("silver", dimension, target_suffix))
                .select(key)
                .distinct(),
                on=key,
                how="left_anti",
            )
            .count()
        )
        require(missing == 0, f"Silver sales has {missing} orphan {key} values")


def run(spark: SparkSession, batch_id: str, target_suffix: str) -> dict[str, Any]:
    logger = logging.getLogger("retail_pipeline.silver")
    started_at = datetime.now(timezone.utc)
    timer = time.perf_counter()
    input_counts: dict[str, int] = {}
    output_counts: dict[str, int] = {}
    iceberg_write_seconds = 0.0

    ensure_namespace(spark, "silver", target_suffix)
    for table in SOURCE_TABLES:
        bronze = spark.table(target_table("bronze", table, target_suffix))
        batch_rows = bronze.filter(F.col("_batch_id") == batch_id)
        input_count = batch_rows.count()
        require(input_count > 0, f"Bronze {table} has no rows for batch {batch_id}")

        silver = normalize_table(batch_rows, table)
        assert_primary_key(silver, table)
        write_started = time.perf_counter()
        silver.writeTo(target_table("silver", table, target_suffix)).createOrReplace()
        iceberg_write_seconds += time.perf_counter() - write_started

        output_count = spark.table(target_table("silver", table, target_suffix)).count()
        require(
            output_count == input_count,
            f"{table}: Bronze rows {input_count} != Silver rows {output_count}",
        )
        input_counts[table] = input_count
        output_counts[table] = output_count
        logger.info(
            "SILVER_TABLE_PASS table=%s rows=%s batch_id=%s",
            table.upper(),
            output_count,
            batch_id,
        )

    assert_referential_integrity(spark, target_suffix)
    customers = spark.table(target_table("silver", "customers", target_suffix))
    replacement_character_condition = F.lit(False)
    for column in ("name", "city", "state"):
        if column in customers.columns:
            replacement_character_condition = replacement_character_condition | (
                F.instr(F.coalesce(F.col(column), F.lit("")), "\ufffd") > 0
            )
    replacement_character_rows = customers.filter(replacement_character_condition).count()
    if replacement_character_rows:
        logger.warning(
            "DATA_QUALITY_WARNING customer text contains replacement character rows=%s; "
            "values are preserved and not guessed",
            replacement_character_rows,
        )
    null_state_codes = customers.filter(F.col("state_code").isNull()).count()
    if null_state_codes:
        logger.warning(
            "DATA_QUALITY_WARNING customers.state_code is null rows=%s; values are preserved",
            null_state_codes,
        )
    return save_ops_metrics(
        spark,
        stage="silver",
        batch_id=batch_id,
        started_at=started_at,
        duration_seconds=time.perf_counter() - timer,
        measurements={
            "input_rows_by_table": input_counts,
            "output_rows_by_table": output_counts,
            "input_rows": sum(input_counts.values()),
            "output_rows": sum(output_counts.values()),
            "iceberg_write_seconds": round(iceberg_write_seconds, 3),
            "data_quality": {
                "primary_keys": "pass",
                "foreign_keys": "pass",
                "row_loss": "none",
            },
        },
    )


def main() -> None:
    configure_logging()
    args = parse_pipeline_args()
    spark = build_spark(f"retail_silver_{args.batch_id}")
    try:
        run(spark, args.batch_id, args.target_suffix)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

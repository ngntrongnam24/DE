"""Tầng Silver: đọc Bronze, làm sạch, kiểm tra rồi ghi vào Silver.

Cách chạy (Airflow chạy mỗi bảng một task):
    spark-submit silver_runner.py                  # chạy mọi bảng trong config/silver_tables.yaml
    spark-submit silver_runner.py --tables sales   # chỉ chạy bảng sales

Thư mục transform/ gồm:
    silver_runner.py   file này: các bước chung cho mọi bảng (class BaseSilver) + điểm chạy (main)
    tables/<bảng>.py   phần riêng của từng bảng, chỉ gồm 2 thứ:
                         transform()  làm sạch dữ liệu, tạo cột Silver
                         rules        luật kiểm tra từng dòng (mã luật trong config/dq_rules.yaml)

Các bước xử lý một bảng (BaseSilver.run):
    1. Tạo bảng Silver và bảng Quarantine nếu chưa có
    2. Đọc phần mới của Bronze (sau mốc đã nạp)
    3. Làm sạch dữ liệu                          <- transform() của bảng
    4. Tách dòng đúng / dòng lỗi                  <- rules của bảng
    5. Bỏ dòng trùng
    6. Ghi dòng đúng vào Silver
    7. Kiểm tra lại Silver (DQ-06, DQ-07, DQ-08)
    8. Ghi dòng lỗi vào Quarantine
    Bước 6-8 có lỗi thì Silver được trả về như trước khi chạy, để lần chạy lại làm lại từ đầu.

Thêm bảng mới: xem hướng dẫn ở đầu config/silver_tables.yaml.
"""

import argparse
import sys
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common.config_loader import load_job_class, load_table_configs
from common.ddl import ensure_table, require_columns
from common.dq import Rule, split_by_rules, table_check, tag_raw
from common.dq_audit import ERROR, DqAuditLogger
from common.iceberg_writer import latest_snapshot_id, merge_scd2, merge_silver, rollback_table, write_quarantine
from common.logger import get_logger
from common.run_audit import RunAuditLogger, RunContext, TableRunRecord, add_run_context_args
from common.spark_session import get_spark_session
from common.watermark import get_silver_watermarks

CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "silver_tables.yaml"

logger = get_logger("silver_runner")


# =====================================================================
# Các bước chung cho mọi bảng Silver
# =====================================================================

class BaseSilver:
    """Mỗi bảng Silver là một class con trong tables/, chỉ viết `transform()` và `rules`."""

    def __init__(self, spark: SparkSession, cfg: dict):
        self.spark = spark
        self.cfg = cfg  # cấu hình của bảng trong silver_tables.yaml
        self.name = cfg["name"]
        self.key = cfg["primary_key"]
        self.bronze = f"{cfg['catalog']}.{cfg['source_space']}.{cfg['source']}"  # 1 bảng Bronze chứa mọi nguồn
        self.target = f"{cfg['catalog']}.{cfg['target_space']}.{self.name}"
        self.quarantine = f"{cfg['catalog']}.{cfg['quarantine_space']}.{cfg['quarantine_table']}"
        # scd_type 2 = giữ lịch sử thay đổi (valid_from / valid_to / is_current), 1 = chỉ giữ bản mới nhất
        self.keeps_history = cfg["scd_type"] == 2

    # ---------- Phần mỗi bảng tự viết (trong tables/<bảng>.py) ----------

    @property
    def rules(self) -> list[Rule]:
        """Luật kiểm tra từng dòng của bảng. Dòng vi phạm vào Quarantine."""
        raise NotImplementedError

    def transform(self, df: DataFrame) -> DataFrame:
        """Làm sạch dữ liệu và tạo các cột của bảng Silver. Phải giữ lại các cột bắt đầu bằng `_`."""
        raise NotImplementedError

    # ---------- Luồng chính ----------

    def run(self, run_log: RunAuditLogger, dq: DqAuditLogger) -> None:
        """Chạy đủ 8 bước cho một bảng. Kết quả chạy ghi vào run_log, kết quả kiểm tra ghi vào dq."""
        with run_log.track(self.target, "iceberg", self.bronze, "merge") as record:  # Silver luôn MERGE (SCD1 hoặc SCD2)
            # Bước 1
            self.create_tables()

            # Bước 2
            bronze, last_watermarks = self.read_bronze()
            if bronze is None:  # chưa có bảng Bronze
                record.mark_skipped()
                return

            # Bước 3. persist: giữ kết quả trong bộ nhớ vì còn dùng nhiều lần bên dưới
            df = self.transform(bronze).persist()
            valid = None
            try:
                record.rows_read = self.count_new_rows(df, last_watermarks, record)
                if record.rows_read == 0:  # không có dữ liệu mới
                    record.mark_skipped()
                    return

                # Bước 4-5
                valid, rejects = split_by_rules(df, self.rules)
                valid = self.dedup(valid).persist()
                n_rejects = self.count_rejects(rejects)

                # Bước 6-8
                self.write(valid, rejects, n_rejects, record, dq)
                logger.info(f"{self.target}: đọc {record.rows_read}, ghi {record.rows_written}, lỗi {n_rejects}")
            finally:
                df.unpersist()
                if valid is not None:
                    valid.unpersist()

    # ---------- Bước 1: tạo bảng ----------

    def create_tables(self) -> None:
        """Tạo bảng Silver và Quarantine từ file DDL trong src/sql/ddl/ nếu chưa có,
        rồi kiểm tra các cột khai báo trong silver_tables.yaml có trong bảng."""
        cfg = self.cfg
        ensure_table(self.spark, "silver", self.name, cfg["catalog"], cfg["target_space"])
        ensure_table(self.spark, "quarantine", cfg["quarantine_table"], cfg["catalog"], cfg["quarantine_space"])

        columns = [self.key, cfg["watermark_column"], *cfg["dedup_order_by"]]
        if self.keeps_history:
            columns += [*cfg["tracked_columns"], "valid_from", "valid_to", "is_current"]
        require_columns(self.spark, self.target, columns, CONFIG_PATH.name)

    # ---------- Bước 2: đọc phần mới của Bronze ----------

    def read_bronze(self) -> tuple[DataFrame | None, dict]:
        """Đọc phần mới của bảng Bronze. Bảng này chứa cả oracle lẫn csv, phân biệt bằng cột _source_system.

        Trả về (dữ liệu mới, {nguồn: mốc cũ}). Dữ liệu = None nếu chưa có bảng Bronze.
        """
        if not self.spark.catalog.tableExists(self.bronze):
            logger.warning(f"Bỏ qua {self.target}: chưa có bảng Bronze {self.bronze}")
            return None, {}

        # Mốc đã nạp của từng nguồn, vd {"oracle": 2026-12-04 08:16, "csv": 2026-12-04 08:17}
        last_watermarks = get_silver_watermarks(self.spark, self.target, self.quarantine, self.cfg["watermark_column"])

        new_rows = self.spark.table(self.bronze).filter(self.is_new_row(last_watermarks))

        # Giữ lại mã và dòng gốc để ghi vào Quarantine nếu dòng bị lỗi
        new_rows = tag_raw(new_rows, self.cfg["natural_keys"], self.bronze)
        return new_rows, {system: str(value) for system, value in last_watermarks.items()}

    def is_new_row(self, last_watermarks: dict) -> Column:
        """Điều kiện để 1 dòng Bronze được coi là mới. Mỗi nguồn so với mốc của riêng nó:

            - nguồn đã có mốc  : chỉ lấy dòng có watermark_column (_ingested_at) lớn hơn mốc của nguồn đó
            - nguồn chưa có mốc: nạp lần đầu, lấy hết

        Vd last_watermarks = {"oracle": T1, "csv": T2} cho ra điều kiện:
            (_source_system không phải oracle / csv)
            OR (_source_system = 'oracle' AND _ingested_at > T1)
            OR (_source_system = 'csv'    AND _ingested_at > T2)
        """
        source = F.col("_source_system")
        watermark = F.col(self.cfg["watermark_column"])

        condition = ~source.isin(list(last_watermarks))  # nguồn chưa có mốc
        for system, last in last_watermarks.items():
            condition = condition | ((source == system) & (watermark > F.lit(last)))
        return condition

    def count_new_rows(self, df: DataFrame, last_watermarks: dict, record: TableRunRecord) -> int:
        """Đếm số dòng mới và ghi mốc cũ / mốc mới của từng nguồn vào nhật ký chạy."""
        watermark_column = self.cfg["watermark_column"]
        stats = df.groupBy("_source_system").agg(F.count("*").alias("rows"), F.max(watermark_column).alias("last"))

        new_watermarks = dict(last_watermarks)
        total = 0
        for row in stats.collect():
            new_watermarks[row["_source_system"]] = str(row["last"])
            total += row["rows"]

        record.set_watermarks(last_watermarks, new_watermarks)
        return total

    # ---------- Bước 4-5: tách dòng lỗi, bỏ dòng trùng ----------

    def count_rejects(self, rejects: DataFrame) -> int:
        """Đếm số dòng lỗi và in ra theo từng lý do, vd {"DQ-02: quantity <= 0": 2}."""
        errors = {r["_error_reason"]: r["count"] for r in rejects.groupBy("_error_reason").count().collect()}
        if errors:
            logger.warning(f"{self.target}: dòng lỗi {errors}")
        return sum(errors.values())

    def dedup(self, df: DataFrame) -> DataFrame:
        """Mỗi mã chỉ giữ dòng mới nhất (theo dedup_order_by trong yaml).

        Bảng giữ lịch sử thì mỗi lần thay đổi là một phiên bản, phân biệt bằng valid_from
        (lúc thay đổi ở nguồn), nên chỉ bỏ dòng trùng cả mã lẫn valid_from.
        """
        same_row = [self.key]
        if self.keeps_history:
            df = df.withColumn("valid_from", F.coalesce("updated_at", self.cfg["watermark_column"]))
            same_row.append("valid_from")

        newest_first = [F.col(c).desc_nulls_last() for c in self.cfg["dedup_order_by"]]
        newest_first.append(F.col("_source_system"))  # bằng giờ nhau thì luôn chọn cùng một nguồn

        rank = F.row_number().over(Window.partitionBy(*same_row).orderBy(*newest_first))
        return df.withColumn("_rank", rank).filter("_rank = 1").drop("_rank")

    # ---------- Bước 6-8: ghi Silver, kiểm tra, ghi Quarantine ----------

    def write(self, valid: DataFrame, rejects: DataFrame, n_rejects: int,
              record: TableRunRecord, dq: DqAuditLogger) -> None:
        """Ghi dòng đúng, kiểm tra lại, rồi ghi dòng lỗi. Có lỗi thì trả Silver về như trước khi chạy."""
        snapshot_before = latest_snapshot_id(self.spark, self.target)
        try:
            # Bước 6
            if self.keeps_history:
                record.rows_written = merge_scd2(self.spark, valid, self.target, self.key, self.cfg["tracked_columns"])
            else:
                merge_silver(self.spark, valid, self.target, self.key)
                record.rows_written = valid.count()

            # Bước 7: kiểm tra sai thì dừng ở đây (raise), không ghi Quarantine
            self.check_silver(valid, dq, f"Đọc {record.rows_read} dòng, trong đó {n_rejects} dòng lỗi")
            dq.raise_if_failed(self.target)

            # Bước 8. Ghi sau cùng vì dòng lỗi cũng làm tăng mốc: nếu ghi trước mà Silver lỗi,
            # lần chạy sau sẽ bỏ qua luôn các dòng đúng của lần này.
            if n_rejects:
                write_quarantine(self.spark, rejects, self.quarantine, self.name)
        except Exception:
            logger.error(f"{self.target}: ghi lỗi, trả bảng về như trước khi chạy")
            record.rows_written = 0
            rollback_table(self.spark, self.target, snapshot_before)
            raise

        record.snapshot_id = latest_snapshot_id(self.spark, self.target)

    def check_silver(self, valid: DataFrame, dq: DqAuditLogger, batch_summary: str) -> None:
        """Bước 7: kiểm tra các mã vừa ghi trong bảng Silver.

            DQ-08  mã vừa ghi phải có trong Silver (không mất dòng)
            DQ-06  không trùng khóa
            DQ-07  bảng giữ lịch sử: mỗi mã có đúng 1 bản hiện tại
        """
        # Với mỗi mã vừa ghi, đếm số dòng của mã đó trong Silver
        counts = [F.count("_silver_updated_at").alias("rows")]
        if self.keeps_history:
            counts += [F.countDistinct("valid_from").alias("versions"), F.count_if("is_current").alias("current_rows")]
        written_keys = valid.select(self.key).distinct()
        per_key = written_keys.join(self.spark.table(self.target), self.key, "left").groupBy(self.key).agg(*counts)

        # Mỗi kiểm tra: (mã luật, điều kiện SQL của một mã bị sai, ghi chú)
        checks = [("DQ-08", "rows = 0", batch_summary)]
        if self.keeps_history:
            checks += [
                ("DQ-06", "rows > versions", f"Không trùng {self.key} + valid_from"),
                ("DQ-07", "rows > 0 AND current_rows <> 1", f"Mỗi {self.key} có đúng 1 dòng is_current"),
            ]
        else:
            checks += [("DQ-06", "rows > 1", f"Không trùng {self.key}")]

        # Đếm số mã sai của mọi kiểm tra trong 1 lần quét
        total, *failed_counts = per_key.selectExpr("count(*)", *[f"count_if({cond})" for _, cond, _ in checks]).first()

        for (rule_code, _, details), failed in zip(checks, failed_counts):
            check_name, metric_name = table_check(rule_code, "silver")  # tên lấy từ dq_rules.yaml
            dq.add(layer="silver", table_name=self.target, severity=ERROR, rule_code=rule_code, check_name=check_name,
                   metric_name=metric_name, actual=failed, expected=0, rows_checked=total, rows_failed=failed,
                   details=details)


# =====================================================================
# Điểm chạy: spark-submit silver_runner.py
# =====================================================================

def parse_args(table_names: list[str]) -> argparse.Namespace:
    # Airflow truyền vào: --tables, --batch-code, --dag-id, --task-id, --try-number
    parser = argparse.ArgumentParser(description="Chạy Bronze -> Silver")
    parser.add_argument("--tables", nargs="+", choices=table_names, default=table_names,
                        help="Bảng cần chạy, bỏ trống = tất cả")
    add_run_context_args(parser)
    return parser.parse_args()


def main() -> None:
    configs = load_table_configs(CONFIG_PATH)  # đúng thứ tự trong yaml: bảng gốc trước, sales sau
    args = parse_args([cfg["name"] for cfg in configs])

    ctx = RunContext.from_args(args, job_name="silver_runner")
    logger.extra["batch_id"] = ctx.batch_code  # để mỗi dòng log có mã lần chạy
    logger.info(f"batch_code={ctx.batch_code} batch_id={ctx.batch_id}")

    run_log = RunAuditLogger(ctx)  # nhật ký chạy -> audit.etl_run_log
    dq_log = DqAuditLogger(ctx)    # kết quả kiểm tra -> audit.dq_check_results
    spark = get_spark_session(app_name="silver_transformation")
    failed_tables = []
    try:
        for cfg in configs:
            name = cfg["name"]
            if name not in args.tables:
                continue

            # Vd customers lỗi thì không chạy sales, tránh đẩy nhầm đơn hàng vào Quarantine vì không tìm thấy khách
            failed_deps = [dep for dep in cfg["depends_on"] if dep in failed_tables]
            if failed_deps:
                logger.error(f"[{name}] Bỏ qua vì bảng cần có trước bị lỗi: {failed_deps}")
                failed_tables.append(name)
                continue

            try:
                table_class = load_job_class(cfg)  # vd transform.tables.sales.SalesSilver
                table_class(spark, cfg).run(run_log, dq_log)
            except Exception:
                # Một bảng lỗi thì ghi nhận rồi chạy tiếp các bảng còn lại
                logger.exception(f"[{name}] Chạy lỗi")
                failed_tables.append(name)
    finally:
        # Luôn ghi nhật ký, kể cả khi có bảng lỗi
        run_log.flush(spark)
        dq_log.flush(spark)
        spark.stop()

    if failed_tables:
        logger.error(f"Các bảng Silver lỗi: {failed_tables}")
        sys.exit(1)  # báo cho Airflow biết task thất bại


if __name__ == "__main__":
    main()

"""Tầng Gold: đọc Silver, tính bảng dim / fact, kiểm tra rồi ghi vào Gold.

Cách chạy (Airflow chạy mỗi bảng một task):
    spark-submit gold_runner.py                       # chạy mọi bảng trong config/gold_tables.yaml
    spark-submit gold_runner.py --tables fact_sales   # chỉ chạy bảng fact_sales

Thư mục serving/ gồm:
    gold_runner.py     file này: các bước chung cho mọi bảng (class BaseGold) + điểm chạy (main)
    tables/<bảng>.py   phần riêng của từng bảng, chỉ viết build(): đọc Silver, tính ra các cột của bảng Gold

Hai cách ghi (write_mode trong gold_tables.yaml), đều dùng MERGE theo primary_key:
    upsert  (dim)  build() tính lại cả bảng, nhưng chỉ dòng mới / khác bảng đích mới được ghi
    merge   (fact) build() chỉ trả phần mới của Silver (sau mốc watermark_column đã nạp)

Các bước xử lý một bảng (BaseGold.run):
    1. Tạo bảng Gold nếu chưa có
    2. Tính dữ liệu                              <- build() của bảng
    3. upsert: chỉ giữ dòng mới / thay đổi
    4. Ghi vào Gold (MERGE)
    5. Kiểm tra lại Gold (DQ-06, DQ-08)
    Bước 4-5 có lỗi thì Gold được trả về như trước khi chạy, để lần chạy lại làm lại từ đầu.

Thêm bảng mới: xem hướng dẫn ở đầu config/gold_tables.yaml.
"""

import argparse
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config_loader import load_job_class, load_table_configs
from common.ddl import ensure_table, require_columns
from common.dq import table_check
from common.dq_audit import ERROR, DqAuditLogger
from common.iceberg_writer import latest_snapshot_id, merge_gold, rollback_table
from common.logger import get_logger
from common.run_audit import RunAuditLogger, RunContext, TableRunRecord, add_run_context_args
from common.spark_session import get_spark_session

CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "gold_tables.yaml"
WRITE_MODES = ("upsert", "merge")

logger = get_logger("gold_runner")


# =====================================================================
# Các bước chung cho mọi bảng Gold
# =====================================================================

class BaseGold:
    """Mỗi bảng Gold là một class con trong tables/, chỉ viết `build()`. Ví dụ:

        class DimStores(BaseGold):
            def build(self, record):
                return self.read("silver.stores").select("store_id", "store_name", ...)
    """

    # Chỉ dùng khi write_mode = merge: dòng đã có trong Gold được cập nhật thế nào (vd fact_sales giữ giá đã chụp)
    preserve_on_update: tuple[str, ...] = ()  # cột giữ nguyên giá trị cũ
    update_exprs: dict[str, str] = {}         # {cột: biểu thức SQL} thay cho giá trị mới

    def __init__(self, spark: SparkSession, cfg: dict):
        self.spark = spark
        self.cfg = cfg  # cấu hình của bảng trong gold_tables.yaml
        self.name = cfg["name"]
        self.key = cfg["primary_key"]
        self.mode = cfg["write_mode"]
        if self.mode not in WRITE_MODES:
            raise ValueError(f"Bảng '{self.name}': write_mode phải là một trong {WRITE_MODES}, nhận '{self.mode}'")
        self.target = f"{cfg['catalog']}.{cfg['target_space']}.{self.name}"

    # ---------- Phần mỗi bảng tự viết (trong tables/<bảng>.py) ----------

    def build(self, record: TableRunRecord) -> DataFrame | None:
        """Trả DataFrame đủ cột của bảng Gold (trừ _gold_loaded_at). None = không có gì để ghi.
        write_mode = merge: tự đếm số dòng đọc vào record.rows_read và ghi mốc bằng record.set_watermarks."""
        raise NotImplementedError

    # ---------- Hàm đọc dùng trong build() ----------

    def read(self, name: str) -> DataFrame:
        """Đọc bảng '<namespace>.<bảng>' trong cùng catalog, vd 'silver.sales', 'gold.fact_sales'."""
        return self.spark.table(f"{self.cfg['catalog']}.{name}")

    def read_current(self, name: str) -> DataFrame:
        """Đọc bảng Silver giữ lịch sử (customers, stores, products): chỉ lấy phiên bản hiện tại, mỗi mã 1 dòng."""
        return self.read(name).filter("is_current")

    # ---------- Luồng chính ----------

    def run(self, run_log: RunAuditLogger, dq: DqAuditLogger) -> None:
        """Chạy đủ 5 bước cho một bảng. Kết quả chạy ghi vào run_log, kết quả kiểm tra ghi vào dq."""
        sources = ", ".join(self.cfg["sources"])
        with run_log.track(self.target, "iceberg", sources, self.mode) as record:
            # Bước 1
            self.create_table()

            # Bước 2
            df = self.build(record)

            # Bước 3. persist: giữ kết quả trong bộ nhớ vì còn đếm và ghi bên dưới
            cached = None
            if df is not None and self.mode == "upsert":
                df = cached = self.changed_rows(df, record).persist()
                record.rows_written = df.count()
                logger.info(f"{self.target}: tính {record.rows_read} dòng, {record.rows_written} dòng mới / thay đổi")
                if record.rows_written == 0:
                    df = None

            # Bước 4-5
            try:
                self.write(df, record, dq)
            finally:
                if cached is not None:
                    cached.unpersist()

    # ---------- Bước 1: tạo bảng ----------

    def create_table(self) -> None:
        """Tạo bảng Gold từ file DDL trong src/sql/ddl/gold/ nếu chưa có,
        rồi kiểm tra các cột khai báo trong gold_tables.yaml có trong bảng."""
        cfg = self.cfg
        ensure_table(self.spark, "gold", self.name, cfg["catalog"], cfg["target_space"])

        columns = [self.key, *(cfg.get("reconcile_by") or []), *(cfg.get("reconcile_sum") or [])]
        if self.mode == "merge":
            columns.append(cfg["watermark_column"])
        require_columns(self.spark, self.target, columns, CONFIG_PATH.name)

    # ---------- Bước 3: upsert chỉ giữ dòng mới / thay đổi ----------

    def changed_rows(self, built: DataFrame, record: TableRunRecord) -> DataFrame:
        """Giữ các dòng mới hoặc khác bảng đích (so mọi cột trừ _gold_loaded_at; NULL so như bằng nhau).

        Vd dim_customers tính lại 6 khách nhưng chỉ 2 khách đổi phân khúc -> trả 2 dòng.
        Dòng không đổi không bị ghi lại, nên _gold_loaded_at = lần cuối dòng đó thay đổi.
        """
        types = {f.name: f.dataType for f in self.spark.table(self.target).schema}
        cols = [c for c in types if c != "_gold_loaded_at"]
        built = built.select(*[F.col(c).cast(types[c]).alias(c) for c in cols])  # cùng kiểu thì mới so được

        record.rows_read = built.count()
        return built.subtract(self.spark.table(self.target).select(*cols))

    # ---------- Bước 4-5: ghi Gold, kiểm tra ----------

    def write(self, df: DataFrame | None, record: TableRunRecord, dq: DqAuditLogger) -> None:
        """Ghi rồi kiểm tra. Có lỗi thì trả Gold về như trước khi chạy.
        df = None (không có gì mới) vẫn kiểm tra, để phát hiện Gold lệch Silver."""
        snapshot_before = latest_snapshot_id(self.spark, self.target)
        try:
            # Bước 4
            if df is None:
                record.mark_skipped()
            else:
                self.merge(df, record)

            # Bước 5: kiểm tra sai thì dừng ở đây (raise)
            self.check_gold(df, dq)
            dq.raise_if_failed(self.target)
        except Exception:
            logger.error(f"{self.target}: ghi lỗi, trả bảng về như trước khi chạy")
            record.rows_written = 0
            rollback_table(self.spark, self.target, snapshot_before)
            raise

        if df is not None:
            record.snapshot_id = latest_snapshot_id(self.spark, self.target)

    def merge(self, df: DataFrame, record: TableRunRecord) -> None:
        """Bước 4: MERGE theo primary_key. merge (fact) chỉ cập nhật dòng có watermark_column mới hơn bản đang có."""
        newer_than = self.cfg["watermark_column"] if self.mode == "merge" else None
        merge_gold(self.spark, df.withColumn("_gold_loaded_at", F.current_timestamp()), self.target, self.key,
                   newer_than, self.preserve_on_update, self.update_exprs)
        if self.mode == "merge":
            record.rows_written = record.rows_read
        logger.info(f"{self.target}: ghi {record.rows_written} dòng ({self.mode})")

    def check_gold(self, written: DataFrame | None, dq: DqAuditLogger) -> None:
        """Bước 5: kiểm tra bảng Gold.

            DQ-06  các khóa vừa ghi không bị trùng (bỏ qua khi không ghi gì)
            DQ-08  khớp với bảng Silver nguồn (chạy cả khi không ghi gì)
        """
        if written is not None:
            self._check_duplicate_key(written, dq)
        if self.cfg.get("reconcile_with"):
            self._check_reconcile(dq)

    def _check_duplicate_key(self, written: DataFrame, dq: DqAuditLogger) -> None:
        """DQ-06: mỗi khóa vừa ghi chỉ có 1 dòng trong bảng Gold."""
        written_keys = written.select(self.key).distinct()
        per_key = self.spark.table(self.target).select(self.key).join(written_keys, self.key, "left_semi").groupBy(self.key).count()
        total, duplicated = per_key.selectExpr("count(*)", "count_if(count > 1)").first()

        samples = None
        if duplicated:
            samples = [r[0] for r in per_key.filter("count > 1").limit(20).collect()]
        check_name, metric_name = table_check("DQ-06", "gold")
        dq.add(layer="gold", table_name=self.target, rule_code="DQ-06", check_name=check_name, severity=ERROR,
               metric_name=metric_name, actual=duplicated, rows_checked=total, rows_failed=duplicated,
               sample_failed_keys=samples, details=f"Không trùng {self.key} (các khóa vừa ghi)")

    def _check_reconcile(self, dq: DqAuditLogger) -> None:
        """DQ-08: số dòng (và tổng các cột reconcile_sum) của Gold phải bằng bảng Silver nguồn, theo từng nhóm.

        Vd fact_sales: reconcile_by [_source_system], reconcile_sum [quantity] cho ra 2 check:
            reconcile_rows          oracle: gold=7 silver=7; csv: gold=1 silver=1
            reconcile_sum_quantity  oracle: gold=14 silver=14; csv: gold=4 silver=4
        """
        cfg = self.cfg
        source = cfg["reconcile_with"]
        silver = self.read(source)
        if cfg.get("reconcile_filter"):
            silver = silver.filter(cfg["reconcile_filter"])

        group_by = cfg.get("reconcile_by") or []
        metrics = {"rows": F.count("*"), **{f"sum_{c}": F.sum(c) for c in cfg.get("reconcile_sum") or []}}
        gold_totals = _totals(self.spark.table(self.target), group_by, metrics)
        silver_totals = _totals(silver, group_by, metrics)
        groups = sorted(set(gold_totals) | set(silver_totals), key=str)

        check_name, _ = table_check("DQ-08", "gold")
        for metric in metrics:
            g = {k: gold_totals.get(k, {}).get(metric) or 0 for k in groups}
            s = {k: silver_totals.get(k, {}).get(metric) or 0 for k in groups}
            mismatched = [k for k in groups if g[k] != s[k]]
            details = "; ".join(f"{_label(k)}: gold={g[k]} silver={s[k]}" for k in groups)
            details += f" (so với {source}{', theo ' + '/'.join(group_by) if group_by else ''})"
            dq.add(layer="gold", table_name=self.target, rule_code="DQ-08", check_name=f"{check_name}_{metric}",
                   severity=cfg.get("reconcile_severity", ERROR), metric_name=metric,
                   actual=sum(g.values()), expected=sum(s.values()),
                   rows_checked=len(groups), rows_failed=len(mismatched),
                   sample_failed_keys=[_label(k) for k in mismatched] or None, details=details)


def _totals(df: DataFrame, group_by: list[str], metrics: dict) -> dict[tuple, dict]:
    """Tính các chỉ số theo nhóm, vd {("oracle",): {"rows": 8, "sum_quantity": 14}}."""
    aggs = [expr.alias(name) for name, expr in metrics.items()]
    rows = (df.groupBy(*group_by).agg(*aggs) if group_by else df.agg(*aggs)).collect()
    return {tuple(r[c] for c in group_by): r.asDict() for r in rows}


def _label(group: tuple) -> str:
    """Tên nhóm để ghi log, vd ("oracle",) -> "oracle"; không chia nhóm -> "all"."""
    return "/".join(map(str, group)) or "all"


# =====================================================================
# Điểm chạy: spark-submit gold_runner.py
# =====================================================================

def parse_args(table_names: list[str]) -> argparse.Namespace:
    # Airflow truyền vào: --tables, --batch-code, --dag-id, --task-id, --try-number
    parser = argparse.ArgumentParser(description="Chạy Silver -> Gold")
    parser.add_argument("--tables", nargs="+", choices=table_names, default=table_names,
                        help="Bảng cần chạy, bỏ trống = tất cả")
    add_run_context_args(parser)
    return parser.parse_args()


def main() -> None:
    configs = load_table_configs(CONFIG_PATH)  # đúng thứ tự trong yaml: dim trước, fact sau, dim_customers cuối
    args = parse_args([cfg["name"] for cfg in configs])

    ctx = RunContext.from_args(args, job_name="gold_runner")
    logger.extra["batch_id"] = ctx.batch_code  # để mỗi dòng log có mã lần chạy
    logger.info(f"batch_code={ctx.batch_code} batch_id={ctx.batch_id}")

    run_log = RunAuditLogger(ctx)  # nhật ký chạy -> audit.etl_run_log
    dq_log = DqAuditLogger(ctx)    # kết quả kiểm tra -> audit.dq_check_results
    spark = get_spark_session(app_name="gold_serving")
    failed_tables = []
    try:
        for cfg in configs:
            name = cfg["name"]
            if name not in args.tables:
                continue

            # Vd fact_sales lỗi thì không chạy dim_customers, tránh tính sai phân khúc khách
            failed_deps = [dep for dep in cfg["depends_on"] if dep in failed_tables]
            if failed_deps:
                logger.error(f"[{name}] Bỏ qua vì bảng cần có trước bị lỗi: {failed_deps}")
                failed_tables.append(name)
                continue

            try:
                table_class = load_job_class(cfg)  # vd serving.tables.fact_sales.FactSales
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
        logger.error(f"Các bảng Gold lỗi: {failed_tables}")
        sys.exit(1)  # báo cho Airflow biết task thất bại


if __name__ == "__main__":
    main()

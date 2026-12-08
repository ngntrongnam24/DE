"""Ghi kết quả kiểm tra chất lượng dữ liệu cấp bảng / batch vào `lakehouse.audit.dq_check_results`.

Khác common/dq.py (luật theo từng dòng -> quarantine), module này ghi chỉ số tổng hợp mỗi lần chạy:
trùng khóa (DQ-06), bản hiện tại (DQ-07) và đối soát / control totals (DQ-08).

- 1 dòng = 1 check x 1 bảng x 1 batch (sheet audit_dq_check_results).
- status: PASS | WARN | FAIL. Mặc định suy từ rows_failed: 0 -> PASS; > 0 -> FAIL nếu severity
  ERROR / BLOCKER, ngược lại WARN. Check có ngưỡng truyền `passed` để tự quyết.
- Job gọi raise_if_failed(bảng) sau khi ghi check -> task Airflow FAILED, dừng các bảng phụ thuộc.

Cách dùng:
    dq = DqAuditLogger(ctx)
    dq.add(layer="silver", table_name=t, rule_code="DQ-06", check_name="duplicate_pk_in_target",
           severity=ERROR, metric_name="duplicate_keys", actual=0, rows_checked=n, rows_failed=0)
    dq.raise_if_failed(t)
    dq.flush(spark)   # gọi trước spark.stop(), cạnh run_log.flush
"""

import json
import numbers
import uuid
from dataclasses import dataclass, field

from pyspark.sql import SparkSession

from common.ddl import ensure_table
from common.logger import get_logger
from common.run_audit import RunContext

logger = get_logger(__name__)

INFO, WARN, ERROR, BLOCKER = "INFO", "WARN", "ERROR", "BLOCKER"
PASS, FAIL = "PASS", "FAIL"
MAX_SAMPLE_KEYS = 20

COLUMNS = [
    "dq_check_id", "batch_id", "batch_code", "layer", "table_name", "rule_code", "check_name",
    "severity", "status", "metric_name", "expected_value", "actual_value", "variance_value",
    "rows_checked", "rows_failed", "sample_failed_keys", "details", "checked_at",
]

DQ_TABLE = "dq_check_results"  # DDL: src/sql/ddl/audit/dq_check_results.sql


class DataQualityError(Exception):
    """Có check mức ERROR / BLOCKER bị FAIL."""


@dataclass
class DqCheck:
    layer: str
    table_name: str
    rule_code: str
    check_name: str
    severity: str
    status: str
    metric_name: str
    expected_value: str | None
    actual_value: str | None
    variance_value: float | None
    rows_checked: int | None
    rows_failed: int
    sample_failed_keys: str | None
    details: str | None
    dq_check_id: str = field(default_factory=lambda: str(uuid.uuid4()))


def _is_number(v) -> bool:
    return isinstance(v, numbers.Number) and not isinstance(v, bool)  # gồm cả Decimal từ Spark


def _sql_literal(v) -> str:
    """Literal Spark SQL; chuỗi escape backslash + nháy đơn. Dùng INSERT ... VALUES thay vì
    createDataFrame để không phụ thuộc pickle Python (chạy được cả trong test local)."""
    if v is None:
        return "NULL"
    if isinstance(v, float):
        return f"CAST({v!r} AS DOUBLE)"
    if isinstance(v, int):
        return str(v)
    s = str(v).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{s}'"


class DqAuditLogger:
    def __init__(self, ctx: RunContext, catalog: str = "lakehouse"):
        self.ctx = ctx
        self.catalog = catalog
        self.table = f"{catalog}.audit.{DQ_TABLE}"
        self.records: list[DqCheck] = []

    def add(self, *, layer: str, table_name: str, rule_code: str, check_name: str, severity: str,
            metric_name: str, actual, expected=None, rows_checked: int | None = None, rows_failed: int = 0,
            passed: bool | None = None, sample_failed_keys: list | None = None, details: str | None = None) -> DqCheck:
        if passed is None:
            passed = rows_failed == 0
        status = PASS if passed else (FAIL if severity in (ERROR, BLOCKER) else WARN)
        variance = float(actual) - float(expected) if _is_number(actual) and _is_number(expected) else None
        check = DqCheck(
            layer=layer, table_name=table_name, rule_code=rule_code, check_name=check_name, severity=severity,
            status=status, metric_name=metric_name,
            expected_value=None if expected is None else str(expected),
            actual_value=None if actual is None else str(actual),
            variance_value=variance, rows_checked=rows_checked, rows_failed=int(rows_failed),
            sample_failed_keys=json.dumps(sample_failed_keys[:MAX_SAMPLE_KEYS], ensure_ascii=False) if sample_failed_keys else None,
            details=details,
        )
        self.records.append(check)
        log = logger.info if status == PASS else logger.warning
        log(f"[DQ {status}] {rule_code} {check_name} {table_name}: {metric_name}={actual}"
            + (f" (kỳ vọng {expected})" if expected is not None else ""))
        return check

    def failures(self, table_name: str | None = None) -> list[DqCheck]:
        return [c for c in self.records if c.status == FAIL and (table_name is None or c.table_name == table_name)]

    def raise_if_failed(self, table_name: str) -> None:
        failed = self.failures(table_name)
        if failed:
            names = ", ".join(f"{c.rule_code} {c.check_name}" for c in failed)
            raise DataQualityError(f"{table_name}: {len(failed)} check DQ FAIL ({names})")

    def flush(self, spark: SparkSession) -> None:
        """Ghi toàn bộ check trong 1 commit; bắt mọi lỗi để không che lỗi chính của job."""
        if not self.records:
            return
        try:
            ensure_table(spark, "audit", DQ_TABLE, self.catalog, "audit")
            rows = []
            for c in self.records:
                values = [c.dq_check_id, self.ctx.batch_id, self.ctx.batch_code, c.layer, c.table_name, c.rule_code,
                          c.check_name, c.severity, c.status, c.metric_name, c.expected_value, c.actual_value,
                          c.variance_value, c.rows_checked, c.rows_failed, c.sample_failed_keys, c.details]
                rows.append("(" + ", ".join(map(_sql_literal, values)) + ", current_timestamp())")
            spark.sql(f"INSERT INTO {self.table} ({', '.join(COLUMNS)}) VALUES " + ", ".join(rows))
            logger.info(f"Đã ghi {len(rows)} dòng DQ vào {self.table}")
        except Exception:
            logger.exception(f"Không ghi được kết quả DQ vào {self.table}")
        finally:
            self.records = []

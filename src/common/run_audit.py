"""Ghi nhật ký chạy vào bảng lakehouse.audit.etl_run_log: mỗi bảng được nạp là một dòng.

Cách dùng:
    run_log = RunAuditLogger(ctx)
    with run_log.track(...) as record:    # bắt đầu theo dõi một bảng
        record.rows_written = 100         # ghi lại kết quả
    run_log.flush(spark)                  # cuối job: ghi tất cả vào bảng nhật ký
"""

import argparse
import uuid
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Iterator

from pyspark.sql import SparkSession

from common.ddl import ensure_table
from common.logger import get_logger

logger = get_logger(__name__)

# DDL: src/sql/ddl/audit/etl_run_log.sql
RUN_LOG_TABLE = "lakehouse.audit.etl_run_log"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def add_run_context_args(parser: argparse.ArgumentParser) -> None:
    """Khai báo các tham số Airflow truyền vào khi chạy job."""
    parser.add_argument("--batch-code")
    parser.add_argument("--dag-id")
    parser.add_argument("--task-id")
    parser.add_argument("--try-number", type=int, default=1)


@dataclass
class RunContext:
    """Thông tin chung của một lần chạy job. Tên các trường trùng với tên cột trong bảng nhật ký."""

    batch_id: str  # mã riêng của lần chạy job, do code tự sinh
    batch_code: str  # tên lần chạy DAG, do Airflow đặt
    job_name: str
    dag_id: str | None = None
    task_id: str | None = None
    try_number: int = 1

    @classmethod
    def from_args(cls, args: argparse.Namespace, job_name: str) -> "RunContext":
        return cls(
            batch_id=str(uuid.uuid4()),
            batch_code=args.batch_code or f"{job_name}_{datetime.now():%Y%m%d%H%M%S}",  # chạy tay thì tự đặt tên
            job_name=job_name,
            dag_id=args.dag_id,
            task_id=args.task_id,
            try_number=args.try_number,
        )


@dataclass
class TableRunRecord:
    """Kết quả nạp của một bảng. Tên các trường trùng với tên cột trong bảng nhật ký."""

    target_table: str
    source_system: str
    source_object: str
    load_mode: str
    status: str = "RUNNING"
    started_at: datetime = field(default_factory=utc_now)
    ended_at: datetime | None = None
    watermark_from: str | None = None
    watermark_to: str | None = None
    source_file_count: int | None = None
    rows_read: int | None = None
    rows_written: int | None = None
    snapshot_id: int | None = None
    error_message: str | None = None

    def set_watermarks(self, watermark_from, watermark_to) -> None:
        """Lưu mốc trước và sau khi nạp, đổi sang chuỗi."""
        self.watermark_from = None if watermark_from is None else str(watermark_from)
        self.watermark_to = None if watermark_to is None else str(watermark_to)

    def mark_skipped(self) -> None:
        """Đánh dấu bảng không có dữ liệu mới."""
        self.status = "SKIPPED"
        self.rows_read = self.rows_read or 0
        self.rows_written = 0


class RunAuditLogger:
    """Gom kết quả của các bảng trong một job, cuối job ghi một lần vào bảng nhật ký."""

    def __init__(self, ctx: RunContext):
        self.ctx = ctx
        self.records: list[TableRunRecord] = []

    @contextmanager
    def track(self, target_table: str, source_system: str, source_object: str, load_mode: str) -> Iterator[TableRunRecord]:
        """Theo dõi một bảng: tự ghi giờ bắt đầu, giờ kết thúc và trạng thái."""
        record = TableRunRecord(target_table, source_system, source_object, load_mode)
        self.records.append(record)
        try:
            yield record  # chạy phần code nằm trong khối "with"
            if record.status == "RUNNING":
                record.status = "SUCCESS"
        except BaseException as error:
            record.status = "FAILED"
            record.error_message = f"{type(error).__name__}: {error}"[:2000]
            raise  # báo lỗi tiếp cho nơi gọi xử lý
        finally:
            record.ended_at = utc_now()

    def flush(self, spark: SparkSession) -> None:
        """Ghi nhật ký vào bảng. Ghi lỗi thì chỉ báo trong log, không làm hỏng job."""
        if not self.records:
            return
        try:
            catalog, namespace, table = RUN_LOG_TABLE.split(".")
            ensure_table(spark, "audit", table, catalog, namespace)

            rows = [self._to_row(record, spark) for record in self.records]
            schema = spark.table(RUN_LOG_TABLE).schema
            spark.createDataFrame(rows, schema).writeTo(RUN_LOG_TABLE).append()
            logger.info(f"Đã ghi {len(rows)} dòng vào {RUN_LOG_TABLE}")
        except Exception:
            logger.exception(f"Không ghi được vào {RUN_LOG_TABLE}")

    def _to_row(self, record: TableRunRecord, spark: SparkSession) -> dict:
        """Ghép thông tin chung và kết quả của một bảng thành một dòng nhật ký."""
        return {
            **asdict(self.ctx),
            **asdict(record),
            "spark_app_id": spark.sparkContext.applicationId,
            "duration_sec": round((record.ended_at - record.started_at).total_seconds(), 3),
        }

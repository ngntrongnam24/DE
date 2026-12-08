"""Job DataOps: kiểm tra audit log sau ingest vào Bronze (dùng chung Oracle / CSV).

1. Mọi bảng phải ở trạng thái SUCCESS hoặc SKIPPED (lần chạy mới nhất của batch).
2. rows_read == rows_written.
3. Có snapshot_id Iceberg hợp lệ khi đã ghi dữ liệu.

Lưu ý: đây chỉ kiểm tra tính nhất quán của chính ingestor (cả hai số đều do ingestor ghi).
Việc đối soát với nguồn do verify_source_vs_bronze.py đảm nhiệm.
"""

import argparse
import sys

sys.path.insert(0, "/opt/airflow/src")

from pyspark.sql import Window
from pyspark.sql import functions as F

from src.common.spark_session import get_spark_session

AUDIT_TABLE = "lakehouse.audit.etl_run_log"
VALID_STATUS = {"SUCCESS", "SKIPPED"}


def parse_args():
    p = argparse.ArgumentParser(description="Verify Bronze ingestion audit log")
    p.add_argument("--batch-id", required=True, help="Giá trị run_id cần đối soát")
    p.add_argument("--job-name", required=True, help="oracle_ingestor | csv_ingestor")
    p.add_argument("--batch-column", default="batch_id",
                   help="Cột trong etl_run_log chứa run_id (batch_id hoặc batch_code)")
    return p.parse_args()


def main():
    args = parse_args()
    spark = get_spark_session(app_name="verify_audit_log")

    print("=" * 66)
    print(f" ĐỐI SOÁT AUDIT: batch={args.batch_id} job={args.job_name}")
    print("=" * 66)

    try:
        df = (
            spark.table(AUDIT_TABLE)
            .where(F.col(args.batch_column) == args.batch_id)
            .where(F.col("job_name") == args.job_name)
        )

        # Retry: chỉ giữ lần chạy mới nhất của mỗi bảng
        if "try_number" in df.columns:
            w = Window.partitionBy("target_table").orderBy(F.col("try_number").desc())
            df = df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")

        records = df.select(
            "target_table", "status", "rows_read", "rows_written", "snapshot_id", "error_message"
        ).collect()

        if not records:
            print(f"[ERROR] Không có bản ghi audit nào cho {args.batch_column}='{args.batch_id}', "
                  f"job_name='{args.job_name}'. Kiểm tra lại tên cột và job_name.")
            sys.exit(1)

        errors = []
        for row in records:
            tbl, status = row["target_table"], row["status"]
            r_read, r_written, snap_id = row["rows_read"], row["rows_written"], row["snapshot_id"]
            print(f"-> [{tbl}] status={status} read={r_read} written={r_written} snapshot={snap_id}")

            if status not in VALID_STATUS:
                errors.append(f"[{tbl}] status={status}: {row['error_message']}")
                continue
            if status == "SKIPPED":
                continue

            if r_read is None or r_written is None:
                errors.append(f"[{tbl}] rows_read hoặc rows_written là NULL")
                continue
            if r_read != r_written:
                errors.append(f"[{tbl}] MẤT DỮ LIỆU: rows_read={r_read} != rows_written={r_written}")
            if r_written > 0 and (snap_id is None or snap_id <= 0):
                errors.append(f"[{tbl}] Đã ghi {r_written} dòng nhưng snapshot_id không hợp lệ")

        if errors:
            print("\n" + "=" * 20 + " PHÁT HIỆN LỖI " + "=" * 20)
            for e in errors:
                print(f"  ❌ {e}")
            sys.exit(1)

        print(f"\n ✅ AUDIT OK: {len(records)} bảng đạt yêu cầu")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
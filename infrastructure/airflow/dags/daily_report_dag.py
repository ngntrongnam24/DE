"""Luồng 4 — Automated Report: Airflow DAG truy vấn Trino (Gold & Audit), xuất CSV và gửi email qua Mailpit.

- Tự động chạy khi DAG `sales_pipeline` (bước cuối của Gold) cập nhật Dataset `lakehouse://gold`, hoặc Trigger thủ công trên Airflow UI (:8083).
- Sử dụng đúng các câu SQL đã chuẩn hóa & lưu trong Superset SQL Lab (`RPT_Daily_Ops_ETL_Summary`, `RPT_Daily_Gold_Products_Summary`).
- Gửi email đính kèm file `.csv` tới Mailpit SMTP (`mailpit:1025` — xem tại http://localhost:8025).
"""

import csv
import json
import os
import smtplib
import time
import urllib.request
from datetime import datetime, timedelta
from email.message import EmailMessage
from pathlib import Path

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator
from common.alerting import notify_sla_miss, notify_task_failure

GOLD = Dataset("lakehouse://gold")

TRINO_URL = os.environ.get("TRINO_HTTP_URL", "http://trino:8080")
SMTP_HOST = os.environ.get("REPORT_SMTP_HOST", "mailpit")
SMTP_PORT = int(os.environ.get("REPORT_SMTP_PORT", "1025"))
REPORT_SENDER = os.environ.get("REPORT_SENDER", "airflow-reports@lakehouse.local")
REPORT_RECIPIENTS = [
    r.strip()
    for r in os.environ.get("REPORT_RECIPIENTS", "dataops-team@lakehouse.local").split(",")
    if r.strip()
]

# Các câu SQL chuẩn hóa từ Superset SQL Lab (Saved Queries)
SQL_OPS_SUMMARY = """
SELECT
    DATE(at_timezone(started_at, 'Asia/Ho_Chi_Minh')) AS run_date,
    dag_id,
    job_name,
    target_table,
    status,
    COALESCE(rows_read, 0) AS rows_read,
    COALESCE(rows_written, 0) AS rows_written,
    ROUND(duration_sec, 2) AS duration_sec,
    at_timezone(started_at, 'Asia/Ho_Chi_Minh') AS started_at_vn
FROM iceberg.audit.etl_run_log
WHERE started_at >= CURRENT_TIMESTAMP - INTERVAL '7' DAY
ORDER BY started_at DESC
""".strip()

SQL_GOLD_PRODUCTS = """
SELECT
    category,
    price_tier,
    COUNT(*) AS product_count,
    ROUND(AVG(unit_cost_usd), 2) AS avg_cost_usd,
    ROUND(AVG(unit_price_usd), 2) AS avg_price_usd,
    ROUND(AVG(margin_pct) * 100, 2) AS avg_margin_pct
FROM iceberg.gold.dim_products
GROUP BY category, price_tier
ORDER BY product_count DESC
""".strip()


def _query_trino(sql: str) -> tuple[list[str], list[list]]:
    """Thực thi SQL qua Trino HTTP REST API (/v1/statement) bằng thư viện chuẩn Python."""
    req = urllib.request.Request(
        f"{TRINO_URL.rstrip('/')}/v1/statement",
        data=sql.encode("utf-8"),
        headers={"X-Trino-User": "airflow", "X-Trino-Catalog": "iceberg"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        payload = json.loads(resp.read().decode("utf-8"))

    columns: list[str] = []
    rows: list[list] = []

    while True:
        if "error" in payload:
            raise RuntimeError(f"Trino query error: {payload['error']}")
        if not columns and payload.get("columns"):
            columns = [c["name"] for c in payload["columns"]]
        if payload.get("data"):
            rows.extend(payload["data"])
        next_uri = payload.get("nextUri")
        if not next_uri:
            break
        time.sleep(0.2)
        with urllib.request.urlopen(urllib.request.Request(next_uri), timeout=30) as resp:
            payload = json.loads(resp.read().decode("utf-8"))

    return columns, rows


def _write_csv(path: Path, columns: list[str], rows: list[list]) -> Path:
    with path.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        writer.writerows(rows)
    return path


def generate_and_send_daily_report(**context) -> None:
    report_date = context["ds"]
    out_dir = Path("/tmp/daily_reports")
    out_dir.mkdir(parents=True, exist_ok=True)

    ops_cols, ops_rows = _query_trino(SQL_OPS_SUMMARY)
    gold_cols, gold_rows = _query_trino(SQL_GOLD_PRODUCTS)

    ops_csv = _write_csv(out_dir / f"daily_ops_report_{report_date}.csv", ops_cols, ops_rows)
    gold_csv = _write_csv(out_dir / f"daily_gold_products_report_{report_date}.csv", gold_cols, gold_rows)

    total_runs = len(ops_rows)
    status_idx = ops_cols.index("status") if "status" in ops_cols else -1
    failed_runs = sum(1 for r in ops_rows if status_idx >= 0 and r[status_idx] == "FAILED")

    msg = EmailMessage()
    msg["Subject"] = f"[Lakehouse Report] Daily Ops & Gold Summary - {report_date}"
    msg["From"] = REPORT_SENDER
    msg["To"] = ", ".join(REPORT_RECIPIENTS)

    html = f"""
    <html>
      <body style="font-family: Arial, sans-serif; color: #222;">
        <h2>Lakehouse Daily Automated Report ({report_date})</h2>
        <p>Báo cáo được tạo tự động từ <b>Airflow DAG (daily_report)</b> thông qua <b>Trino → Iceberg</b>.</p>
        <ul>
          <li><b>Ops Audit (7 ngày gần nhất):</b> {total_runs} lượt chạy ghi nhận ({failed_runs} lượt FAILED).</li>
          <li><b>Gold Products Summary:</b> {len(gold_rows)} nhóm (Category × Price Tier).</li>
        </ul>
        <p>Chi tiết đính kèm trong 2 file CSV bên dưới.</p>
      </body>
    </html>
    """
    msg.set_content(f"Lakehouse Daily Automated Report ({report_date}). Xem file CSV đính kèm.")
    msg.add_alternative(html, subtype="html")

    for csv_path in (ops_csv, gold_csv):
        msg.add_attachment(
            csv_path.read_bytes(),
            maintype="text",
            subtype="csv",
            filename=csv_path.name,
        )

    with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=15) as smtp:
        smtp.send_message(msg)


with DAG(
    dag_id="daily_report",
    start_date=datetime(2026, 1, 1),
    schedule=[GOLD],
    catchup=False,
    max_active_runs=1,
    tags=["report", "superset", "gold", "ops"],
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "sla": timedelta(minutes=15),
        "on_failure_callback": notify_task_failure,
    },
    sla_miss_callback=notify_sla_miss,
) as dag:
    PythonOperator(
        task_id="generate_and_send_daily_report",
        python_callable=generate_and_send_daily_report,
    )

# Task 2: Giám sát, Audit & Cảnh báo (Observability & Alerting)

Tài liệu hướng dẫn triển khai, cấu hình và vận hành hệ thống Observability & Alerting cho Lakehouse DataOps.

---

## 1. Quản trị Audit Log & Logger

Hệ thống đã chuẩn hóa việc ghi nhận vận hành và vết chạy dữ liệu:
* **`src/common/logger.py`**:
  * Cấu hình logger thống nhất với định dạng `[timestamp] [level] [job_name] [batch=...] message`.
  * Hỗ trợ tag `batch_id` / `batch_code` theo từng đợt chạy để dễ trace log từ Spark đến Airflow.
* **`src/common/run_audit.py`**:
  * Tự động ghi nhận thông tin từng lần chạy vào bảng Iceberg **`lakehouse.audit.etl_run_log`**.
  * Chứa đầy đủ: `batch_id`, `dag_id`, `task_id`, `try_number`, `target_table`, `rows_read`, `rows_written`, `duration_sec`, `snapshot_id`, `status`.

---

## 2. Callbacks Cảnh báo Đa kênh (`common.alerting`)

Module `src/common/alerting.py` cung cấp 2 callback tiêu chuẩn:
1. **`notify_task_failure(context)`**: Kích hoạt khi task gặp lỗi terminal (`on_failure_callback`).
2. **`notify_sla_miss(...)`**: Kích hoạt khi task hoặc DAG chạy vượt quá thời hạn cam kết (`sla_miss_callback`).

Cả 2 callback đều tự động phát tán cảnh báo tới **Email**, **Telegram**, và **Slack** tùy theo cấu hình sẵn có mà không làm lộ các thông tin nhạy cảm.

### Hướng dẫn cấu hình kênh nhận thông báo

Bạn có thể cấu hình thông qua **Airflow Variables** (trên Web UI menu *Admin > Variables*) hoặc qua biến môi trường trong file `.env`:

| Kênh | Airflow Variable | Biến môi trường (.env) | Ví dụ giá trị |
| :--- | :--- | :--- | :--- |
| **Email** | `dataops_alert_recipients` *(dạng JSON)* | `DATAOPS_ALERT_RECIPIENTS` | `["de-team@company.com", "lead@company.com"]` |
| **Telegram** | `telegram_bot_token`<br>`telegram_chat_id` | `TELEGRAM_BOT_TOKEN`<br>`TELEGRAM_CHAT_ID` | `123456789:ABCdef...`<br>`-1001234567890` *(ID nhóm chat)* |
| **Slack** | `slack_webhook_url` | `SLACK_WEBHOOK_URL` | `https://hooks.slack.com/services/T.../B.../...` |

> **Lưu ý về Email:** Cấu hình thông tin server SMTP (host, port, user, password) trong menu *Admin > Connections* của Airflow với Connection ID là **`smtp_default`**.

### Cách gắn Callback vào DAG:
```python
from common.alerting import notify_sla_miss, notify_task_failure

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": notify_task_failure,  # Gửi cảnh báo khi task fail
}

with DAG(
    dag_id="example_pipeline",
    default_args=default_args,
    sla_miss_callback=notify_sla_miss,           # Gửi cảnh báo khi trễ SLA
) as dag:
    ...
```

---

## 3. Dựng Dashboard Ops trên Apache Superset

### Bước 1: Kết nối Trino trong Superset
1. Mở Superset (`http://localhost:8088`).
2. Vào **Settings > Database Connections** > bấm **+ Database**.
3. Chọn **Trino** và điền URI kết nối:
   ```text
   trino://trino:8080/iceberg
   ```
4. Bấm **Test Connection** > bấm **Connect**.

---

### Bước 2: Tạo Virtual Datasets từ các câu SQL có sẵn
Vào menu **SQL Lab**, dán nội dung từ các file SQL trong thư mục `tests/dataops_task2/sql/`:

1. **`sql/daily_etl_health.sql`**:
   * Chạy câu lệnh trong SQL Lab > bấm **Save as dataset** với tên `Daily ETL Health`.
   * **Các biểu đồ gợi ý:**
     * **KPI Card:** Total Rows Processed (`total_rows_written`), Overall Success Rate (`success_rate_pct`).
     * **Bar Chart / Time Series:** Số lượng task `SUCCESS` vs `FAILED` theo từng ngày (`run_date`).
     * **Table Chart:** Top các task có thời gian chạy lâu nhất (`max_duration_sec`).

2. **`sql/daily_quarantine_health.sql`**:
   * Chạy câu lệnh > bấm **Save as dataset** với tên `Daily Quarantine Health`.
   * **Các biểu đồ gợi ý:**
     * **Stacked Bar Chart:** Số lượng dòng lỗi bị loại bỏ (`rejected_record_count`) theo từng bảng (`quarantine_table`) mỗi ngày.
     * **Pie Chart / Donut Chart:** Phân bố vi phạm theo quy tắc Data Quality (`dq_rule_ids`).

3. **`sql/daily_dq_health.sql`**:
   * Chạy câu lệnh > bấm **Save as dataset** với tên `Daily DQ Health`.
   * **Các biểu đồ gợi ý:**
     * **Gauge Chart:** Tỷ lệ đạt chuẩn dữ liệu chung (`pass_rate_pct`).
     * **Heatmap / Table:** Danh sách các rule kiểm tra bị failed theo ngày.

---

### Bước 3: Ghép Dashboard "DataOps Pipeline Health"
1. Vào menu **Dashboards** > bấm **+ Dashboard**, đặt tên: **`DataOps Pipeline Health`**.
2. Kéo thả các chart vừa tạo vào bố cục:
   * **Hàng 1:** Các thẻ KPI tổng quan (Success Rate %, Total Rows Read/Written, Total Rejects).
   * **Hàng 2:** Biểu đồ xu hướng ETL theo ngày (Success vs Fail) & Thời gian thực thi.
   * **Hàng 3:** Biểu đồ cách ly dữ liệu xấu Quarantine theo bảng & Rule vi phạm.
3. Bấm **Save** và công khai dashboard.

---

## 4. Chạy Unit Test kiểm thử
Kiểm thử toàn bộ logic alert và callback không cần gửi email/tin nhắn thật:
```powershell
.\.venv\Scripts\pytest tests\dataops_task2\test_notifications.py -v
```

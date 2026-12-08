-- ======================================================================
-- Dashboard Ops: Latest Pipeline & Service/Job Health Status
-- Nguồn dữ liệu: iceberg.audit.etl_run_log
-- Mục đích: Xem trạng thái chạy gần nhất của từng DAG / Job / Target Table,
--          thời gian chạy gần nhất và thông báo lỗi nếu FAILED.
-- ======================================================================

WITH ranked AS (
    SELECT
        dag_id,
        job_name,
        source_system,
        target_table,
        status,
        rows_read,
        rows_written,
        duration_sec,
        error_message,
        at_timezone(started_at, 'Asia/Ho_Chi_Minh') AS last_started_at_vn,
        at_timezone(ended_at, 'Asia/Ho_Chi_Minh') AS last_ended_at_vn,
        DATE_DIFF('minute', started_at, CURRENT_TIMESTAMP) AS minutes_since_last_run,
        ROW_NUMBER() OVER (
            PARTITION BY dag_id, job_name, target_table
            ORDER BY started_at DESC, try_number DESC
        ) AS rn
    FROM audit.etl_run_log
)
SELECT
    dag_id,
    job_name,
    source_system,
    target_table,
    status AS latest_status,
    CASE
        WHEN status = 'FAILED' THEN 'UNHEALTHY'
        WHEN DATE_DIFF('hour', last_started_at_vn, at_timezone(CURRENT_TIMESTAMP, 'Asia/Ho_Chi_Minh')) > 24 THEN 'STALE (>24h)'
        ELSE 'HEALTHY'
    END AS health_state,
    rows_read,
    rows_written,
    duration_sec,
    last_started_at_vn,
    last_ended_at_vn,
    minutes_since_last_run,
    error_message
FROM ranked
WHERE rn = 1
ORDER BY
    CASE status WHEN 'FAILED' THEN 1 WHEN 'SKIPPED' THEN 2 ELSE 3 END,
    last_started_at_vn DESC;

-- ======================================================================
-- Dashboard Ops: Daily ETL Health & Run Metrics
-- Nguồn dữ liệu: Iceberg REST catalog qua Trino: iceberg.audit.etl_run_log
-- Mục đích: Theo dõi sức khỏe pipeline, tỷ lệ Success/Fail/Skipped,
--          số dòng xử lý và thời gian chạy theo ngày & DAG.
-- ======================================================================

WITH latest_attempt AS (
    SELECT
        DATE(at_timezone(started_at, 'Asia/Ho_Chi_Minh')) AS run_date,
        dag_id,
        job_name,
        task_id,
        target_table,
        batch_code,
        status,
        rows_read,
        rows_written,
        duration_sec,
        ROW_NUMBER() OVER (
            PARTITION BY dag_id, task_id, target_table, batch_code
            ORDER BY try_number DESC, started_at DESC
        ) AS attempt_rank
    FROM audit.etl_run_log
    WHERE started_at >= CURRENT_TIMESTAMP - INTERVAL '30' DAY
)
SELECT
    run_date,
    dag_id,
    job_name,
    COUNT(*) AS total_targets_attempted,
    COUNT_IF(status = 'SUCCESS') AS success_count,
    COUNT_IF(status = 'SKIPPED') AS skipped_count,
    COUNT_IF(status = 'FAILED') AS failed_count,
    ROUND(
        100.0 * COUNT_IF(status = 'SUCCESS') / NULLIF(COUNT(*), 0),
        2
    ) AS success_rate_pct,
    SUM(COALESCE(rows_read, 0)) AS total_rows_read,
    SUM(COALESCE(rows_written, 0)) AS total_rows_written,
    ROUND(AVG(duration_sec), 2) AS avg_duration_sec,
    ROUND(MAX(duration_sec), 2) AS max_duration_sec
FROM latest_attempt
WHERE attempt_rank = 1
GROUP BY run_date, dag_id, job_name
ORDER BY run_date DESC, dag_id, job_name;

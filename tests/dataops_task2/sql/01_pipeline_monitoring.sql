-- ======================================================================
-- 01. Pipeline Monitoring (Tổng quan trạng thái Pipeline/DAG & Bar Chart theo ngày)
-- Nguồn: iceberg.audit.etl_run_log
-- ======================================================================

WITH latest_per_dag_target AS (
    SELECT
        dag_id,
        job_name,
        target_table,
        status,
        duration_sec,
        started_at,
        ended_at,
        at_timezone(started_at, 'Asia/Ho_Chi_Minh') AS last_run_vn,
        DATE_DIFF('hour', started_at, CURRENT_TIMESTAMP) AS hours_since_last_run,
        ROW_NUMBER() OVER (
            PARTITION BY dag_id, target_table
            ORDER BY started_at DESC, try_number DESC
        ) AS rn
    FROM audit.etl_run_log
    WHERE dag_id IS NOT NULL
)
SELECT
    dag_id,
    job_name,
    target_table,
    status AS latest_status,
    CASE
        WHEN status = 'RUNNING' THEN 'Running'
        WHEN status = 'FAILED' THEN 'Failed'
        WHEN hours_since_last_run > 24 THEN 'Delayed'
        ELSE 'Success'
    END AS pipeline_state,
    ROUND(duration_sec, 2) AS last_duration_sec,
    last_run_vn,
    hours_since_last_run
FROM latest_per_dag_target
WHERE rn = 1
ORDER BY
    CASE status WHEN 'FAILED' THEN 1 WHEN 'RUNNING' THEN 2 WHEN 'SKIPPED' THEN 3 ELSE 4 END,
    last_run_vn DESC;

-- ======================================================================
-- 01b. Pipeline Execution Daily Trend (Bar Chart: Success vs Failed theo ngày)
-- Nguồn: iceberg.audit.etl_run_log
-- ======================================================================

WITH latest_attempt AS (
    SELECT
        DATE(at_timezone(started_at, 'Asia/Ho_Chi_Minh')) AS run_date,
        dag_id,
        task_id,
        target_table,
        batch_code,
        status,
        duration_sec,
        ROW_NUMBER() OVER (
            PARTITION BY dag_id, task_id, target_table, batch_code
            ORDER BY try_number DESC, started_at DESC
        ) AS rn
    FROM audit.etl_run_log
    WHERE started_at >= CURRENT_TIMESTAMP - INTERVAL '30' DAY
)
SELECT
    run_date,
    COUNT(*) AS total_runs,
    COUNT_IF(status IN ('SUCCESS', 'SKIPPED')) AS success_count,
    COUNT_IF(status = 'FAILED') AS failed_count,
    COUNT_IF(status = 'RUNNING') AS running_count,
    ROUND(100.0 * COUNT_IF(status IN ('SUCCESS', 'SKIPPED')) / NULLIF(COUNT(*), 0), 1) AS success_rate_pct,
    ROUND(AVG(duration_sec), 2) AS avg_duration_sec
FROM latest_attempt
WHERE rn = 1
GROUP BY run_date
ORDER BY run_date ASC;

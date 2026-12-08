-- ======================================================================
-- 05. Recent Incidents (Mockup Image 3: Time | Event | Severity)
-- Nguồn: iceberg.audit.etl_run_log + iceberg.audit.dq_check_results
-- ======================================================================

WITH etl_incidents AS (
    SELECT
        at_timezone(started_at, 'Asia/Ho_Chi_Minh') AS event_time_vn,
        CASE
            WHEN status = 'FAILED' AND job_name LIKE '%ingestor%' THEN 'Ingestion Failed: ' || target_table
            WHEN status = 'FAILED' THEN 'Spark Job Failed: ' || target_table
            WHEN status != 'FAILED' AND duration_sec > 1800 AND job_name LIKE '%ingestor%' THEN 'Ingestion Delayed: ' || target_table
            ELSE 'Pipeline Completed: ' || target_table
        END AS event,
        CASE
            WHEN status = 'FAILED' THEN 'Critical'
            WHEN duration_sec > 1800 AND job_name LIKE '%ingestor%' THEN 'Warning'
            ELSE 'Info'
        END AS severity,
        dag_id,
        job_name,
        status
    FROM audit.etl_run_log
    WHERE started_at >= CURRENT_TIMESTAMP - INTERVAL '7' DAY
),
dq_incidents AS (
    SELECT
        at_timezone(checked_at, 'Asia/Ho_Chi_Minh') AS event_time_vn,
        CASE
            WHEN status = 'FAILED' THEN 'Data Quality Failed (' || rule_code || '): ' || target_table
            ELSE 'Data Quality Passed (' || rule_code || '): ' || target_table
        END AS event,
        CASE
            WHEN status = 'FAILED' AND severity = 'ERROR' THEN 'Critical'
            WHEN status = 'FAILED' THEN 'Warning'
            ELSE 'Info'
        END AS severity,
        'silver_transformation' AS dag_id,
        'dq_audit' AS job_name,
        status
    FROM audit.dq_check_results
    WHERE checked_at >= CURRENT_TIMESTAMP - INTERVAL '7' DAY
)
SELECT * FROM etl_incidents
UNION ALL
SELECT * FROM dq_incidents
ORDER BY event_time_vn DESC
LIMIT 50;

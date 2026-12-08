-- ======================================================================
-- 04. Data Freshness & SLA Compliance
-- Nguồn: iceberg.audit.etl_run_log
-- ======================================================================

WITH latest_table_update AS (
    SELECT
        target_table,
        dag_id,
        job_name,
        status,
        duration_sec,
        started_at,
        ended_at,
        at_timezone(ended_at, 'Asia/Ho_Chi_Minh') AS last_updated_vn,
        DATE_DIFF('minute', ended_at, CURRENT_TIMESTAMP) AS freshness_age_minutes,
        -- SLA Runtime target (giây) cho luồng incremental:
        -- Bronze <= 1800s (30m), Silver <= 2700s (45m), Gold <= 2700s (45m)
        CASE
            WHEN target_table LIKE '%.bronze.%' THEN 1800
            WHEN target_table LIKE '%.silver.%' THEN 2700
            ELSE 2700
        END AS sla_target_sec,
        ROW_NUMBER() OVER (
            PARTITION BY target_table
            ORDER BY ended_at DESC, try_number DESC
        ) AS rn
    FROM audit.etl_run_log
    WHERE ended_at IS NOT NULL
)
SELECT
    target_table,
    dag_id,
    job_name,
    status AS latest_status,
    last_updated_vn,
    ROUND(duration_sec, 2) AS pipeline_latency_sec,
    freshness_age_minutes,
    CASE
        WHEN status = 'FAILED' THEN 'STALE (FAILED)'
        WHEN freshness_age_minutes <= 1440 THEN 'FRESH'
        WHEN freshness_age_minutes <= 2160 THEN 'WARNING'
        ELSE 'STALE (>36h)'
    END AS data_freshness,
    sla_target_sec,
    CASE
        WHEN status != 'FAILED' AND duration_sec <= sla_target_sec AND freshness_age_minutes <= 1440 THEN 1
        ELSE 0
    END AS is_sla_compliant,
    CASE
        WHEN status = 'FAILED' OR freshness_age_minutes > 1440 THEN 1
        ELSE 0
    END AS is_overdue
FROM latest_table_update
WHERE rn = 1
ORDER BY is_overdue DESC, freshness_age_minutes DESC;

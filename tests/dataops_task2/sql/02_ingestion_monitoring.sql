-- ======================================================================
-- 02. Data Ingestion Monitoring (Source -> Bronze Lakehouse)
-- Nguồn: iceberg.audit.etl_run_log
-- ======================================================================

WITH ingest_runs AS (
    SELECT
        DATE(at_timezone(started_at, 'Asia/Ho_Chi_Minh')) AS ingest_date,
        at_timezone(started_at, 'Asia/Ho_Chi_Minh') AS started_at_vn,
        at_timezone(ended_at, 'Asia/Ho_Chi_Minh') AS ended_at_vn,
        dag_id,
        job_name,
        source_system,
        source_object,
        target_table,
        load_mode,
        watermark_from,
        watermark_to,
        COALESCE(rows_read, 0) AS rows_read,
        COALESCE(rows_written, 0) AS rows_written,
        CASE WHEN status = 'FAILED' THEN COALESCE(rows_read, 1) ELSE 0 END AS failed_records_est,
        ROUND(duration_sec, 2) AS duration_sec,
        status,
        error_message,
        ROW_NUMBER() OVER (
            PARTITION BY source_system, target_table
            ORDER BY started_at DESC, try_number DESC
        ) AS latest_rn
    FROM audit.etl_run_log
    WHERE job_name IN ('oracle_ingestor', 'csv_ingestor')
       OR source_system IN ('oracle', 'csv')
)
SELECT
    ingest_date,
    started_at_vn,
    ended_at_vn,
    dag_id,
    source_system,
    source_object,
    target_table,
    load_mode,
    watermark_from,
    watermark_to,
    rows_read,
    rows_written AS new_rows_ingested,
    failed_records_est,
    ROUND(
        CASE
            WHEN status = 'FAILED' THEN 0.0
            WHEN rows_read = 0 THEN 100.0
            ELSE 100.0 * rows_written / NULLIF(rows_read, 0)
        END,
        2
    ) AS ingest_success_rate_pct,
    duration_sec AS ingest_duration_sec,
    status,
    CASE
        WHEN status = 'FAILED' THEN 'OUT_OF_SYNC'
        WHEN DATE_DIFF('hour', started_at_vn, at_timezone(CURRENT_TIMESTAMP, 'Asia/Ho_Chi_Minh')) > 24 THEN 'STALE'
        ELSE 'IN_SYNC'
    END AS sync_status,
    latest_rn = 1 AS is_latest_run,
    error_message
FROM ingest_runs
ORDER BY started_at_vn DESC;

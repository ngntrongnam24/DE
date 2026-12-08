-- ======================================================================
-- 03. Data Quality Monitoring (6 chiều DQ: Completeness, Uniqueness,
--     Validity, Consistency, Accuracy, Referential Integrity)
-- Nguồn: iceberg.audit.dq_check_results + iceberg.audit.etl_run_log
-- ======================================================================

WITH dq_checks AS (
    SELECT
        DATE(at_timezone(checked_at, 'Asia/Ho_Chi_Minh')) AS check_date,
        target_table,
        rule_type AS dq_dimension,
        rule_code,
        rule_name,
        severity,
        status,
        failed_records_count,
        total_records_count,
        ROUND(100.0 - COALESCE(fail_rate_pct, 0.0), 2) AS pass_rate_pct
    FROM audit.dq_check_results
    WHERE checked_at >= CURRENT_TIMESTAMP - INTERVAL '30' DAY
),
accuracy_reconcil AS (
    -- Chiều Accuracy: đối soát số dòng đọc vào vs ghi ra thành công ở tầng Silver/Gold
    SELECT
        DATE(at_timezone(started_at, 'Asia/Ho_Chi_Minh')) AS check_date,
        target_table,
        'ACCURACY' AS dq_dimension,
        'ACC-01' AS rule_code,
        'rows_written vs rows_read reconciliation' AS rule_name,
        'INFO' AS severity,
        CASE WHEN status = 'FAILED' THEN 'FAILED' ELSE 'PASSED' END AS status,
        GREATEST(COALESCE(rows_read, 0) - COALESCE(rows_written, 0), 0) AS failed_records_count,
        COALESCE(rows_read, 0) AS total_records_count,
        ROUND(
            CASE
                WHEN status = 'FAILED' THEN 0.0
                WHEN COALESCE(rows_read, 0) = 0 THEN 100.0
                ELSE 100.0 * COALESCE(rows_written, 0) / NULLIF(rows_read, 0)
            END,
            2
        ) AS pass_rate_pct
    FROM audit.etl_run_log
    WHERE started_at >= CURRENT_TIMESTAMP - INTERVAL '30' DAY
      AND status = 'SUCCESS'
)
SELECT * FROM dq_checks
UNION ALL
SELECT * FROM accuracy_reconcil
ORDER BY check_date DESC, dq_dimension, target_table;

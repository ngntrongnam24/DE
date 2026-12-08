-- ======================================================================
-- Dashboard Ops: Daily Data Quality Checks Health
-- Nguồn dữ liệu: Iceberg REST catalog qua Trino: iceberg.audit.dq_check_results
-- Mục đích: Theo dõi kết quả kiểm tra chất lượng dữ liệu (DQ Check)
--          tỷ lệ Pass/Fail theo từng bảng, rule name và mức độ nghiêm trọng (severity).
-- ======================================================================

SELECT
    DATE(at_timezone(checked_at, 'Asia/Ho_Chi_Minh')) AS check_date,
    target_table,
    rule_name,
    rule_type,
    severity,
    COUNT(*) AS total_checks,
    COUNT_IF(status = 'PASSED') AS passed_checks,
    COUNT_IF(status = 'FAILED') AS failed_checks,
    ROUND(
        100.0 * COUNT_IF(status = 'PASSED') / NULLIF(COUNT(*), 0),
        2
    ) AS pass_rate_pct,
    SUM(failed_records_count) AS total_failed_records
FROM audit.dq_check_results
WHERE checked_at >= CURRENT_TIMESTAMP - INTERVAL '30' DAY
GROUP BY
    DATE(at_timezone(checked_at, 'Asia/Ho_Chi_Minh')),
    target_table,
    rule_name,
    rule_type,
    severity
ORDER BY check_date DESC, failed_checks DESC;

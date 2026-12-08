-- ======================================================================
-- Dashboard Ops: Daily Quarantine Health (Data Rejects Tracking)
-- Nguồn dữ liệu: Iceberg REST catalog qua Trino: iceberg.quarantine.*_rejects
-- Mục đích: Giám sát số lượng dữ liệu bẩn / không hợp lệ bị cách ly vào Quarantine
--          phân loại theo bảng nguồn và quy tắc chất lượng dữ liệu (DQ Rule).
-- ======================================================================

WITH rejects_union AS (
    SELECT
        'customers_rejects' AS quarantine_table,
        source_table,
        _source_system AS source_system,
        dq_rule_ids,
        _quarantined_at AS quarantined_at
    FROM iceberg.quarantine.customers_rejects

    UNION ALL

    SELECT
        'stores_rejects' AS quarantine_table,
        source_table,
        _source_system AS source_system,
        dq_rule_ids,
        _quarantined_at AS quarantined_at
    FROM iceberg.quarantine.stores_rejects

    UNION ALL

    SELECT
        'products_rejects' AS quarantine_table,
        source_table,
        _source_system AS source_system,
        dq_rule_ids,
        _quarantined_at AS quarantined_at
    FROM iceberg.quarantine.products_rejects

    UNION ALL

    SELECT
        'sales_rejects' AS quarantine_table,
        source_table,
        _source_system AS source_system,
        dq_rule_ids,
        _quarantined_at AS quarantined_at
    FROM iceberg.quarantine.sales_rejects
)
SELECT
    DATE(at_timezone(quarantined_at, 'Asia/Ho_Chi_Minh')) AS quarantine_date,
    quarantine_table,
    source_table,
    source_system,
    dq_rule_ids,
    COUNT(*) AS rejected_record_count
FROM rejects_union
WHERE quarantined_at >= CURRENT_TIMESTAMP - INTERVAL '30' DAY
GROUP BY
    DATE(at_timezone(quarantined_at, 'Asia/Ho_Chi_Minh')),
    quarantine_table,
    source_table,
    source_system,
    dq_rule_ids
ORDER BY quarantine_date DESC, rejected_record_count DESC;

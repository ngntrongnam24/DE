CREATE TABLE IF NOT EXISTS {table} (
    dq_check_id        STRING    COMMENT 'UUIDv4 moi luot chay 1 check',
    batch_id           STRING    COMMENT 'UUID lan chay batch, khop audit.etl_run_log.batch_id',
    batch_code         STRING    COMMENT 'Ten ma lo (Airflow run_id), khop _batch_code',
    layer              STRING    COMMENT 'bronze | silver | gold',
    table_name         STRING    COMMENT 'Bang duoc kiem tra, vd lakehouse.silver.sales',
    rule_code          STRING    COMMENT 'Ma luat trong config/dq_rules.yaml, vd DQ-06',
    check_name         STRING    COMMENT 'Ten check, vd duplicate_pk_in_target',
    severity           STRING    COMMENT 'INFO | WARN | ERROR | BLOCKER',
    status             STRING    COMMENT 'PASS | WARN | FAIL',
    metric_name        STRING    COMMENT 'Ten chi so do',
    expected_value     STRING    COMMENT 'Gia tri ky vong / tu tang truoc',
    actual_value       STRING    COMMENT 'Gia tri do duoc',
    variance_value     DOUBLE    COMMENT 'actual - expected (neu la so)',
    rows_checked       BIGINT    COMMENT 'So dong / khoa tham gia kiem tra',
    rows_failed        BIGINT    COMMENT 'So dong / khoa / nhom vi pham',
    sample_failed_keys STRING    COMMENT 'JSON toi da 20 khoa vi pham',
    details            STRING    COMMENT 'Ghi chu chi tiet',
    checked_at         TIMESTAMP COMMENT 'Thoi diem kiem tra'
) USING iceberg
PARTITIONED BY (days(checked_at))
TBLPROPERTIES (
    'format-version' = '2'
)

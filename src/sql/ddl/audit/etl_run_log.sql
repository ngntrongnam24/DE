CREATE TABLE IF NOT EXISTS {table} (
    batch_id          STRING    COMMENT 'UUIDv4 sinh moi lan chay job, trung voi cot _batch_id trong bang du lieu',
    batch_code        STRING    COMMENT 'Ten ma lo (Airflow run_id), trung voi cot _batch_code trong bang du lieu',
    dag_id            STRING    COMMENT 'DAG goi job; NULL neu chay tay bang spark-submit',
    task_id           STRING    COMMENT 'Task Airflow goi job',
    try_number        INT       COMMENT 'Lan thu cua task (1 = lan dau, tang khi retry/Clear)',
    job_name          STRING    COMMENT 'Ten job Spark, vd oracle_ingestor',
    spark_app_id      STRING    COMMENT 'applicationId de tra cuu tren Spark UI',
    source_system     STRING    COMMENT 'oracle | csv | iceberg',
    source_object     STRING    COMMENT 'Bang/folder nguon',
    target_table      STRING    COMMENT 'Bang Iceberg dich, vd lakehouse.bronze.sales',
    load_mode         STRING    COMMENT 'full | incremental | merge',
    watermark_from    STRING    COMMENT 'Moc truoc khi nap (dang chuoi)',
    watermark_to      STRING    COMMENT 'Moc lon nhat sau khi nap (dang chuoi)',
    source_file_count INT       COMMENT 'So file da doc (chi nguon file)',
    rows_read         BIGINT    COMMENT 'So dong doc tu nguon',
    rows_written      BIGINT    COMMENT 'So dong ghi vao bang dich (0 neu SKIPPED)',
    snapshot_id       BIGINT    COMMENT 'Snapshot Iceberg sinh ra boi lan ghi, dung de time travel/rollback',
    status            STRING    COMMENT 'SUCCESS | SKIPPED | FAILED',
    error_message     STRING    COMMENT 'Loi rut gon; stack trace day du xem log task Airflow',
    started_at        TIMESTAMP,
    ended_at          TIMESTAMP,
    duration_sec      DOUBLE
) USING iceberg
TBLPROPERTIES (
    'format-version' = '2'
)

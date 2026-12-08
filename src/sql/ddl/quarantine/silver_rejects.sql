CREATE TABLE IF NOT EXISTS {table} (
    _quarantine_id  STRING    NOT NULL COMMENT 'Dinh danh ban ghi loi (SHA-256 tu bang nguon + du lieu goc)',
    table_rejects   STRING    NOT NULL COMMENT 'Bang Silver cua dong loi: customers | stores | products | sales',
    source_table    STRING    NOT NULL COMMENT 'Bang Bronze nguon phat sinh loi',
    _source_system  STRING    NOT NULL COMMENT 'He thong nguon: oracle | csv',
    _source_file    STRING             COMMENT 'Ten file nguon (neu _source_system = csv)',
    _source_key     STRING             COMMENT 'Khoa nghiep vu cua ban ghi bi loai',
    _error_code     STRING    NOT NULL COMMENT 'Danh sach ma rule DQ vi pham, vd DQ-02,DQ-05',
    _error_reason   STRING    NOT NULL COMMENT 'Mo ta chi tiet ly do vi pham',
    _raw_payload    STRING    NOT NULL COMMENT 'Toan bo ban ghi goc dang JSON de dieu tra / xu ly lai',
    _retry_status   STRING    NOT NULL COMMENT 'Trang thai xu ly lai; chua co co che xu ly lai nen luon la PENDING',
    _ingested_at    TIMESTAMP          COMMENT 'Thoi diem ban ghi duoc nap vao Bronze (moc de khong doc lai dong loi)',
    _batch_code     STRING    NOT NULL COMMENT 'Ma lo chay pipeline',
    _batch_id       STRING    NOT NULL COMMENT 'UUID dinh danh lan chay batch',
    _quarantined_at TIMESTAMP NOT NULL COMMENT 'Thoi diem ban ghi bi dua vao Quarantine'
) USING iceberg
PARTITIONED BY (days(_quarantined_at))
TBLPROPERTIES (
    'format-version' = '2'
)

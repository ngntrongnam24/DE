-- Dung chung cho stores_db (Oracle) va stores_csv (CSV)
CREATE TABLE IF NOT EXISTS {table} (
    store_key          INT                     COMMENT 'PK logic: ma cua hang giu nguyen ten cot nguon (0 = cua hang ao kenh Online)',
    country            STRING                  COMMENT 'Quoc gia dat cua hang (Online ghi Online)',
    state              STRING                  COMMENT 'Bang / tinh / vung noi dat cua hang',
    square_meters      DECIMAL(10, 2)          COMMENT 'Dien tich mat bang, don vi m2',
    open_date          DATE                    COMMENT 'Ngay khai truong cua hang',
    is_deleted         BOOLEAN                 COMMENT 'Co xoa mem tu nguon (false = dang hoat dong; tu Oracle NUMBER(1) 0/1 hoac CSV)',
    updated_at         TIMESTAMP               COMMENT 'Thoi diem cap nhat ban ghi tai nguon (watermark Oracle)',
    _ingested_at       TIMESTAMP      NOT NULL COMMENT 'Thoi diem ghi vao tang Bronze (partition days)',
    _batch_code        STRING         NOT NULL COMMENT 'Ma lo chay pipeline (vd bronze_oracle_20261126_01 hoac Airflow run_id)',
    _batch_id          STRING         NOT NULL COMMENT 'UUID dinh danh lan chay batch',
    _source_system     STRING         NOT NULL COMMENT 'He thong nguon: oracle | csv',
    _source_file       STRING                  COMMENT 'Ten file nguon (NULL voi nguon oracle)',
    _file_date         STRING                  COMMENT 'Ngay cua file CSV YYYY-MM-DD lay tu ten file (watermark CSV; NULL voi oracle)'
) USING iceberg
PARTITIONED BY (days(_ingested_at))
TBLPROPERTIES (
    'format-version' = '2'
)

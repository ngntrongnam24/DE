-- Dung chung cho customers_db (Oracle) va customers_csv (CSV)
CREATE TABLE IF NOT EXISTS {table} (
    customer_key       INT                     COMMENT 'PK logic: ma khach hang giu nguyen ten cot nguon (ep INT tu Oracle NUMBER theo F18)',
    gender             STRING                  COMMENT 'Gioi tinh khach hang',
    name               STRING                  COMMENT 'Ho ten day du cua khach hang (PII)',
    city               STRING                  COMMENT 'Thanh pho / dia phuong noi khach hang cu tru',
    state_code         STRING                  COMMENT 'Ma viet tat bang / tinh / vung hanh chinh',
    state              STRING                  COMMENT 'Ten day du bang / tinh / vung',
    zip_code           STRING                  COMMENT 'Ma buu chinh, dinh dang khac nhau theo quoc gia (co chu cai voi UK, CA, NL)',
    country            STRING                  COMMENT 'Quoc gia noi khach hang cu tru',
    continent          STRING                  COMMENT 'Chau luc noi khach hang cu tru',
    birthday           DATE                    COMMENT 'Ngay sinh khach hang (PII)',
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

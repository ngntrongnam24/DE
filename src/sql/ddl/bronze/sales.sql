-- Dung chung cho sales_db (Oracle) va sales_csv (CSV)
CREATE TABLE IF NOT EXISTS {table} (
    order_number       STRING                  COMMENT 'PK logic (order_number, line_item): so don hang giu nguyen ten cot nguon',
    line_item          INT                     COMMENT 'PK logic (order_number, line_item): so thu tu dong hang trong don',
    order_date         DATE                    COMMENT 'Ngay dat hang (ngay ghi nhan giao dich)',
    delivery_date      DATE                    COMMENT 'Ngay giao hang, chi co voi don kenh Online (store_key = 0)',
    customer_key       INT                     COMMENT 'FK -> customers.customer_key',
    store_key          INT                     COMMENT 'FK -> stores.store_key (0 = cua hang ao kenh Online)',
    product_key        INT                     COMMENT 'FK -> products.product_key',
    quantity           INT                     COMMENT 'So luong san pham cua dong hang',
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

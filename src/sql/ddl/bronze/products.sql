-- Dung chung cho products_db (Oracle) va products_csv (CSV)
CREATE TABLE IF NOT EXISTS {table} (
    product_key        INT                     COMMENT 'PK logic: ma san pham (SKU) giu nguyen ten cot nguon (ep INT theo F18)',
    product_name       STRING                  COMMENT 'Ten san pham day du (thuong hieu + dong san pham + model + mau)',
    brand              STRING                  COMMENT 'Thuong hieu san pham',
    color              STRING                  COMMENT 'Mau sac san pham',
    unit_cost_usd      DECIMAL(18, 2)          COMMENT 'Gia von 1 don vi, USD (gia hien hanh, khong co lich su)',
    unit_price_usd     DECIMAL(18, 2)          COMMENT 'Gia ban niem yet 1 don vi, USD (gia hien hanh)',
    subcategory_key    INT                     COMMENT 'Ma nganh hang con (phang hoa trong PRODUCTS)',
    subcategory        STRING                  COMMENT 'Ten nganh hang con',
    category_key       INT                     COMMENT 'Ma nganh hang (phang hoa trong PRODUCTS)',
    category           STRING                  COMMENT 'Ten nganh hang',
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

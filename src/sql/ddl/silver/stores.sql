CREATE TABLE IF NOT EXISTS {table} (
    store_id           STRING         NOT NULL COMMENT 'PK Surrogate Key (store_code = 0 map chung 1 ID cho moi nguon)',
    store_code         INT            NOT NULL COMMENT 'NK ma cua hang tu nguon (0 = kenh Online)',
    store_name         STRING         NOT NULL COMMENT 'Ten cua hang chuan hoa (Online Store hoac state - country)',
    store_type         STRING         NOT NULL COMMENT 'Loai cua hang (BR-03): ONLINE | IN_STORE',
    country            STRING         NOT NULL COMMENT 'Quoc gia dat cua hang (Online voi store_code = 0)',
    state              STRING         NOT NULL COMMENT 'Bang/tinh dat cua hang',
    square_meters      DECIMAL(10, 2) NOT NULL COMMENT 'Dien tich mat bang m2 (Online = 0.00; IN_STORE > 0)',
    store_size_tier    STRING         NOT NULL COMMENT 'Phan hang dien tich (BR-09/10): ONLINE | SMALL | MEDIUM | LARGE',
    open_date          DATE                    COMMENT 'Ngay khai truong',
    is_deleted         BOOLEAN        NOT NULL COMMENT 'Co xoa mem dong bo tu Bronze (COALESCE ve false)',
    updated_at         TIMESTAMP               COMMENT 'Thoi diem cap nhat ban ghi tai nguon (watermark MERGE)',
    _ingested_at       TIMESTAMP      NOT NULL COMMENT 'Thoi diem nap vao tang Bronze',
    _batch_code        STRING         NOT NULL COMMENT 'Ma lo chay pipeline ke thua tu Bronze',
    _batch_id          STRING         NOT NULL COMMENT 'UUID dinh danh lan chay batch ke thua tu Bronze',
    _source_system     STRING         NOT NULL COMMENT 'He thong nguon: oracle | csv',
    _source_file       STRING                  COMMENT 'Ten file nguon (ap dung khi _source_system = csv)',
    _silver_updated_at TIMESTAMP      NOT NULL COMMENT 'Thoi diem chuan hoa va MERGE vao tang Silver',
    valid_from         TIMESTAMP      NOT NULL COMMENT 'SCD2: luc phien ban bat dau dung (updated_at cua nguon, trong thi _ingested_at)',
    valid_to           TIMESTAMP               COMMENT 'SCD2: luc phien ban het dung (NULL = van con dung)',
    is_current         BOOLEAN        NOT NULL COMMENT 'SCD2: TRUE = phien ban moi nhat cua khoa'
) USING iceberg
TBLPROPERTIES (
    'format-version' = '2'
)

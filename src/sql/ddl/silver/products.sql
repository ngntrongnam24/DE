CREATE TABLE IF NOT EXISTS {table} (
    product_id         STRING         NOT NULL COMMENT 'PK Surrogate Key (SHA-256 tu _source_system + product_code)',
    product_code       INT            NOT NULL COMMENT 'NK ma san pham SKU tu nguon (product_key)',
    product_name       STRING         NOT NULL COMMENT 'Ten san pham day du (TRIM, DQ-01)',
    brand              STRING                  COMMENT 'Thuong hieu san pham (TRIM)',
    color              STRING                  COMMENT 'Mau sac san pham (TRIM)',
    unit_cost_usd      DECIMAL(18, 2) NOT NULL COMMENT 'Gia von 1 don vi USD (>= 0 va <= unit_price_usd)',
    unit_price_usd     DECIMAL(18, 2) NOT NULL COMMENT 'Gia ban niem yet USD (> 0 va >= unit_cost_usd)',
    unit_margin_usd    DECIMAL(18, 2) NOT NULL COMMENT 'Loi nhuan gop don vi = unit_price_usd - unit_cost_usd',
    margin_pct         DECIMAL(7, 4)  NOT NULL COMMENT 'Bien loi nhuan don vi = unit_margin_usd / unit_price_usd',
    price_tier         STRING         NOT NULL COMMENT 'Phan khuc gia (BR-11): BUDGET | MID_RANGE | PREMIUM',
    subcategory_key    INT            NOT NULL COMMENT 'Ma nganh hang con',
    subcategory        STRING         NOT NULL COMMENT 'Ten nganh hang con (TRIM)',
    category_key       INT            NOT NULL COMMENT 'Ma nganh hang',
    category           STRING         NOT NULL COMMENT 'Ten nganh hang (TRIM)',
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

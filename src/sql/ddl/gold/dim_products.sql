CREATE TABLE IF NOT EXISTS {table} (
    product_id      STRING         NOT NULL COMMENT 'PK = silver.products.product_id',
    product_code    INT            NOT NULL COMMENT 'NK ma SKU goc (khong duy nhat giua 2 nguon)',
    product_name    STRING         NOT NULL COMMENT 'Ten san pham',
    brand           STRING                  COMMENT 'Thuong hieu',
    color           STRING                  COMMENT 'Mau sac',
    unit_cost_usd   DECIMAL(18, 2) NOT NULL COMMENT 'Gia von niem yet hien hanh (USD)',
    unit_price_usd  DECIMAL(18, 2) NOT NULL COMMENT 'Gia ban niem yet hien hanh (USD)',
    unit_margin_usd DECIMAL(18, 2) NOT NULL COMMENT 'unit_price_usd - unit_cost_usd',
    margin_pct      DECIMAL(7, 4)  NOT NULL COMMENT 'unit_margin_usd / unit_price_usd',
    price_tier      STRING         NOT NULL COMMENT 'BR-11: BUDGET | MID_RANGE | PREMIUM',
    subcategory_key INT            NOT NULL COMMENT 'Ma nganh hang con',
    subcategory     STRING         NOT NULL COMMENT 'Ten nganh hang con',
    category_key    INT            NOT NULL COMMENT 'Ma nganh hang',
    category        STRING         NOT NULL COMMENT 'Ten nganh hang',
    is_deleted      BOOLEAN        NOT NULL COMMENT 'Co xoa mem tu Silver (giu dong de bao toan FK tu fact)',
    _source_system  STRING         NOT NULL COMMENT 'He thong nguon: oracle | csv',
    _gold_loaded_at TIMESTAMP      NOT NULL COMMENT 'Thoi diem build tang Gold (SCD1)'
) USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.merge.mode' = 'copy-on-write',
    'write.update.mode' = 'copy-on-write',
    'write.delete.mode' = 'copy-on-write'
)

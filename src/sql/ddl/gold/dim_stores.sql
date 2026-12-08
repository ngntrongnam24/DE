CREATE TABLE IF NOT EXISTS {table} (
    store_id             STRING         NOT NULL COMMENT 'PK = silver.stores.store_id (Online dung chung 1 id)',
    store_code           INT            NOT NULL COMMENT 'NK ma cua hang goc (0 = Online)',
    store_name           STRING         NOT NULL COMMENT 'Ten cua hang hien thi',
    store_type           STRING         NOT NULL COMMENT 'BR-03: ONLINE | IN_STORE',
    is_online            BOOLEAN        NOT NULL COMMENT 'store_type = ONLINE, loai Online khoi phan tich theo quoc gia / m2',
    country              STRING         NOT NULL COMMENT 'Quoc gia dat cua hang (Online voi store 0)',
    state                STRING         NOT NULL COMMENT 'Bang/tinh dat cua hang',
    square_meters        DECIMAL(10, 2) NOT NULL COMMENT 'Dien tich m2 (Online = 0.00)',
    store_size_tier      STRING         NOT NULL COMMENT 'BR-09/10: ONLINE | SMALL | MEDIUM | LARGE',
    open_date            DATE                    COMMENT 'Ngay khai truong',
    store_age_years      DECIMAL(5, 2)           COMMENT 'Tuoi cua hang theo ngay chay (NULL voi Online)',
    is_default_open_date BOOLEAN        NOT NULL COMMENT 'F16: open_date = 2010-01-01 (nghi la gia tri mac dinh)',
    is_deleted           BOOLEAN        NOT NULL COMMENT 'Co xoa mem tu Silver (giu dong de bao toan FK tu fact)',
    _source_system       STRING         NOT NULL COMMENT 'He thong nguon: oracle | csv',
    _gold_loaded_at      TIMESTAMP      NOT NULL COMMENT 'Thoi diem build tang Gold (SCD1)'
) USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.merge.mode' = 'copy-on-write',
    'write.update.mode' = 'copy-on-write',
    'write.delete.mode' = 'copy-on-write'
)

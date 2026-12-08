CREATE TABLE IF NOT EXISTS {table} (
    customer_id      STRING    NOT NULL COMMENT 'PK = silver.customers.customer_id',
    customer_code    INT       NOT NULL COMMENT 'NK ma khach hang goc (khong duy nhat giua 2 nguon)',
    gender           STRING    NOT NULL COMMENT 'BR-14: Male | Female | Unknown',
    name             STRING    NOT NULL COMMENT 'Ho ten (PII - khong cap quyen cho Analyst)',
    city             STRING             COMMENT 'Thanh pho',
    state_code       STRING             COMMENT 'Ma bang/tinh',
    state            STRING             COMMENT 'Ten bang/tinh',
    zip_code         STRING             COMMENT 'Ma buu chinh (PII)',
    country          STRING             COMMENT 'Quoc gia cu tru',
    continent        STRING             COMMENT 'Chau luc',
    birthday         DATE               COMMENT 'Ngay sinh (PII)',
    age              INT                COMMENT 'BR-13: tuoi tinh theo ngay chay Gold',
    age_group        STRING    NOT NULL COMMENT 'BR-13: <25 | 25-34 | 35-44 | 45-54 | 55-64 | 65+ | Unknown',
    customer_segment STRING    NOT NULL COMMENT 'BR-12: REGISTERED_ONLY | ONE_TIME | REPEAT | VIP',
    is_deleted       BOOLEAN   NOT NULL COMMENT 'Co xoa mem tu Silver (giu dong de bao toan FK tu fact)',
    _source_system   STRING    NOT NULL COMMENT 'He thong nguon: oracle | csv',
    _gold_loaded_at  TIMESTAMP NOT NULL COMMENT 'Thoi diem build tang Gold (SCD1)'
) USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.merge.mode' = 'copy-on-write',
    'write.update.mode' = 'copy-on-write',
    'write.delete.mode' = 'copy-on-write'
)

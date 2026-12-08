CREATE TABLE IF NOT EXISTS {table} (
    customer_id        STRING         NOT NULL COMMENT 'PK Surrogate Key (SHA-256 tu _source_system + customer_code)',
    customer_code      INT            NOT NULL COMMENT 'NK ma khach hang tu nguon (customer_key)',
    gender             STRING         NOT NULL COMMENT 'Gioi tinh chuan hoa (BR-14): Male | Female | Unknown',
    name               STRING         NOT NULL COMMENT 'Ho ten day du (TRIM, PII)',
    city               STRING                  COMMENT 'Thanh pho chuan hoa INITCAP(TRIM(city))',
    state_code         STRING                  COMMENT 'Ma bang/tinh UPPER(TRIM()); Napoli NULL -> NA (F05)',
    state              STRING                  COMMENT 'Ten day du bang/tinh (TRIM)',
    zip_code           STRING                  COMMENT 'Ma buu chinh dang chuoi, LPAD so 0 dau theo quoc gia (F04)',
    country            STRING                  COMMENT 'Quoc gia cu tru cua khach hang',
    continent          STRING                  COMMENT 'Chau luc cu tru cua khach hang',
    birthday           DATE                    COMMENT 'Ngay sinh khach hang (PII)',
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

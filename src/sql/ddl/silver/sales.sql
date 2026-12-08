CREATE TABLE IF NOT EXISTS {table} (
    sales_line_id           STRING    NOT NULL COMMENT 'PK Surrogate Key grain 1 dong hang (_source_system, order_number, line_item)',
    order_id                STRING    NOT NULL COMMENT 'Order Key cap don hang (_source_system, order_number)',
    order_number            STRING    NOT NULL COMMENT 'NK so don hang dang chuoi (F12)',
    line_item               INT       NOT NULL COMMENT 'NK so thu tu dong hang trong don (F11)',
    order_date              DATE      NOT NULL COMMENT 'Ngay dat hang - Partition Key months(order_date)',
    delivery_date           DATE               COMMENT 'Ngay giao hang goc tu nguon (NULL voi IN_STORE; >= order_date)',
    effective_delivery_date DATE               COMMENT 'Ngay nhan hang hieu luc (BR-04): IN_STORE=order_date, ONLINE=delivery_date',
    delivery_days           INT                COMMENT 'So ngay giao = DATEDIFF(effective_delivery_date, order_date)',
    delivery_status         STRING    NOT NULL COMMENT 'Trang thai giao hang (BR-04): IN_STORE_PICKUP | DELIVERED | PENDING',
    customer_id             STRING    NOT NULL COMMENT 'FK tro toi silver.customers.customer_id (DQ-05)',
    customer_code           INT       NOT NULL COMMENT 'Ma khach hang goc tu nguon (doi soat)',
    store_id                STRING    NOT NULL COMMENT 'FK tro toi silver.stores.store_id (DQ-05)',
    store_code              INT       NOT NULL COMMENT 'Ma cua hang goc tu nguon (0 = Online)',
    product_id              STRING    NOT NULL COMMENT 'FK tro toi silver.products.product_id (DQ-05)',
    product_code            INT       NOT NULL COMMENT 'Ma san pham goc tu nguon (doi soat)',
    sales_channel           STRING    NOT NULL COMMENT 'Kenh ban (BR-03): ONLINE | IN_STORE',
    quantity                INT       NOT NULL COMMENT 'So luong ban (> 0 theo BR-07/DQ-02)',
    is_deleted              BOOLEAN   NOT NULL COMMENT 'Co xoa mem dong bo tu Bronze (COALESCE ve false)',
    updated_at              TIMESTAMP          COMMENT 'Thoi diem cap nhat ban ghi giao dich tai nguon',
    _ingested_at            TIMESTAMP NOT NULL COMMENT 'Thoi diem nap vao tang Bronze',
    _batch_code             STRING    NOT NULL COMMENT 'Ma lo chay pipeline ke thua tu Bronze',
    _batch_id               STRING    NOT NULL COMMENT 'UUID dinh danh lan chay batch ke thua tu Bronze',
    _source_system          STRING    NOT NULL COMMENT 'He thong nguon: oracle | csv',
    _source_file            STRING             COMMENT 'Ten file nguon (ap dung khi _source_system = csv)',
    _silver_updated_at      TIMESTAMP NOT NULL COMMENT 'Thoi diem chuan hoa va MERGE vao tang Silver'
) USING iceberg
PARTITIONED BY (months(order_date))
TBLPROPERTIES (
    'format-version' = '2'
)

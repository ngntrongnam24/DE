CREATE TABLE IF NOT EXISTS {table} (
    sales_line_id           STRING         NOT NULL COMMENT 'PK grain 1 dong hang = silver.sales.sales_line_id',
    order_id                STRING         NOT NULL COMMENT 'Degenerate dim: ma don hang',
    order_number            STRING         NOT NULL COMMENT 'NK so don hang (dem don: COUNT DISTINCT order_id)',
    line_item               INT            NOT NULL COMMENT 'NK so thu tu dong hang',
    order_date_key          INT            NOT NULL COMMENT 'FK -> dim_date.date_key',
    order_date              DATE           NOT NULL COMMENT 'Ngay dat hang - partition months(order_date)',
    delivery_date_key       INT                     COMMENT 'FK -> dim_date.date_key theo effective_delivery_date',
    delivery_date           DATE                    COMMENT 'Ngay giao goc tu nguon (NULL voi IN_STORE)',
    effective_delivery_date DATE                    COMMENT 'BR-04: IN_STORE = order_date, ONLINE = delivery_date',
    customer_id             STRING         NOT NULL COMMENT 'FK -> dim_customers.customer_id',
    customer_code           INT            NOT NULL COMMENT 'Ma khach hang goc (doi soat)',
    store_id                STRING         NOT NULL COMMENT 'FK -> dim_stores.store_id',
    store_code              INT            NOT NULL COMMENT 'Ma cua hang goc (0 = Online)',
    product_id              STRING         NOT NULL COMMENT 'FK -> dim_products.product_id',
    product_code            INT            NOT NULL COMMENT 'Ma SKU goc (doi soat)',
    sales_channel           STRING         NOT NULL COMMENT 'BR-03: ONLINE | IN_STORE',
    delivery_status         STRING         NOT NULL COMMENT 'BR-04: IN_STORE_PICKUP | DELIVERED | PENDING',
    quantity                INT            NOT NULL COMMENT 'So luong ban',
    unit_price_usd          DECIMAL(18, 2) NOT NULL COMMENT 'BR-05: gia ban chup luc nap dong lan dau, khong ghi de khi UPDATE',
    unit_cost_usd           DECIMAL(18, 2) NOT NULL COMMENT 'BR-05: gia von chup luc nap dong lan dau, khong ghi de khi UPDATE',
    gross_revenue_usd       DECIMAL(18, 2) NOT NULL COMMENT 'quantity * unit_price_usd',
    total_cost_usd          DECIMAL(18, 2) NOT NULL COMMENT 'quantity * unit_cost_usd',
    gross_profit_usd        DECIMAL(18, 2) NOT NULL COMMENT 'gross_revenue_usd - total_cost_usd',
    delivery_days           INT                     COMMENT 'So ngay giao (0 voi IN_STORE)',
    price_snapshot_at       TIMESTAMP      NOT NULL COMMENT 'BR-05: thoi diem chup gia',
    is_deleted              BOOLEAN        NOT NULL COMMENT 'Co xoa mem tu silver.sales; tong hop mac dinh loc FALSE',
    _source_system          STRING         NOT NULL COMMENT 'He thong nguon: oracle | csv',
    _silver_updated_at      TIMESTAMP      NOT NULL COMMENT 'Watermark incremental: thoi diem dong duoc MERGE o Silver',
    _gold_loaded_at         TIMESTAMP      NOT NULL COMMENT 'Thoi diem nap / cap nhat tang Gold'
) USING iceberg
PARTITIONED BY (months(order_date))
TBLPROPERTIES (
    'format-version' = '2',
    'write.merge.mode' = 'copy-on-write',
    'write.update.mode' = 'copy-on-write',
    'write.delete.mode' = 'copy-on-write'
)

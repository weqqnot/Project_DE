CREATE TABLE IF NOT EXISTS {table} (
    customer_id          STRING         NOT NULL COMMENT 'PK = dim_customers.customer_id (1-1)',
    total_orders         INT            NOT NULL COMMENT 'So don hop le (bo dong xoa mem); 0 = chua mua',
    lifetime_revenue_usd DECIMAL(18, 2) NOT NULL COMMENT 'Tong gross_revenue_usd tu fact_sales; 0 = chua mua',
    first_order_date     DATE                    COMMENT 'Ngay dat don dau tien (NULL = chua mua)',
    last_order_date      DATE                    COMMENT 'Ngay dat don gan nhat (NULL = chua mua)',
    customer_segment     STRING         NOT NULL COMMENT 'BR-12: REGISTERED_ONLY | ONE_TIME | REPEAT | VIP',
    _source_system       STRING         NOT NULL COMMENT 'He thong nguon: oracle | csv',
    _gold_loaded_at      TIMESTAMP      NOT NULL COMMENT 'Thoi diem build tang Gold'
) USING iceberg
TBLPROPERTIES (
    'format-version' = '2',
    'write.merge.mode' = 'copy-on-write',
    'write.update.mode' = 'copy-on-write',
    'write.delete.mode' = 'copy-on-write'
)

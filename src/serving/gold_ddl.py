import argparse
from pathlib import Path

from pyspark.sql import SparkSession

from common.config_loader import load_table_configs
from common.logger import get_logger
from common.spark_session import get_spark_session

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "gold_tables.yaml"

logger = get_logger(__name__)

# DDL template các bảng tầng Gold (sheet *_gold); dùng `{table}` để linh hoạt catalog/namespace
GOLD_DDL_TEMPLATES: dict[str, str] = {
    "dim_date": """
CREATE TABLE IF NOT EXISTS {table} (
    date_key       INT     NOT NULL COMMENT 'PK dang YYYYMMDD, vd 20201231',
    full_date      DATE    NOT NULL COMMENT 'Ngay duong lich',
    year           INT     NOT NULL COMMENT 'Nam duong lich',
    quarter        INT     NOT NULL COMMENT 'Quy trong nam (1-4)',
    year_quarter   STRING  NOT NULL COMMENT 'Nhan nam-quy, vd 2020-Q4',
    month          INT     NOT NULL COMMENT 'Thang trong nam (1-12)',
    month_name     STRING  NOT NULL COMMENT 'Ten thang (January-December)',
    year_month     STRING  NOT NULL COMMENT 'Nhan nam-thang yyyy-MM, dung cho trend / rolling',
    week_of_year   INT     NOT NULL COMMENT 'Tuan ISO trong nam (1-53)',
    day_of_month   INT     NOT NULL COMMENT 'Ngay trong thang (1-31)',
    day_of_week    INT     NOT NULL COMMENT 'Thu trong tuan (1=Chu nhat .. 7=Thu bay)',
    day_name       STRING  NOT NULL COMMENT 'Ten thu trong tuan',
    is_weekend     BOOLEAN NOT NULL COMMENT 'TRUE neu Thu bay / Chu nhat',
    is_month_start BOOLEAN NOT NULL COMMENT 'TRUE neu ngay dau thang',
    is_month_end   BOOLEAN NOT NULL COMMENT 'TRUE neu ngay cuoi thang',
    _gold_loaded_at TIMESTAMP NOT NULL COMMENT 'Thoi diem build tang Gold'
) USING iceberg
TBLPROPERTIES ('format-version' = '2')
""",
    "dim_products": """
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
TBLPROPERTIES ('format-version' = '2')
""",
    "dim_stores": """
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
TBLPROPERTIES ('format-version' = '2')
""",
    "dim_customers": """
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
TBLPROPERTIES ('format-version' = '2')
""",
    # merge-on-read: MERGE incremental chi ghi delete file thay vi viet lai ca file du lieu cua thang bi cham
    "fact_sales": """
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
    'write.merge.mode' = 'merge-on-read',
    'write.update.mode' = 'merge-on-read',
    'write.delete.mode' = 'merge-on-read'
)
""",
}


# merge-on-read: MERGE vài dòng chỉ ghi delete file + dòng mới, không viết lại cả file dữ liệu (copy-on-write).
# Đồng bộ mỗi lần ensure (chỉ ALTER khi khác) để áp dụng cả cho bảng đã tạo trước đó.
MERGE_ON_READ = {
    "write.merge.mode": "merge-on-read",
    "write.update.mode": "merge-on-read",
    "write.delete.mode": "merge-on-read",
}
TABLE_PROPERTIES: dict[str, dict[str, str]] = {
    "dim_date": MERGE_ON_READ,
    "dim_products": MERGE_ON_READ,
    "dim_stores": MERGE_ON_READ,
    "dim_customers": MERGE_ON_READ,
    "fact_sales": MERGE_ON_READ,
}


def _sync_properties(spark: SparkSession, full_table: str, props: dict[str, str]) -> None:
    current = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {full_table}").collect()}
    changed = {k: v for k, v in props.items() if current.get(k) != v}
    if changed:
        pairs = ", ".join(f"'{k}' = '{v}'" for k, v in changed.items())
        spark.sql(f"ALTER TABLE {full_table} SET TBLPROPERTIES ({pairs})")
        logger.info(f"Cập nhật TBLPROPERTIES {full_table}: {changed}")


def get_gold_ddl(table_name: str, catalog: str = "lakehouse", namespace: str = "gold") -> str:
    if table_name not in GOLD_DDL_TEMPLATES:
        raise KeyError(f"Chưa định nghĩa DDL cho bảng Gold '{table_name}'")
    return GOLD_DDL_TEMPLATES[table_name].format(table=f"{catalog}.{namespace}.{table_name}").strip()


def ensure_gold_table(spark: SparkSession, table_name: str, catalog: str = "lakehouse", namespace: str = "gold") -> str:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
    spark.sql(get_gold_ddl(table_name, catalog=catalog, namespace=namespace))
    full_table = f"{catalog}.{namespace}.{table_name}"
    _sync_properties(spark, full_table, TABLE_PROPERTIES.get(table_name, {}))
    logger.info(f"Bảng Gold {full_table} có tồn tại")
    return full_table


def init_all_from_config(spark: SparkSession, config_path: str | Path = DEFAULT_CONFIG_PATH) -> None:
    # Khởi tạo toàn bộ bảng Gold đang bật trong gold_tables.yaml
    for cfg in load_table_configs(config_path):
        ensure_gold_table(spark, cfg["name"], catalog=cfg["catalog"], namespace=cfg["target_space"])


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Khởi tạo DDL các bảng Iceberg tầng Gold")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session(app_name="gold_ddl_init")
    try:
        init_all_from_config(spark, args.config)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

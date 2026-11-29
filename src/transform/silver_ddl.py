import argparse
from pathlib import Path

from pyspark.sql import SparkSession

from common.config_loader import load_table_configs
from common.logger import get_logger
from common.spark_session import get_spark_session

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "silver_tables.yaml"

logger = get_logger(__name__)

# DDL template của 4 bảng tầng Silver; dùng `{table}` để linh hoạt catalog/namespace
SILVER_DDL_TEMPLATES: dict[str, str] = {
    "customers": """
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
    birthday           DATE                    COMMENT 'Ngay sinh khach hang (PII, DQ-06: <= current_date())',
    is_deleted         BOOLEAN        NOT NULL COMMENT 'Co xoa mem dong bo tu Bronze (COALESCE ve false)',
    updated_at         TIMESTAMP               COMMENT 'Thoi diem cap nhat ban ghi tai nguon (watermark MERGE)',
    _ingested_at       TIMESTAMP      NOT NULL COMMENT 'Thoi diem nap vao tang Bronze',
    _batch_code        STRING         NOT NULL COMMENT 'Ma lo chay pipeline ke thua tu Bronze',
    _batch_id          STRING         NOT NULL COMMENT 'UUID dinh danh lan chay batch ke thua tu Bronze',
    _source_system     STRING         NOT NULL COMMENT 'He thong nguon: oracle | csv',
    _source_file       STRING                  COMMENT 'Ten file nguon (ap dung khi _source_system = csv)',
    _silver_updated_at TIMESTAMP      NOT NULL COMMENT 'Thoi diem chuan hoa va MERGE vao tang Silver'
) USING iceberg
TBLPROPERTIES (
    'format-version' = '2'
)
""",
    "stores": """
CREATE TABLE IF NOT EXISTS {table} (
    store_id           STRING         NOT NULL COMMENT 'PK Surrogate Key (store_code = 0 map chung 1 ID cho moi nguon)',
    store_code         INT            NOT NULL COMMENT 'NK ma cua hang tu nguon (0 = kenh Online)',
    store_name         STRING         NOT NULL COMMENT 'Ten cua hang chuan hoa (Online Store hoac state - country)',
    store_type         STRING         NOT NULL COMMENT 'Loai cua hang (BR-03): ONLINE | IN_STORE',
    country            STRING         NOT NULL COMMENT 'Quoc gia dat cua hang (Online voi store_code = 0)',
    state              STRING         NOT NULL COMMENT 'Bang/tinh dat cua hang',
    square_meters      DECIMAL(10, 2) NOT NULL COMMENT 'Dien tich mat bang m2 (Online = 0.00; IN_STORE > 0)',
    store_size_tier    STRING         NOT NULL COMMENT 'Phan hang dien tich (BR-09/10): ONLINE | SMALL | MEDIUM | LARGE',
    open_date          DATE                    COMMENT 'Ngay khai truong (DQ-06: <= current_date())',
    is_deleted         BOOLEAN        NOT NULL COMMENT 'Co xoa mem dong bo tu Bronze (COALESCE ve false)',
    updated_at         TIMESTAMP               COMMENT 'Thoi diem cap nhat ban ghi tai nguon (watermark MERGE)',
    _ingested_at       TIMESTAMP      NOT NULL COMMENT 'Thoi diem nap vao tang Bronze',
    _batch_code        STRING         NOT NULL COMMENT 'Ma lo chay pipeline ke thua tu Bronze',
    _batch_id          STRING         NOT NULL COMMENT 'UUID dinh danh lan chay batch ke thua tu Bronze',
    _source_system     STRING         NOT NULL COMMENT 'He thong nguon: oracle | csv',
    _source_file       STRING                  COMMENT 'Ten file nguon (ap dung khi _source_system = csv)',
    _silver_updated_at TIMESTAMP      NOT NULL COMMENT 'Thoi diem chuan hoa va MERGE vao tang Silver'
) USING iceberg
TBLPROPERTIES (
    'format-version' = '2'
)
""",
    "products": """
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
    _silver_updated_at TIMESTAMP      NOT NULL COMMENT 'Thoi diem chuan hoa va MERGE vao tang Silver'
) USING iceberg
TBLPROPERTIES (
    'format-version' = '2'
)
""",
    "sales": """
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
    quantity                INT       NOT NULL COMMENT 'So luong ban (> 0 theo BR-07/DQ-03)',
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
""",
}

# DDL dùng chung cho các bảng Quarantine (customers_rejects, stores_rejects, products_rejects, sales_rejects)
QUARANTINE_DDL_TEMPLATE = """
CREATE TABLE IF NOT EXISTS {table} (
    source_table    STRING    NOT NULL COMMENT 'Bang Bronze nguon phat sinh loi',
    _source_system  STRING    NOT NULL COMMENT 'He thong nguon: oracle | csv',
    _source_file    STRING             COMMENT 'Ten file nguon (neu _source_system = csv)',
    natural_key     STRING             COMMENT 'Gia tri khoa tu nhien cua ban ghi bi loai',
    dq_rule_ids     STRING    NOT NULL COMMENT 'Danh sach ma rule DQ vi pham, vd DQ-03,DQ-05',
    error_reasons   STRING    NOT NULL COMMENT 'Mo ta chi tiet ly do vi pham',
    raw_payload     STRING    NOT NULL COMMENT 'Toan bo ban ghi goc dang JSON de dieu tra / xu ly lai',
    _ingested_at    TIMESTAMP          COMMENT 'Thoi diem ban ghi duoc nap vao Bronze',
    _batch_code     STRING    NOT NULL COMMENT 'Ma lo chay pipeline',
    _batch_id       STRING    NOT NULL COMMENT 'UUID dinh danh lan chay batch',
    _quarantined_at TIMESTAMP NOT NULL COMMENT 'Thoi diem ban ghi bi dua vao Quarantine'
) USING iceberg
PARTITIONED BY (days(_quarantined_at))
TBLPROPERTIES (
    'format-version' = '2'
)
"""


def get_silver_ddl(table_name: str, catalog: str = "lakehouse", namespace: str = "silver") -> str:
    if table_name not in SILVER_DDL_TEMPLATES:
        raise KeyError(f"Chưa định nghĩa DDL cho bảng Silver '{table_name}'")
    full_table = f"{catalog}.{namespace}.{table_name}"
    return SILVER_DDL_TEMPLATES[table_name].format(table=full_table).strip()


def get_quarantine_ddl(table_name: str, catalog: str = "lakehouse", namespace: str = "quarantine") -> str:
    full_table = f"{catalog}.{namespace}.{table_name}"
    return QUARANTINE_DDL_TEMPLATE.format(table=full_table).strip()


def ensure_silver_table(spark: SparkSession, table_name: str, catalog: str = "lakehouse", namespace: str = "silver") -> str:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
    spark.sql(get_silver_ddl(table_name, catalog=catalog, namespace=namespace))
    full_table = f"{catalog}.{namespace}.{table_name}"
    logger.info(f"Bảng Silver {full_table} có tồn tại")
    return full_table


def ensure_quarantine_table(spark: SparkSession, table_name: str, catalog: str = "lakehouse", namespace: str = "quarantine") -> str:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace}")
    spark.sql(get_quarantine_ddl(table_name, catalog=catalog, namespace=namespace))
    full_table = f"{catalog}.{namespace}.{table_name}"
    logger.info(f"Bảng Quarantine {full_table} có tồn tại")
    return full_table


def init_all_from_config(spark: SparkSession, config_path: str | Path = DEFAULT_CONFIG_PATH) -> None:
    #Khởi tạo toàn bộ bảng Silver và Quarantine đang bật trong silver_tables.yaml
    table_configs = load_table_configs(config_path)
    for cfg in table_configs:
        catalog = cfg.get("catalog", "lakehouse")
        target_ns = cfg.get("target_space") or cfg.get("target_namespace", "silver")
        quarantine_ns = cfg.get("quarantine_space") or cfg.get("quarantine_namespace", "quarantine")

        ensure_silver_table(spark, cfg["name"], catalog=catalog, namespace=target_ns)
        if cfg.get("quarantine_table"):
            ensure_quarantine_table(spark, cfg["quarantine_table"], catalog=catalog, namespace=quarantine_ns)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Khởi tạo DDL các bảng Iceberg tầng Silver & Quarantine")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session(app_name="silver_ddl_init")
    try:
        init_all_from_config(spark, args.config)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()


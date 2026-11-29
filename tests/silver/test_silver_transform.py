"""Unit test tầng Silver: dedup, transform (chuẩn hóa / business rule) và tách DQ cho từng bảng.

Không MERGE, không ghi Silver: chỉ chạy transform() + split_by_rules() trên DataFrame dựng sẵn.
Riêng sales cần tra FK nên tạo 3 bảng master tối giản (chỉ cột *_id) trong catalog test.
"""

from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from common.config_loader import load_table_configs
from common.dq import split_by_rules, tag_raw
from transform.silver_runner import DEFAULT_CONFIG_PATH
from transform.tables.customers import CustomersSilver
from transform.tables.products import ProductsSilver
from transform.tables.sales import SalesSilver
from transform.tables.stores import StoresSilver

from conftest import CATALOG

TS = "2026-11-01T00:00:00"


def silver_cfg(name: str, **overrides) -> dict:
    """Lấy cấu hình thật trong silver_tables.yaml, chỉ đổi catalog sang catalog test."""
    cfg = next(c for c in load_table_configs(DEFAULT_CONFIG_PATH) if c["name"] == name)
    return {**cfg, "catalog": CATALOG, **overrides}


def run_silver_logic(job, bronze):
    """Lặp lại đúng chuỗi bước trong BaseSilver.run(), dừng trước khi ghi: tag_raw -> dedup -> transform -> DQ."""
    df = job.transform(job.dedup(tag_raw(bronze, job.cfg["natural_keys"], "test_source")))
    valid, rejects = split_by_rules(df, job.rules)
    return valid, rejects


def by_key(rows, key):
    return {r[key]: r for r in rows}


def rejected_rules(rejects, key_field):
    """{giá trị natural key: dq_rule_ids} của các dòng bị loại."""
    rows = rejects.select(F.get_json_object("natural_key", f"$.{key_field}").alias("k"), "dq_rule_ids").collect()
    return {r["k"]: r["dq_rule_ids"] for r in rows}


# ---------------------------------------------------------------------------
# 1. Dedup: Bronze append-only -> chỉ giữ bản mới nhất cho mỗi (nguồn, khóa tự nhiên)
# ---------------------------------------------------------------------------
def test_dedup_keeps_latest_version_per_source_and_key(spark, bronze_df):
    oracle = bronze_df("customers", [
        {"customer_key": 1, "name": "Old", "updated_at": "2026-10-01T00:00:00"},
        {"customer_key": 1, "name": "New", "updated_at": "2026-10-05T00:00:00"},
    ], "oracle", TS)
    csv = bronze_df("customers", [{"customer_key": 1, "name": "Csv", "updated_at": "2026-10-01T00:00:00"}], "csv", TS)

    out = CustomersSilver(spark, silver_cfg("customers")).dedup(oracle.unionByName(csv)).collect()

    assert sorted((r["_source_system"], r["name"]) for r in out) == [("csv", "Csv"), ("oracle", "New")]


# ---------------------------------------------------------------------------
# 2. Customers: BR-14 gender, F04 zip, F05 Napoli, F07 city, surrogate key theo nguồn, DQ-01, F03 (WARN)
# ---------------------------------------------------------------------------
def test_customers_normalization_and_dq(spark, bronze_df):
    bronze = bronze_df("customers", [
        {"customer_key": 1, "gender": "male", "name": " An ", "city": "AMSTERDAM", "country": "Netherlands"},
        {"customer_key": 2, "gender": None, "name": "Binh", "country": "United States", "zip_code": "8052"},
        {"customer_key": 3, "gender": "X", "name": "Chi", "state": "Napoli", "state_code": None, "country": "Italy"},
        {"customer_key": 4, "gender": "Female", "name": "D�sseldorf Guy"},   # F03 -> chỉ WARN
        {"customer_key": 5, "gender": "Female", "name": "   "},                    # DQ-01 name rỗng
    ], "oracle", TS)

    valid, rejects = run_silver_logic(CustomersSilver(spark, silver_cfg("customers")), bronze)
    rows = by_key(valid.collect(), "customer_code")

    assert set(rows) == {1, 2, 3, 4}                       # F03 không loại dòng
    assert rows[1]["gender"] == "Male" and rows[1]["name"] == "An" and rows[1]["city"] == "Amsterdam"
    assert rows[2]["gender"] == "Unknown" and rows[2]["zip_code"] == "08052"
    assert rows[3]["gender"] == "Unknown" and rows[3]["state_code"] == "NA"
    assert rejected_rules(rejects, "customer_key") == {"5": "DQ-01"}

    # Surrogate key xác định (deterministic) và khác nhau giữa 2 nguồn cùng customer_key
    expected = spark.sql("SELECT sha2('oracle|1', 256) AS v").first()["v"]
    assert rows[1]["customer_id"] == expected
    csv_valid, _ = run_silver_logic(
        CustomersSilver(spark, silver_cfg("customers")),
        bronze_df("customers", [{"customer_key": 1, "name": "An"}], "csv", TS),
    )
    assert csv_valid.first()["customer_id"] != expected


# ---------------------------------------------------------------------------
# 3. Stores: store Online của 2 nguồn gộp 1 store_id (BR-03), square_meters/tier (BR-09/10), DQ-06
# ---------------------------------------------------------------------------
def test_stores_online_merge_and_size_tier(spark, bronze_df):
    oracle = bronze_df("stores", [
        {"store_key": 0, "country": "Online", "state": "Online", "square_meters": None, "updated_at": "2026-10-01T00:00:00"},
        {"store_key": 1, "country": "Germany", "state": "Bavaria", "square_meters": 499.99},
        {"store_key": 2, "country": "Germany", "state": "Berlin", "square_meters": 500},
        {"store_key": 3, "country": "France", "state": "Paris", "square_meters": 1500},
        {"store_key": 4, "country": "France", "state": "Lyon", "square_meters": None},   # IN_STORE thiếu m2
    ], "oracle", TS)
    csv = bronze_df("stores", [
        {"store_key": 0, "country": "Online", "state": "Online", "square_meters": 0, "updated_at": "2026-10-09T00:00:00"},
    ], "csv", TS)

    valid, rejects = run_silver_logic(StoresSilver(spark, silver_cfg("stores")), oracle.unionByName(csv))
    rows = valid.collect()

    online = [r for r in rows if r["store_code"] == 0]
    assert len(online) == 1                                 # 2 nguồn -> 1 dòng, tránh MERGE lỗi
    assert online[0]["_source_system"] == "csv"             # giữ bản updated_at mới nhất
    assert (online[0]["store_type"], online[0]["store_size_tier"], online[0]["square_meters"]) == (
        "ONLINE", "ONLINE", Decimal("0.00"))

    tiers = {r["store_code"]: r["store_size_tier"] for r in rows if r["store_code"] != 0}
    assert tiers == {1: "SMALL", 2: "MEDIUM", 3: "LARGE"}
    assert rejected_rules(rejects, "store_key") == {"4": "DQ-06"}


# ---------------------------------------------------------------------------
# 4. Products: margin, price_tier BR-11 tại biên 50 / 500, DQ-06 giá vốn > giá bán, giá <= 0
# ---------------------------------------------------------------------------
def test_products_margin_price_tier_and_dq(spark, bronze_df):
    base = {"product_name": "P", "subcategory_key": 1, "subcategory": "S", "category_key": 1, "category": "C"}
    bronze = bronze_df("products", [
        {**base, "product_key": 1, "unit_cost_usd": 20, "unit_price_usd": 49.99},
        {**base, "product_key": 2, "unit_cost_usd": 20, "unit_price_usd": 50},
        {**base, "product_key": 3, "unit_cost_usd": 200, "unit_price_usd": 500},
        {**base, "product_key": 4, "unit_cost_usd": 60, "unit_price_usd": 50},     # cost > price
        {**base, "product_key": 5, "unit_cost_usd": 0, "unit_price_usd": 0},       # price <= 0
    ], "oracle", TS)

    valid, rejects = run_silver_logic(ProductsSilver(spark, silver_cfg("products")), bronze)
    rows = by_key(valid.collect(), "product_code")

    assert {k: r["price_tier"] for k, r in rows.items()} == {1: "BUDGET", 2: "MID_RANGE", 3: "PREMIUM"}
    assert rows[1]["unit_margin_usd"] == Decimal("29.99")
    assert rows[1]["margin_pct"] == Decimal("0.5999")
    assert rejected_rules(rejects, "product_key") == {"4": "DQ-06", "5": "DQ-06"}


# ---------------------------------------------------------------------------
# 5. Sales: BR-03/BR-04 kênh & giao hàng, DQ-03/04/05/09, 1 dòng vi phạm nhiều luật
# ---------------------------------------------------------------------------
@pytest.fixture
def sales_masters(spark):
    """3 bảng master tối giản: customer 1, store 0 (Online) + 5, product 10 — đều thuộc nguồn oracle."""
    ns = f"{CATALOG}.unit_silver"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
    for table, col, ids in [
        ("customers", "customer_id", ["sha2('oracle|1', 256)"]),
        ("stores", "store_id", ["sha2('ONLINE', 256)", "sha2('oracle|5', 256)"]),
        ("products", "product_id", ["sha2('oracle|10', 256)"]),
    ]:
        spark.sql(f"CREATE OR REPLACE TABLE {ns}.{table} ({col} STRING) USING iceberg")
        spark.sql(f"INSERT INTO {ns}.{table} VALUES " + ", ".join(f"({i})" for i in ids))
    return "unit_silver"


def test_sales_business_rules_and_dq(spark, bronze_df, sales_masters):
    line = {"line_item": 1, "order_date": "2021-01-01", "customer_key": 1, "store_key": 5, "product_key": 10, "quantity": 2}
    bronze = bronze_df("sales", [
        {**line, "order_number": "100"},                                                   # IN_STORE hợp lệ
        {**line, "order_number": "101", "store_key": 0, "delivery_date": "2021-01-05"},    # ONLINE đã giao
        {**line, "order_number": "102", "store_key": 0},                                   # ONLINE chưa giao
        {**line, "order_number": "103", "customer_key": 999},                              # DQ-05 mồ côi FK
        {**line, "order_number": "104", "quantity": 0},                                    # DQ-03
        {**line, "order_number": "105", "store_key": 0, "delivery_date": "2020-12-30"},    # DQ-04
        {**line, "order_number": "106", "line_item": 1},                                   # DQ-09: 2 dòng
        {**line, "order_number": "106", "line_item": 2, "order_date": "2021-01-02"},       #   lệch ngày đặt
        {**line, "order_number": "107", "quantity": -1, "customer_key": 999},              # DQ-03 + DQ-05
    ], "oracle", TS)

    job = SalesSilver(spark, silver_cfg("sales", target_space=sales_masters))
    valid, rejects = run_silver_logic(job, bronze)
    rows = by_key(valid.collect(), "order_number")

    assert set(rows) == {"100", "101", "102"}
    assert all(r["customer_id"] and r["store_id"] and r["product_id"] for r in rows.values())

    in_store, delivered, pending = rows["100"], rows["101"], rows["102"]
    assert (in_store["sales_channel"], in_store["delivery_status"], in_store["delivery_days"]) == ("IN_STORE", "IN_STORE_PICKUP", 0)
    assert str(in_store["effective_delivery_date"]) == "2021-01-01"
    assert (delivered["sales_channel"], delivered["delivery_status"], delivered["delivery_days"]) == ("ONLINE", "DELIVERED", 4)
    assert (pending["delivery_status"], pending["delivery_days"]) == ("PENDING", None)

    assert rejected_rules(rejects, "order_number") == {
        "103": "DQ-05", "104": "DQ-03", "105": "DQ-04", "106": "DQ-09", "107": "DQ-03,DQ-05",
    }
    assert rejects.filter(F.get_json_object("natural_key", "$.order_number") == "106").count() == 2
    # Quarantine giữ nguyên bản ghi Bronze gốc để điều tra / xử lý lại
    raw = rejects.filter(F.get_json_object("natural_key", "$.order_number") == "103").first()["raw_payload"]
    assert '"customer_key":999' in raw

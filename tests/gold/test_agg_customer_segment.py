"""Integration test cho gold.agg_customer_segment (phân khúc VIP với tập nhỏ và đồng hạng)."""

import pytest

from common.config_loader import load_table_configs
from common.ddl import ensure_table
from common.run_audit import TableRunRecord
from serving.gold_runner import CONFIG_PATH
from serving.tables.agg_customer_segment import AggCustomerSegment
from testkit import CATALOG, append_rows

pytestmark = pytest.mark.integration

SILVER_NS = "silver"
GOLD_NS = "gold"
CUSTOMERS_T = f"{CATALOG}.{SILVER_NS}.customers"
FACT_SALES_T = f"{CATALOG}.{GOLD_NS}.fact_sales"

CUST_DEFAULTS = {
    "gender": "Male",
    "is_deleted": False,
    "_ingested_at": "2026-12-01T00:00:00",
    "_batch_code": "b1",
    "_batch_id": "u1",
    "_silver_updated_at": "2026-12-01T00:00:00",
    "valid_from": "2026-12-01T00:00:00",
    "valid_to": None,
    "is_current": True,
}

SALE_DEFAULTS = {
    "line_item": 1,
    "order_date_key": 20261201,
    "order_date": "2026-12-01",
    "delivery_date_key": 20261201,
    "delivery_date": "2026-12-01",
    "effective_delivery_date": "2026-12-01",
    "store_id": "S1",
    "store_code": 1,
    "product_id": "P1",
    "product_code": 1,
    "sales_channel": "IN_STORE",
    "delivery_status": "IN_STORE_PICKUP",
    "quantity": 1,
    "unit_cost_usd": 10.0,
    "total_cost_usd": 10.0,
    "delivery_days": 0,
    "price_snapshot_at": "2026-12-01T00:00:00",
    "is_deleted": False,
    "_silver_updated_at": "2026-12-01T00:00:00",
    "_gold_loaded_at": "2026-12-01T00:00:00",
}


def _job(spark) -> AggCustomerSegment:
    cfg = next(c for c in load_table_configs(CONFIG_PATH) if c["name"] == "agg_customer_segment")
    return AggCustomerSegment(spark, {**cfg, "catalog": CATALOG})


@pytest.fixture
def tables(spark):
    ensure_table(spark, "silver", "customers", CATALOG, SILVER_NS)
    ensure_table(spark, "gold", "fact_sales", CATALOG, GOLD_NS)
    spark.sql(f"DELETE FROM {CUSTOMERS_T}")
    spark.sql(f"DELETE FROM {FACT_SALES_T}")


def _seed_customers(spark, tmp_path, count: int, source: str = "oracle"):
    rows = [
        {"customer_id": f"{source}_C{i}", "customer_code": i, "name": f"Cust {i}", "_source_system": source}
        for i in range(1, count + 1)
    ]
    append_rows(spark, tmp_path, CUSTOMERS_T, rows, CUST_DEFAULTS)


def _seed_sales(spark, tmp_path, orders: list[tuple[int, int, float]], source: str = "oracle", is_deleted: bool = False):
    """orders: list[(customer_code, order_seq, revenue)]"""
    rows = [
        {
            "sales_line_id": f"{source}_L_{c}_{o}_{int(is_deleted)}",
            "order_id": f"{source}_O_{c}_{o}",
            "order_number": f"ORD-{c}-{o}",
            "customer_id": f"{source}_C{c}",
            "customer_code": c,
            "unit_price_usd": rev,
            "gross_revenue_usd": rev,
            "gross_profit_usd": rev - 10.0,
            "is_deleted": is_deleted,
            "_source_system": source,
        }
        for c, o, rev in orders
    ]
    append_rows(spark, tmp_path, FACT_SALES_T, rows, SALE_DEFAULTS)


def _segments(spark) -> dict[str, str]:
    rec = TableRunRecord(f"{CATALOG}.{GOLD_NS}.agg_customer_segment", "iceberg", "silver.customers, gold.fact_sales", "upsert")
    df = _job(spark).build(rec)
    return {r["customer_id"]: r["customer_segment"] for r in df.collect()}


def test_empty_fact_sales_marks_all_registered_only(spark, tmp_path, tables):
    _seed_customers(spark, tmp_path, 3, "csv")
    assert _segments(spark) == {
        "csv_C1": "REGISTERED_ONLY",
        "csv_C2": "REGISTERED_ONLY",
        "csv_C3": "REGISTERED_ONLY",
    }


def test_small_buyer_pool_does_not_misclassify_vip(spark, tmp_path, tables):
    # 1 khách mua duy nhất và 1 nguồn có 4 khách mua (< 10 khách với vip_top_pct = 0.10) -> không ai là VIP
    _seed_customers(spark, tmp_path, 1, "csv")
    _seed_sales(spark, tmp_path, [(1, 1, 50.0)], "csv")

    _seed_customers(spark, tmp_path, 4, "oracle")
    _seed_sales(spark, tmp_path, [
        (1, 1, 5000.0), (1, 2, 100.0),  # 2 đơn -> REPEAT
        (2, 1, 300.0),                   # 1 đơn -> ONE_TIME
        (3, 1, 200.0),                   # 1 đơn -> ONE_TIME
    ], "oracle")

    seg = _segments(spark)
    assert seg["csv_C1"] == "ONE_TIME"
    assert seg["oracle_C1"] == "REPEAT"
    assert seg["oracle_C2"] == "ONE_TIME"
    assert seg["oracle_C3"] == "ONE_TIME"
    assert seg["oracle_C4"] == "REGISTERED_ONLY"


def test_ten_buyers_top_ten_percent_is_vip(spark, tmp_path, tables):
    _seed_customers(spark, tmp_path, 11, "oracle")
    # 10 khách đã mua doanh thu khác nhau; khách 11 chưa mua; khách 2 có thêm đơn đã xoá mềm
    orders = [(i, 1, float(i * 100)) for i in range(1, 11)]
    orders.append((9, 2, 50.0))  # khách 9: 2 đơn, doanh thu 950 (đứng thứ 2 -> REPEAT)
    _seed_sales(spark, tmp_path, orders, "oracle")
    _seed_sales(spark, tmp_path, [(2, 99, 99999.0)], "oracle", is_deleted=True)

    seg = _segments(spark)
    assert seg["oracle_C10"] == "VIP"          # 1/10 = 0.10 <= 0.10
    assert seg["oracle_C9"] == "REPEAT"        # 2/10 = 0.20 > 0.10, 2 đơn
    assert seg["oracle_C2"] == "ONE_TIME"      # đơn 99999 bị is_deleted -> bỏ qua
    assert seg["oracle_C11"] == "REGISTERED_ONLY"


def test_tied_top_revenues_do_not_exceed_vip_pct(spark, tmp_path, tables):
    # 10 khách đều mua cùng doanh thu 100 -> cume_dist = 1.0 -> không ai lên VIP
    _seed_customers(spark, tmp_path, 10, "oracle")
    _seed_sales(spark, tmp_path, [(i, 1, 100.0) for i in range(1, 11)], "oracle")
    seg = _segments(spark)
    assert all(s == "ONE_TIME" for s in seg.values())

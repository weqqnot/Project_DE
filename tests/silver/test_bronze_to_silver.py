"""Integration test Bronze -> Silver: chạy đúng BaseSilver.run() của 4 bảng trên Iceberg (InMemoryCatalog).

Kịch bản 3 vòng trên cùng 1 bộ namespace riêng (it_bronze / it_silver / it_quarantine):
  Vòng 1  nạp lần đầu 2 nguồn oracle + csv -> kiểm tra MERGE, quarantine, FK, audit record.
  Vòng 2  chạy lại khi Bronze không có gì mới -> SKIPPED, không ghi trùng (kể cả quarantine).
  Vòng 3  Bronze có batch mới -> update theo updated_at, bỏ qua bản cũ hơn, đồng bộ soft delete.
"""

import pytest
from pyspark.sql import functions as F

from common.config_loader import load_table_configs
from common.dq_audit import FAIL, PASS, WARN, DqAuditLogger
from common.run_audit import RunAuditLogger, RunContext
from transform.silver_runner import DEFAULT_CONFIG_PATH, JOBS

from testkit import CATALOG, build_bronze_df

pytestmark = pytest.mark.integration

BRONZE, SILVER, QUARANTINE = "it_bronze", "it_silver", "it_quarantine"
ROUND1, ROUND3 = "2026-11-01T00:00:00", "2026-11-02T00:00:00"
OLD, NEW = "2026-10-01T00:00:00", "2026-11-01T12:00:00"


def silver(table):
    return f"{CATALOG}.{SILVER}.{table}"


def rejects(table):
    return f"{CATALOG}.{QUARANTINE}.{table}_rejects"


class Pipeline:
    def __init__(self, spark, bronze_df):
        self.spark = spark
        self.bronze_df = bronze_df
        self.cfgs = [
            {**c, "catalog": CATALOG, "source_space": BRONZE, "target_space": SILVER, "quarantine_space": QUARANTINE}
            for c in load_table_configs(DEFAULT_CONFIG_PATH)
        ]
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{BRONZE}")

    def load_bronze(self, table, entity, rows, source_system, ingested_at, batch, first=False):
        df = self.bronze_df(entity, rows, source_system, ingested_at, batch)
        writer = df.writeTo(f"{CATALOG}.{BRONZE}.{table}")
        writer.createOrReplace() if first else writer.append()

    def run(self, batch_code):
        """Chạy 4 bảng theo thứ tự trong silver_tables.yaml (master trước, sales sau) như silver_runner."""
        ctx = RunContext(batch_id=f"uuid-{batch_code}", batch_code=batch_code, job_name="silver_test")
        run_log, self.dq = RunAuditLogger(ctx), DqAuditLogger(ctx, CATALOG)
        for cfg in self.cfgs:
            JOBS[cfg["name"]](self.spark, cfg).run(run_log, self.dq)
        return {r.target_table.rsplit(".", 1)[-1]: r for r in run_log.records}

    def dq_checks(self):
        """{(bảng, check_name): DqCheck} của lần run gần nhất."""
        return {(c.table_name.rsplit(".", 1)[-1], c.check_name): c for c in self.dq.records}

    def count(self, table):
        return self.spark.table(table).count()


@pytest.fixture(scope="module")
def pipeline(spark, tmp_path_factory):
    tmp = tmp_path_factory.mktemp("bronze")
    p = Pipeline(spark, lambda *args: build_bronze_df(spark, tmp, *args))
    product = {"subcategory_key": 1, "subcategory": "Laptops", "category_key": 1, "category": "Computers",
               "updated_at": OLD}
    sale = {"line_item": 1, "order_date": "2026-10-10", "quantity": 2, "updated_at": OLD}

    p.load_bronze("customers_db", "customers", [
        {"customer_key": 1, "gender": "Male", "name": "An", "city": "hanoi", "updated_at": OLD},
        {"customer_key": 1, "gender": "Male", "name": "An", "city": "old city", "updated_at": "2026-09-01T00:00:00"},  # DQ-02
        {"customer_key": 2, "gender": "Female", "name": "Binh", "city": "hue", "updated_at": OLD},
        {"customer_key": 3, "gender": "Male", "name": None, "updated_at": OLD},                 # DQ-01
    ], "oracle", ROUND1, "b1", first=True)
    p.load_bronze("customers_csv", "customers", [
        {"customer_key": 1, "gender": "Female", "name": "Chi", "city": "da nang", "updated_at": OLD},  # trùng key oracle
    ], "csv", ROUND1, "b1", first=True)
    p.load_bronze("stores_db", "stores", [
        {"store_key": 0, "country": "Online", "state": "Online", "open_date": "2010-01-01", "updated_at": OLD},
        {"store_key": 5, "country": "Vietnam", "state": "Hanoi", "square_meters": 800, "updated_at": OLD},
    ], "oracle", ROUND1, "b1", first=True)
    p.load_bronze("stores_csv", "stores", [
        {"store_key": 0, "country": "Online", "state": "Online", "square_meters": 0, "updated_at": OLD},
    ], "csv", ROUND1, "b1", first=True)
    p.load_bronze("products_db", "products", [
        {**product, "product_key": 10, "product_name": "Laptop", "unit_cost_usd": 300, "unit_price_usd": 600},
        {**product, "product_key": 11, "product_name": "Bad", "unit_cost_usd": 700, "unit_price_usd": 600},  # DQ-06
    ], "oracle", ROUND1, "b1", first=True)
    p.load_bronze("products_csv", "products", [
        {**product, "product_key": 10, "product_name": "Laptop csv", "unit_cost_usd": 100, "unit_price_usd": 200},
    ], "csv", ROUND1, "b1", first=True)
    p.load_bronze("sales_db", "sales", [
        {**sale, "order_number": "100", "customer_key": 1, "store_key": 5, "product_key": 10},
        {**sale, "order_number": "101", "customer_key": 2, "store_key": 0, "product_key": 10,
         "delivery_date": "2026-10-14"},
        {**sale, "order_number": "102", "customer_key": 1, "store_key": 5, "product_key": 11},  # FK tới SP bị loại
        {**sale, "order_number": "103", "customer_key": 1, "store_key": 5, "product_key": 10, "quantity": 0},
    ], "oracle", ROUND1, "b1", first=True)
    p.load_bronze("sales_csv", "sales", [
        {**sale, "order_number": "100", "customer_key": 1, "store_key": 0, "product_key": 10},  # trùng NK oracle
    ], "csv", ROUND1, "b1", first=True)

    p.round1 = p.run("round1")
    p.round1_dq = p.dq_checks()
    return p


def test_round1_initial_load(pipeline):
    p, spark = pipeline, pipeline.spark

    assert {t: r.status for t, r in p.round1.items()} == {
        "customers": "SUCCESS", "stores": "SUCCESS", "products": "SUCCESS", "sales": "SUCCESS"}
    assert (p.round1["sales"].rows_read, p.round1["sales"].rows_written) == (5, 3)
    assert all(r.snapshot_id is not None for r in p.round1.values())

    # customers: cùng customer_key 1 ở 2 nguồn -> 2 surrogate key khác nhau; dòng thiếu name vào quarantine
    assert p.count(silver("customers")) == 3
    assert spark.table(silver("customers")).select("customer_id").distinct().count() == 3
    assert [r["dq_rule_ids"] for r in spark.table(rejects("customers")).collect()] == ["DQ-01"]

    # stores: Online của 2 nguồn chỉ còn 1 dòng
    assert spark.table(silver("stores")).filter("store_code = 0").count() == 1
    assert p.count(silver("stores")) == 2

    # products: SP giá vốn > giá bán bị loại
    assert p.count(silver("products")) == 2 and p.count(rejects("products")) == 1

    # sales: 3 dòng hợp lệ (2 oracle + 1 csv cùng order_number '100' nhưng khác sales_line_id)
    sales = spark.table(silver("sales"))
    assert sales.count() == 3
    assert sales.select("sales_line_id").distinct().count() == 3
    assert sales.filter("customer_id IS NULL OR store_id IS NULL OR product_id IS NULL").count() == 0
    online = sales.filter("order_number = '101'").first()
    assert (online["delivery_status"], online["delivery_days"]) == ("DELIVERED", 4)

    rej = {r["k"]: r["dq_rule_ids"] for r in spark.table(rejects("sales"))
           .select(F.get_json_object("natural_key", "$.order_number").alias("k"), "dq_rule_ids").collect()}
    assert rej == {"102": "DQ-05", "103": "DQ-03"}


def test_round1_dq_duplicate_and_completeness(pipeline):
    dq = pipeline.round1_dq
    assert not [k for k, c in dq.items() if c.status == FAIL]

    # DQ-02: customer_key 1 có 2 phiên bản trong batch -> dedup loại 1 dòng, chỉ cảnh báo
    dup = dq[("customers", "duplicate_in_batch")]
    assert (dup.status, dup.rows_failed, dup.rows_checked) == (WARN, 1, 5)
    assert '{\\"customer_key\\":1}' in dup.sample_failed_keys
    assert dq[("sales", "duplicate_in_batch")].status == PASS

    # Sau MERGE: khóa vừa ghi đều có trong Silver (DQ-08) và không trùng (DQ-02)
    for t in ("customers", "stores", "products", "sales"):
        assert dq[(t, "duplicate_pk_in_target")].status == PASS
        assert dq[(t, "batch_keys_in_target")].status == PASS
    assert dq[("sales", "batch_keys_in_target")].rows_checked == 3      # 3 dòng hợp lệ, 2 vào quarantine

    # DQ-10: dữ liệu test không có country -> 100% NULL, vượt ngưỡng 5% -> WARN
    country = dq[("customers", "null_ratio_country")]
    assert (country.status, country.actual_value, country.rows_failed) == (WARN, "1.0", 4)
    # 1/5 dòng sales NULL delivery_days (đơn Online csv chưa giao - PENDING) = 20% > 5% -> WARN
    days = dq[("sales", "null_ratio_delivery_days")]
    assert (days.status, days.rows_failed, days.rows_checked) == (WARN, 1, 5)


def test_rerun_then_incremental_batch(pipeline):
    p, spark = pipeline, pipeline.spark
    before = {t: p.count(silver(t)) for t in ("customers", "stores", "products", "sales")}
    before_rejects = {t: p.count(rejects(t)) for t in ("customers", "products", "sales")}

    # --- Vòng 2: Bronze không có gì mới -> mọi bảng SKIPPED, không ghi thêm dòng nào (kể cả quarantine)
    round2 = p.run("round2")
    assert {r.status for r in round2.values()} == {"SKIPPED"}
    assert {t: p.count(silver(t)) for t in before} == before
    assert {t: p.count(rejects(t)) for t in before_rejects} == before_rejects

    # --- Vòng 3: batch mới
    p.load_bronze("customers_db", "customers", [
        {"customer_key": 1, "gender": "Male", "name": "An", "city": "saigon", "updated_at": NEW},   # mới hơn -> update
        {"customer_key": 2, "gender": "Female", "name": "Binh", "city": "stale", "updated_at": "2026-09-01T00:00:00"},
    ], "oracle", ROUND3, "b3")
    p.load_bronze("sales_db", "sales", [
        {"order_number": "100", "line_item": 1, "order_date": "2026-10-10", "quantity": 2, "customer_key": 1,
         "store_key": 5, "product_key": 10, "is_deleted": True, "updated_at": NEW},                  # soft delete
    ], "oracle", ROUND3, "b3")

    round3 = p.run("round3")
    assert (round3["customers"].status, round3["sales"].status) == ("SUCCESS", "SUCCESS")
    assert (round3["stores"].status, round3["products"].status) == ("SKIPPED", "SKIPPED")

    customers = {(r["_source_system"], r["customer_code"]): r for r in spark.table(silver("customers")).collect()}
    assert len(customers) == 3                                    # MERGE update, không sinh dòng mới
    assert customers[("oracle", 1)]["city"] == "Saigon"
    assert customers[("oracle", 2)]["city"] == "Hue"              # bản updated_at cũ hơn bị bỏ qua
    assert customers[("csv", 1)]["city"] == "Da Nang"             # nguồn khác không bị ảnh hưởng

    sales = spark.table(silver("sales"))
    assert sales.count() == 3
    deleted = sales.filter("order_number = '100' AND _source_system = 'oracle'").first()
    assert deleted["is_deleted"] is True and deleted["_batch_code"] == "test_b3"
    assert sales.filter("is_deleted = false").count() == 2

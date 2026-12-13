"""Integration test cho cơ chế watermark >= + lookback và chống ghi trùng vùng giao ở Bronze Oracle."""

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DateType, IntegerType, StringType, StructField, StructType, TimestampType

from common.config_loader import load_table_configs
from common.run_audit import RunContext, TableRunRecord
from ingestion import bronze_ingestor
from testkit import CATALOG, df_from_rows

pytestmark = pytest.mark.integration

NS = "bronze_oracle_overlap"
ORACLE_SCHEMA = StructType([
    StructField("customer_key", IntegerType()),
    StructField("gender", StringType()),
    StructField("name", StringType()),
    StructField("city", StringType()),
    StructField("state_code", StringType()),
    StructField("state", StringType()),
    StructField("zip_code", StringType()),
    StructField("country", StringType()),
    StructField("continent", StringType()),
    StructField("birthday", DateType()),
    StructField("is_deleted", BooleanType()),
    StructField("updated_at", TimestampType()),
])


def _customer_table_and_source():
    cfg = next(c for c in load_table_configs(bronze_ingestor.CONFIG_PATH) if c["name"] == "customers")
    table = {**cfg, "catalog": CATALOG, "namespace": NS}
    src = next(s for s in cfg["sources"] if s["system"] == "oracle")
    source = {**cfg.get("oracle", {}), **src}
    return table, source


def _row(key: int, name: str, updated_at: str, city: str | None = "Hanoi") -> dict:
    return {
        "customer_key": key,
        "gender": "Male",
        "name": name,
        "city": city,
        "state_code": None,
        "state": None,
        "zip_code": None,
        "country": "VN",
        "continent": "Asia",
        "birthday": "1990-01-01",
        "is_deleted": False,
        "updated_at": updated_at,
    }


def _run_load(spark, tmp_path, monkeypatch, table, source, oracle_rows, batch_code: str) -> TableRunRecord:
    def fake_oracle_reader(sp, src, last_wm, window=None):
        return df_from_rows(sp, tmp_path, oracle_rows, ORACLE_SCHEMA)

    monkeypatch.setitem(bronze_ingestor.READERS, "oracle", fake_oracle_reader)
    ctx = RunContext(job_name="oracle_ingestor", batch_code=batch_code, batch_id=f"uuid-{batch_code}")
    rec = TableRunRecord(f"{CATALOG}.{NS}.customers", "oracle", "LAKEHOUSE.CUSTOMERS", "incremental")
    bronze_ingestor.load_table(spark, table, source, ctx, rec)
    return rec


def test_oracle_overlap_skips_unchanged_and_captures_same_ts_and_late_rows(spark, tmp_path, monkeypatch):
    table, source = _customer_table_and_source()
    target = f"{CATALOG}.{NS}.customers"
    spark.sql(f"DROP TABLE IF EXISTS {target}")

    # Lần 1: nạp 1 dòng mốc 10:00:00 (có cột NULL như state_code/zip_code)
    r1 = _row(1, "An", "2026-12-01T10:00:00")
    rec1 = _run_load(spark, tmp_path, monkeypatch, table, source, [r1], "b1")
    assert rec1.rows_written == 1
    assert spark.table(target).count() == 1

    # Lần 2: Oracle trả lại đúng r1 trong vùng >= lookback -> không ghi trùng, đánh dấu SKIPPED
    rec2 = _run_load(spark, tmp_path, monkeypatch, table, source, [r1], "b2")
    assert rec2.status == "SKIPPED"
    assert rec2.rows_read == 0
    assert rec2.rows_written == 0
    assert spark.table(target).count() == 1

    # Lần 3: phát sinh dòng mới CÙNG microsecond (r2) + dòng commit muộn trong cửa sổ 60s (r3)
    r2_same_ts = _row(2, "Binh", "2026-12-01T10:00:00", city=None)
    r3_late = _row(3, "Chi", "2026-12-01T09:59:30")
    rec3 = _run_load(spark, tmp_path, monkeypatch, table, source, [r1, r2_same_ts, r3_late], "b3")
    assert rec3.rows_read == 2
    assert rec3.rows_written == 2
    assert rec3.watermark_to == rec1.watermark_to
    keys = [r["customer_key"] for r in spark.table(target).orderBy("customer_key").collect()]
    assert keys == [1, 2, 3]

    # Lần 4: chỉ có 1 dòng commit muộn (< last_watermark) -> vẫn nạp và watermark_to không bị lùi
    r4_late_only = _row(4, "Dung", "2026-12-01T09:59:45")
    rec4 = _run_load(spark, tmp_path, monkeypatch, table, source, [r1, r2_same_ts, r3_late, r4_late_only], "b4")
    assert rec4.rows_read == 1
    assert rec4.rows_written == 1
    assert rec4.watermark_to == rec1.watermark_to

    # Lần 5: dòng cũ đổi nội dung nhưng vẫn giữ nguyên updated_at -> vẫn được nạp
    r1_changed = _row(1, "An Updated", "2026-12-01T10:00:00")
    rec5 = _run_load(spark, tmp_path, monkeypatch, table, source, [r1_changed, r2_same_ts, r3_late, r4_late_only], "b5")
    assert rec5.rows_read == 1
    assert rec5.rows_written == 1
    names_for_1 = [
        r["name"] for r in spark.table(target).filter(F.col("customer_key") == 1).orderBy("_ingested_at").collect()
    ]
    assert names_for_1 == ["An", "An Updated"]

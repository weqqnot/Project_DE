import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

SRC_DIR = Path(__file__).resolve().parents[2] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from common import silver_ops  # noqa: E402


def test_capture_pre_run_snapshots(monkeypatch):
    monkeypatch.setattr(
        silver_ops,
        "_get_latest_snapshot_id",
        lambda tbl: {"customers": 101, "stores": 202}.get(tbl),
    )
    res = silver_ops.capture_pre_run_snapshots(tables=["customers", "stores", "products"])
    assert res == {"customers": 101, "stores": 202, "products": None}


def test_dq_gate_passes_when_clean(monkeypatch):
    def fake_query(sql):
        if "FROM iceberg.audit.etl_run_log" in sql:
            return ["target_table", "error_message"], []
        if "COUNT(DISTINCT" in sql:
            return ["total_rows", "distinct_pks"], [[100, 100]]
        if "FROM iceberg.audit.dq_check_results" in sql:
            return ["target_table", "rule_code", "severity", "fail_rate_pct"], []
        raise AssertionError(f"Unexpected SQL: {sql}")

    monkeypatch.setattr(silver_ops, "query_trino", fake_query)
    res = silver_ops.run_silver_dq_gate(tables=["customers", "stores"], run_id="manual__2026-12-03")
    assert res["status"] == "PASSED"


def test_dq_gate_fails_on_duplicate_pk(monkeypatch):
    def fake_query(sql):
        if "FROM iceberg.audit.etl_run_log" in sql:
            return [], []
        if "COUNT(DISTINCT" in sql:
            return ["total_rows", "distinct_pks"], [[100, 98]]
        return [], []

    monkeypatch.setattr(silver_ops, "query_trino", fake_query)
    with pytest.raises(RuntimeError, match="DQ-02 Uniqueness FAILED"):
        silver_ops.run_silver_dq_gate(tables=["products"], run_id="manual__2026-12-03")


def test_rollback_restores_only_changed_snapshots(monkeypatch):
    executed_sqls = []

    def fake_query(sql):
        executed_sqls.append(sql)
        return [], []

    monkeypatch.setattr(silver_ops, "query_trino", fake_query)
    monkeypatch.setattr(
        silver_ops,
        "_get_latest_snapshot_id",
        lambda tbl: {"customers": 101, "products": 999}.get(tbl),
    )
    monkeypatch.setattr(silver_ops, "dispatch_alerts", MagicMock())

    ti = MagicMock()
    ti.xcom_pull.return_value = {"customers": 101, "products": 202, "sales": None}
    ctx = {"ti": ti, "run_id": "manual__2026-12-03", "dag": SimpleNamespace(dag_id="silver_transformation_test")}

    res = silver_ops.rollback_silver_snapshots(**ctx)
    assert res["customers"].startswith("UNCHANGED")
    assert res["products"] == "ROLLED_BACK (999 -> 202)"
    assert res["sales"].startswith("SKIPPED")
    assert executed_sqls == ["CALL iceberg.system.rollback_to_snapshot('silver', 'products', 202)"]

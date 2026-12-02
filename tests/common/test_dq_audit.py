"""Unit test DqAuditLogger: suy status, raise khi FAIL, ghi audit.dq_check_results bằng INSERT (escape ký tự đặc biệt)."""

import pytest

from common.dq_audit import ERROR, FAIL, PASS, WARN, DataQualityError, DqAuditLogger
from common.run_audit import RunContext

from testkit import CATALOG

T = f"{CATALOG}.silver.sales"


def test_status_raise_and_flush(spark):
    dq = DqAuditLogger(RunContext(batch_id="uuid-dq", batch_code="dq_unit", job_name="t"), CATALOG)
    base = dict(layer="silver", table_name=T, rule_code="DQ-02", metric_name="m")

    assert dq.add(**base, check_name="warn_check", severity=WARN, actual=3, rows_failed=3).status == WARN
    assert dq.add(**base, check_name="error_ok", severity=ERROR, actual=0, rows_failed=0).status == PASS
    assert dq.add(**base, check_name="under_threshold", severity=WARN, actual=0.01, expected=0.05,
                  rows_failed=10, passed=True).status == PASS
    failed = dq.add(**base, check_name="error_fail", severity=ERROR, actual=8, expected=10, rows_failed=2,
                    sample_failed_keys=[f"k{i}" for i in range(30)], details="it's a \\ 'tricky' note")
    assert (failed.status, failed.variance_value) == (FAIL, -2.0)

    with pytest.raises(DataQualityError, match="error_fail"):
        dq.raise_if_failed(T)
    dq.raise_if_failed(f"{CATALOG}.silver.other")  # bảng khác không có FAIL -> không raise

    dq.flush(spark)
    rows = {r["check_name"]: r for r in spark.table(f"{CATALOG}.audit.dq_check_results")
            .filter("batch_code = 'dq_unit'").collect()}
    assert set(rows) == {"warn_check", "error_ok", "under_threshold", "error_fail"}
    r = rows["error_fail"]
    assert (r["status"], r["batch_id"], r["rows_failed"], r["variance_value"]) == (FAIL, "uuid-dq", 2, -2.0)
    assert r["details"] == "it's a \\ 'tricky' note"
    assert r["sample_failed_keys"].count('"k') == 20          # tối đa 20 khóa mẫu
    assert r["checked_at"] is not None and r["dq_check_id"]

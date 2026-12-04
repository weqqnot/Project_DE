"""Các tác vụ DataOps hỗ trợ tầng Silver:
1. capture_pre_run_snapshots: Lưu snapshot_id an toàn trước khi chạy Silver vào XCom.
2. run_silver_dq_gate: Kiểm tra chất lượng dữ liệu sau khi transform xong (Control Totals, Uniqueness DQ-02, Reject rate).
3. rollback_silver_snapshots: Phục hồi các bảng Iceberg Silver về snapshot_id trước đó nếu có task fail hoặc DQ Gate fail.
"""

import json
import logging
import os
import time
import urllib.request
from typing import Any

from common.alerting import dispatch_alerts

logger = logging.getLogger("dataops.silver_ops")

TRINO_URL = os.environ.get("TRINO_HTTP_URL", "http://trino:8080")
SILVER_TABLES_PK = {
    "customers": "customer_id",
    "stores": "store_id",
    "products": "product_id",
    "sales": "sales_line_id",
}
MAX_REJECT_RATE_PCT = float(os.environ.get("SILVER_MAX_REJECT_RATE_PCT", "20.0"))


def query_trino(sql: str) -> tuple[list[str], list[list[Any]]]:
    """Thực thi SQL qua Trino HTTP REST API (/v1/statement) bằng thư viện chuẩn Python."""
    req = urllib.request.Request(
        f"{TRINO_URL.rstrip('/')}/v1/statement",
        data=sql.encode("utf-8"),
        headers={"X-Trino-User": "airflow", "X-Trino-Catalog": "iceberg"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        payload = json.loads(resp.read().decode("utf-8"))

    columns: list[str] = []
    rows: list[list[Any]] = []
    while True:
        if "error" in payload:
            raise RuntimeError(f"Trino error: {payload['error']}")
        if not columns and payload.get("columns"):
            columns = [c["name"] for c in payload["columns"]]
        if payload.get("data"):
            rows.extend(payload["data"])
        next_uri = payload.get("nextUri")
        if not next_uri:
            break
        time.sleep(0.2)
        with urllib.request.urlopen(urllib.request.Request(next_uri), timeout=30) as resp:
            payload = json.loads(resp.read().decode("utf-8"))

    return columns, rows


def _get_latest_snapshot_id(table: str) -> int | None:
    """Lấy snapshot_id mới nhất của bảng Iceberg `silver.<table>` qua Trino."""
    try:
        _, rows = query_trino(
            f'SELECT snapshot_id FROM iceberg.silver."{table}$snapshots" '
            "ORDER BY committed_at DESC LIMIT 1"
        )
        return int(rows[0][0]) if rows and rows[0][0] is not None else None
    except Exception as exc:
        logger.warning(f"Không lấy được snapshot của silver.{table} (có thể bảng chưa tạo): {exc}")
        return None


def capture_pre_run_snapshots(tables: list[str] | None = None, **context) -> dict[str, int | None]:
    """Task 0: Ghi nhận snapshot_id hiện tại của từng bảng Silver trước khi chạy batch mới."""
    target_tables = tables or list(SILVER_TABLES_PK.keys())
    snapshots = {tbl: _get_latest_snapshot_id(tbl) for tbl in target_tables}
    logger.info(f"Pre-run Silver snapshots: {snapshots}")
    return snapshots


def run_silver_dq_gate(tables: list[str] | None = None, **context) -> dict[str, Any]:
    """Task DQ Gate: Chỉ chạy khi toàn bộ task Silver thành công.

    Kiểm tra:
    1. Không có bản ghi FAILED trong audit.etl_run_log cho batch_code hiện tại.
    2. Uniqueness (DQ-02) trên khóa chính của từng bảng Silver (COUNT(*) == COUNT(DISTINCT pk)).
    3. Tỷ lệ vi phạm DQ trong audit.dq_check_results không vượt ngưỡng MAX_REJECT_RATE_PCT và không có BLOCKER.
    """
    run_id = context["run_id"]
    target_tables = tables or list(SILVER_TABLES_PK.keys())

    # 1. Kiểm tra trạng thái ghi nhận trong audit.etl_run_log
    safe_run_id = run_id.replace("'", "''")
    _, failed_rows = query_trino(
        "SELECT target_table, error_message "
        "FROM iceberg.audit.etl_run_log "
        f"WHERE batch_code = '{safe_run_id}' AND status = 'FAILED'"
    )
    if failed_rows:
        raise RuntimeError(f"DQ Gate phát hiện task Silver FAILED trong etl_run_log: {failed_rows}")

    # 2. Kiểm tra DQ-02: Trùng khóa chính tại bảng đích Silver
    dup_errors = []
    for tbl in target_tables:
        pk = SILVER_TABLES_PK.get(tbl)
        if not pk:
            continue
        _, rows = query_trino(
            f"SELECT COUNT(*) AS total_rows, COUNT(DISTINCT {pk}) AS distinct_pks "
            f"FROM iceberg.silver.{tbl}"
        )
        total_rows, distinct_pks = int(rows[0][0]), int(rows[0][1])
        if total_rows != distinct_pks:
            dup_errors.append(f"silver.{tbl}: total={total_rows}, distinct_{pk}={distinct_pks}")
    if dup_errors:
        raise RuntimeError(f"DQ-02 Uniqueness FAILED: {'; '.join(dup_errors)}")

    # 3. Kiểm tra tỷ lệ vi phạm trong audit.dq_check_results cho batch hiện tại
    _, dq_rows = query_trino(
        "SELECT target_table, rule_code, severity, fail_rate_pct "
        "FROM iceberg.audit.dq_check_results "
        f"WHERE batch_code = '{safe_run_id}' AND status = 'FAILED'"
    )
    high_rejects = [
        r for r in dq_rows
        if r[2] == "BLOCKER" or (r[2] == "ERROR" and float(r[3] or 0) > MAX_REJECT_RATE_PCT)
    ]
    if high_rejects:
        raise RuntimeError(
            f"DQ Gate BLOCKED (vượt ngưỡng reject > {MAX_REJECT_RATE_PCT}% hoặc BLOCKER): {high_rejects}"
        )

    summary = {"run_id": run_id, "tables_checked": target_tables, "dq_warnings": len(dq_rows), "status": "PASSED"}
    logger.info(f"Silver DQ Gate PASSED: {summary}")
    return summary


def rollback_silver_snapshots(**context) -> dict[str, str]:
    """Task Rollback: Chạy khi có bất kỳ task Silver hoặc DQ Gate nào thất bại (TriggerRule.ONE_FAILED).

    So sánh snapshot_id hiện tại với snapshot_id trước lúc chạy (lấy từ XCom của capture_pre_run_snapshots).
    Nếu bảng đã bị ghi snapshot mới trong batch lỗi -> gọi Iceberg rollback_to_snapshot để phục hồi nguyên trạng.
    """
    ti = context["ti"]
    run_id = context["run_id"]
    dag_id = context["dag"].dag_id

    pre_snapshots: dict[str, int | None] = ti.xcom_pull(task_ids="capture_pre_run_snapshots") or {}
    results: dict[str, str] = {}

    for tbl, old_snap in pre_snapshots.items():
        if old_snap is None:
            results[tbl] = "SKIPPED (no pre-run snapshot)"
            continue
        cur_snap = _get_latest_snapshot_id(tbl)
        if cur_snap is None or cur_snap == old_snap:
            results[tbl] = f"UNCHANGED (snapshot={old_snap})"
            continue

        query_trino(f"CALL iceberg.system.rollback_to_snapshot('silver', '{tbl}', {old_snap})")
        results[tbl] = f"ROLLED_BACK ({cur_snap} -> {old_snap})"
        logger.warning(f"[ROLLBACK] silver.{tbl}: {cur_snap} -> {old_snap}")

    subject = f"[Airflow ROLLBACK] {dag_id} ({run_id})"
    text = f"Silver pipeline lỗi/fail DQ Gate -> Đã kiểm tra & rollback Iceberg snapshots:\n{json.dumps(results, indent=2)}"
    dispatch_alerts(subject, text, f"<pre>{text}</pre>")
    return results

<<<<<<< HEAD
"""Ghi kết quả kiểm tra chất lượng dữ liệu cấp bảng / batch vào `lakehouse.audit.dq_check_results`.

Khác common/dq.py (luật theo từng dòng -> quarantine), module này ghi chỉ số tổng hợp mỗi lần chạy:
trùng khóa (DQ-06), bản hiện tại (DQ-07) và đối soát / control totals (DQ-08).

- 1 dòng = 1 check x 1 bảng x 1 batch (sheet audit_dq_check_results).
- status: PASS | WARN | FAIL. Mặc định suy từ rows_failed: 0 -> PASS; > 0 -> FAIL nếu severity
  ERROR / BLOCKER, ngược lại WARN. Check có ngưỡng truyền `passed` để tự quyết.
- Job gọi raise_if_failed(bảng) sau khi ghi check -> task Airflow FAILED, dừng các bảng phụ thuộc.

Cách dùng:
    dq = DqAuditLogger(ctx)
    dq.add(layer="silver", table_name=t, rule_code="DQ-06", check_name="duplicate_pk_in_target",
           severity=ERROR, metric_name="duplicate_keys", actual=0, rows_checked=n, rows_failed=0)
    dq.raise_if_failed(t)
    dq.flush(spark)   # gọi trước spark.stop(), cạnh run_log.flush
"""

import json
import numbers
import uuid
from dataclasses import dataclass, field

from pyspark.sql import SparkSession

from common.ddl import ensure_table
from common.logger import get_logger
from common.run_audit import RunContext

logger = get_logger(__name__)

INFO, WARN, ERROR, BLOCKER = "INFO", "WARN", "ERROR", "BLOCKER"
PASS, FAIL = "PASS", "FAIL"
MAX_SAMPLE_KEYS = 20

COLUMNS = [
    "dq_check_id", "batch_id", "batch_code", "layer", "table_name", "rule_code", "check_name",
    "severity", "status", "metric_name", "expected_value", "actual_value", "variance_value",
    "rows_checked", "rows_failed", "sample_failed_keys", "details", "checked_at",
]

DQ_TABLE = "dq_check_results"  # DDL: src/sql/ddl/audit/dq_check_results.sql


class DataQualityError(Exception):
    """Có check mức ERROR / BLOCKER bị FAIL."""


@dataclass
class DqCheck:
    layer: str
    table_name: str
    rule_code: str
    check_name: str
    severity: str
    status: str
    metric_name: str
    expected_value: str | None
    actual_value: str | None
    variance_value: float | None
    rows_checked: int | None
    rows_failed: int
    sample_failed_keys: str | None
    details: str | None
    dq_check_id: str = field(default_factory=lambda: str(uuid.uuid4()))


def _is_number(v) -> bool:
    return isinstance(v, numbers.Number) and not isinstance(v, bool)  # gồm cả Decimal từ Spark


def _sql_literal(v) -> str:
    """Literal Spark SQL; chuỗi escape backslash + nháy đơn. Dùng INSERT ... VALUES thay vì
    createDataFrame để không phụ thuộc pickle Python (chạy được cả trong test local)."""
    if v is None:
        return "NULL"
    if isinstance(v, float):
        return f"CAST({v!r} AS DOUBLE)"
    if isinstance(v, int):
        return str(v)
    s = str(v).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{s}'"


class DqAuditLogger:
    def __init__(self, ctx: RunContext, catalog: str = "lakehouse"):
        self.ctx = ctx
        self.catalog = catalog
        self.table = f"{catalog}.audit.{DQ_TABLE}"
        self.records: list[DqCheck] = []

    def add(self, *, layer: str, table_name: str, rule_code: str, check_name: str, severity: str,
            metric_name: str, actual, expected=None, rows_checked: int | None = None, rows_failed: int = 0,
            passed: bool | None = None, sample_failed_keys: list | None = None, details: str | None = None) -> DqCheck:
        if passed is None:
            passed = rows_failed == 0
        status = PASS if passed else (FAIL if severity in (ERROR, BLOCKER) else WARN)
        variance = float(actual) - float(expected) if _is_number(actual) and _is_number(expected) else None
        check = DqCheck(
            layer=layer, table_name=table_name, rule_code=rule_code, check_name=check_name, severity=severity,
            status=status, metric_name=metric_name,
            expected_value=None if expected is None else str(expected),
            actual_value=None if actual is None else str(actual),
            variance_value=variance, rows_checked=rows_checked, rows_failed=int(rows_failed),
            sample_failed_keys=json.dumps(sample_failed_keys[:MAX_SAMPLE_KEYS], ensure_ascii=False) if sample_failed_keys else None,
            details=details,
        )
        self.records.append(check)
        log = logger.info if status == PASS else logger.warning
        log(f"[DQ {status}] {rule_code} {check_name} {table_name}: {metric_name}={actual}"
            + (f" (kỳ vọng {expected})" if expected is not None else ""))
        return check

    def failures(self, table_name: str | None = None) -> list[DqCheck]:
        return [c for c in self.records if c.status == FAIL and (table_name is None or c.table_name == table_name)]

    def raise_if_failed(self, table_name: str) -> None:
        failed = self.failures(table_name)
        if failed:
            names = ", ".join(f"{c.rule_code} {c.check_name}" for c in failed)
            raise DataQualityError(f"{table_name}: {len(failed)} check DQ FAIL ({names})")

    def flush(self, spark: SparkSession) -> None:
        """Ghi toàn bộ check trong 1 commit; bắt mọi lỗi để không che lỗi chính của job."""
        if not self.records:
            return
        try:
            ensure_table(spark, "audit", DQ_TABLE, self.catalog, "audit")
            rows = []
            for c in self.records:
                values = [c.dq_check_id, self.ctx.batch_id, self.ctx.batch_code, c.layer, c.table_name, c.rule_code,
                          c.check_name, c.severity, c.status, c.metric_name, c.expected_value, c.actual_value,
                          c.variance_value, c.rows_checked, c.rows_failed, c.sample_failed_keys, c.details]
                rows.append("(" + ", ".join(map(_sql_literal, values)) + ", current_timestamp())")
            spark.sql(f"INSERT INTO {self.table} ({', '.join(COLUMNS)}) VALUES " + ", ".join(rows))
            logger.info(f"Đã ghi {len(rows)} dòng DQ vào {self.table}")
        except Exception:
            logger.exception(f"Không ghi được kết quả DQ vào {self.table}")
=======
"""Ghi kết quả kiểm tra chất lượng dữ liệu (DQ) vào bảng Iceberg `lakehouse.audit.dq_check_results`.

- Grain: 1 dòng = 1 luật DQ trên 1 bảng đích trong 1 lần chạy batch.
- Khóa logic: `(batch_id, target_table, rule_code)`.
- Ghi APPEND (không MERGE) để giữ lịch sử các lần kiểm tra.

Cách dùng trong Silver pipeline (base_silver.py):
    from common.dq_audit import DQAuditLogger
    dq_logger = DQAuditLogger(batch_id, batch_code)
    violations = log_violations(df, self.rules)
    total_rows = df.count()
    dq_logger.record_checks(target_table, self.rules, violations, total_rows)
    dq_logger.flush(spark)
"""

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType,
    StructField, StructType, TimestampType,
)

from common.logger import get_logger

logger = get_logger(__name__)

AUDIT_NAMESPACE = "audit"
DQ_CHECK_TABLE = f"lakehouse.{AUDIT_NAMESPACE}.dq_check_results"

# DDL tạo bảng DQ check results trên Iceberg
DQ_CHECK_DDL = f"""
CREATE TABLE IF NOT EXISTS {DQ_CHECK_TABLE} (
    batch_id          STRING    COMMENT 'UUIDv4 sinh moi lan chay job, trung voi cot _batch_id trong etl_run_log',
    batch_code        STRING    COMMENT 'Ten ma lo (Airflow run_id)',
    target_table      STRING    COMMENT 'Bang dich duoc kiem tra DQ, vd lakehouse.silver.products',
    rule_code         STRING    COMMENT 'Ma luat DQ, vd DQ-01, DQ-02',
    rule_name         STRING    COMMENT 'Mo ta ngan cua luat, vd product_id is null',
    rule_type         STRING    COMMENT 'Loai kiem tra: NOT_NULL, RANGE, FORMAT, UNIQUE, CUSTOM',
    severity          STRING    COMMENT 'ERROR (reject) hoac WARN (chi log)',
    status            STRING    COMMENT 'PASSED neu khong co vi pham, FAILED neu co vi pham',
    failed_records_count BIGINT COMMENT 'So dong vi pham luat nay',
    total_records_count  BIGINT COMMENT 'Tong so dong duoc kiem tra',
    fail_rate_pct     DOUBLE    COMMENT 'Ty le vi pham: failed / total * 100',
    check_expression  STRING    COMMENT 'Bieu thuc kiem tra goc (de debug)',
    checked_at        TIMESTAMP COMMENT 'Thoi diem kiem tra'
) USING iceberg
TBLPROPERTIES ('format-version'='2')
"""

DQ_CHECK_SCHEMA = StructType([
    StructField("batch_id", StringType()),
    StructField("batch_code", StringType()),
    StructField("target_table", StringType()),
    StructField("rule_code", StringType()),
    StructField("rule_name", StringType()),
    StructField("rule_type", StringType()),
    StructField("severity", StringType()),
    StructField("status", StringType()),
    StructField("failed_records_count", LongType()),
    StructField("total_records_count", LongType()),
    StructField("fail_rate_pct", DoubleType()),
    StructField("check_expression", StringType()),
    StructField("checked_at", TimestampType()),
])


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _infer_rule_type(rule_code: str, rule_name: str) -> str:
    """Ánh xạ rule sang 6 chiều chất lượng dữ liệu chuẩn:
    COMPLETENESS, UNIQUENESS, VALIDITY, CONSISTENCY, ACCURACY, REFERENTIAL_INTEGRITY.
    """
    code = (rule_code or "").upper()
    lower = (rule_name or "").lower()
    if code in ("DQ-01", "DQ-10") or "null" in lower:
        return "COMPLETENESS"
    if code == "DQ-02" or "unique" in lower or "duplicate" in lower or "trùng" in lower:
        return "UNIQUENESS"
    if code == "DQ-05" or "not found in" in lower or "foreign" in lower:
        return "REFERENTIAL_INTEGRITY"
    if code == "DQ-08" or "accuracy" in lower or "reconcil" in lower or "khớp" in lower:
        return "ACCURACY"
    if code == "DQ-09" or "differ" in lower or "consistent" in lower:
        return "CONSISTENCY"
    if code in ("DQ-03", "DQ-04", "DQ-06", "F03") or any(
        k in lower for k in ("range", "between", "format", "regex", "pattern", "<", ">", "encoding")
    ):
        return "VALIDITY"
    return "VALIDITY"


@dataclass
class DQCheckRecord:
    """Kết quả kiểm tra 1 luật DQ trên 1 bảng."""
    target_table: str
    rule_code: str
    rule_name: str
    rule_type: str
    severity: str
    failed_records_count: int
    total_records_count: int
    check_expression: str
    checked_at: datetime

    @property
    def status(self) -> str:
        return "FAILED" if self.failed_records_count > 0 else "PASSED"

    @property
    def fail_rate_pct(self) -> float:
        if self.total_records_count == 0:
            return 0.0
        return round(100.0 * self.failed_records_count / self.total_records_count, 4)

    def to_row(self, batch_id: str, batch_code: str) -> tuple:
        return (
            batch_id,
            batch_code,
            self.target_table,
            self.rule_code,
            self.rule_name,
            self.rule_type,
            self.severity,
            self.status,
            self.failed_records_count,
            self.total_records_count,
            self.fail_rate_pct,
            self.check_expression,
            self.checked_at,
        )


class DQAuditLogger:
    """Gom kết quả DQ check của các bảng và ghi 1 lần vào bảng audit."""

    def __init__(self, batch_id: str, batch_code: str):
        self.batch_id = batch_id
        self.batch_code = batch_code
        self.records: list[DQCheckRecord] = []

    def record_checks(
        self,
        target_table: str,
        rules: list,
        violations: dict[str, int],
        total_rows: int,
    ) -> None:
        """Ghi nhận kết quả DQ cho 1 bảng dựa trên output của log_violations().

        Args:
            target_table: Tên bảng đích (vd: lakehouse.silver.products)
            rules: Danh sách Rule objects từ dq.py
            violations: Dict {f"{code}: {reason}": count} từ log_violations()
            total_rows: Tổng số dòng được kiểm tra
        """
        now = _utcnow()
        for rule in rules:
            key = f"{rule.code}: {rule.reason}"
            failed_count = violations.get(key, 0)
            self.records.append(DQCheckRecord(
                target_table=target_table,
                rule_code=rule.code,
                rule_name=rule.reason,
                rule_type=_infer_rule_type(rule.code, rule.reason),
                severity=rule.severity,
                failed_records_count=failed_count,
                total_records_count=total_rows,
                check_expression=str(rule.fail_when),
                checked_at=now,
            ))

    def flush(self, spark: SparkSession) -> None:
        """Ghi toàn bộ bản ghi DQ check vào Iceberg."""
        if not self.records:
            return
        try:
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{AUDIT_NAMESPACE}")
            spark.sql(DQ_CHECK_DDL)
            rows = [r.to_row(self.batch_id, self.batch_code) for r in self.records]
            spark.createDataFrame(rows, schema=DQ_CHECK_SCHEMA).writeTo(DQ_CHECK_TABLE).append()
            logger.info(f"Da ghi {len(rows)} DQ check records vao {DQ_CHECK_TABLE}")
        except Exception:
            logger.exception(f"Khong ghi duoc DQ check vao {DQ_CHECK_TABLE}")
>>>>>>> 2e0d647152fd33f339b02fbf2f880c883ae81350
        finally:
            self.records = []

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
        finally:
            self.records = []

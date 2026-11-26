"""Ghi vết chạy (run log) của các job Spark vào bảng Iceberg `lakehouse.audit.etl_run_log`.

- Grain: 1 dòng = 1 bảng đích trong 1 lần thử (`try_number`) của 1 task Airflow.
- Khóa logic: `(batch_id, task_id, try_number, target_table)`.
- 2 mã batch: `batch_id` = UUIDv4 sinh mỗi lần chạy job (khớp cột `_batch_id` ở Bronze),
  `batch_code` = tên mã lô, thường là Airflow `run_id` (khớp cột `_batch_code` ở Bronze).
- Ghi APPEND (không MERGE) để giữ lịch sử các lần retry/Clear; mỗi task chỉ commit
  1 lần trong `flush()` nhằm tránh sinh nhiều snapshot/file nhỏ.

Cách dùng:
    run_log = RunAuditLogger(RunContext.from_args(args, job_name="oracle_ingestor"))
    with run_log.track(target_table=..., source_system=..., source_object=..., load_mode=...) as rec:
        ...                      # xử lý bảng, gán rec.rows_read, rec.rows_written, ...
        rec.mark_skipped()       # nếu không có dữ liệu mới
    run_log.flush(spark)         # gọi trước spark.stop()
"""

import argparse
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterator

from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType, StructField, StructType, TimestampType, )

from common.logger import get_logger

logger = get_logger(__name__)

# Tên bảng audit, giới hạn độ dài thông báo lỗi và các trạng thái chạy
AUDIT_NAMESPACE = "audit"
RUN_LOG_TABLE = f"lakehouse.{AUDIT_NAMESPACE}.etl_run_log"
MAX_ERROR_LENGTH = 2000

STATUS_RUNNING = "RUNNING"
STATUS_SUCCESS = "SUCCESS"
STATUS_SKIPPED = "SKIPPED"
STATUS_FAILED = "FAILED"

# DDL tạo bảng audit trên Iceberg nếu chưa tồn tại
RUN_LOG_DDL = f"""
CREATE TABLE IF NOT EXISTS {RUN_LOG_TABLE} (
    batch_id          STRING    COMMENT 'UUIDv4 sinh moi lan chay job, trung voi cot _batch_id trong bang du lieu',
    batch_code        STRING    COMMENT 'Ten ma lo (Airflow run_id), trung voi cot _batch_code trong bang du lieu',
    dag_id            STRING    COMMENT 'DAG goi job; NULL neu chay tay bang spark-submit',
    task_id           STRING    COMMENT 'Task Airflow goi job',
    try_number        INT       COMMENT 'Lan thu cua task (1 = lan dau, tang khi retry/Clear)',
    job_name          STRING    COMMENT 'Ten job Spark, vd oracle_ingestor',
    spark_app_id      STRING    COMMENT 'applicationId de tra cuu tren Spark UI',
    source_system     STRING    COMMENT 'oracle | csv | iceberg',
    source_object     STRING    COMMENT 'Bang/folder nguon',
    target_table      STRING    COMMENT 'Bang Iceberg dich, vd lakehouse.bronze.sales',
    load_mode         STRING    COMMENT 'full | incremental | merge',
    watermark_from    STRING    COMMENT 'Moc truoc khi nap (dang chuoi)',
    watermark_to      STRING    COMMENT 'Moc lon nhat sau khi nap (dang chuoi)',
    source_file_count INT       COMMENT 'So file da doc (chi nguon file)',
    rows_read         BIGINT    COMMENT 'So dong doc tu nguon',
    rows_written      BIGINT    COMMENT 'So dong ghi vao bang dich (0 neu SKIPPED)',
    snapshot_id       BIGINT    COMMENT 'Snapshot Iceberg sinh ra boi lan ghi, dung de time travel/rollback',
    status            STRING    COMMENT 'SUCCESS | SKIPPED | FAILED',
    error_message     STRING    COMMENT 'Loi rut gon; stack trace day du xem log task Airflow',
    started_at        TIMESTAMP,
    ended_at          TIMESTAMP,
    duration_sec      DOUBLE
) USING iceberg
TBLPROPERTIES ('format-version'='2')
"""

# Schema PySpark khớp đúng thứ tự cột của RUN_LOG_DDL
RUN_LOG_SCHEMA = StructType(
    [
        StructField("batch_id", StringType()),
        StructField("batch_code", StringType()),
        StructField("dag_id", StringType()),
        StructField("task_id", StringType()),
        StructField("try_number", IntegerType()),
        StructField("job_name", StringType()),
        StructField("spark_app_id", StringType()),
        StructField("source_system", StringType()),
        StructField("source_object", StringType()),
        StructField("target_table", StringType()),
        StructField("load_mode", StringType()),
        StructField("watermark_from", StringType()),
        StructField("watermark_to", StringType()),
        StructField("source_file_count", IntegerType()),
        StructField("rows_read", LongType()),
        StructField("rows_written", LongType()),
        StructField("snapshot_id", LongType()),
        StructField("status", StringType()),
        StructField("error_message", StringType()),
        StructField("started_at", TimestampType()),
        StructField("ended_at", TimestampType()),
        StructField("duration_sec", DoubleType()),
    ]
)


def _utcnow() -> datetime:
    """Lấy thời điểm hiện tại theo múi giờ UTC."""
    return datetime.now(timezone.utc)


def _as_text(value) -> str | None:
    """Chuyển giá trị (vd: watermark) sang chuỗi, giữ nguyên None."""
    return None if value is None else str(value)


def _add_missing_columns(spark: SparkSession) -> None:
    """Bổ sung cột mới (vd batch_code) cho bảng audit tạo từ phiên bản cũ.

    Iceberg ADD COLUMN chỉ đổi metadata, dòng cũ nhận NULL; append của Spark V2 khớp cột
    theo tên nên cột mới nằm cuối bảng vẫn ghi đúng.
    """
    existing = set(spark.table(RUN_LOG_TABLE).columns)
    for field in RUN_LOG_SCHEMA.fields:
        if field.name not in existing:
            spark.sql(f"ALTER TABLE {RUN_LOG_TABLE} ADD COLUMN {field.name} {field.dataType.simpleString()}")
            logger.info(f"Đã thêm cột {field.name} vào {RUN_LOG_TABLE}")


def add_run_context_args(parser: argparse.ArgumentParser) -> None:
    """Thêm các tham số ngữ cảnh Airflow truyền vào job (xem DAG bronze_ingestion)."""
    parser.add_argument("--batch-code", default=None, help="Tên mã lô, vd Airflow run_id; mặc định <job>_<thời điểm>")
    parser.add_argument("--dag-id", default=None)
    parser.add_argument("--task-id", default=None)
    parser.add_argument("--try-number", type=int, default=1)


@dataclass
class RunContext:
    """Thông tin ngữ cảnh của một lần chạy job (2 mã batch, tên job, metadata Airflow)."""

    batch_id: str
    batch_code: str
    job_name: str
    dag_id: str | None = None
    task_id: str | None = None
    try_number: int = 1

    @classmethod
    def from_args(cls, args: argparse.Namespace, job_name: str) -> "RunContext":
        """Khởi tạo RunContext từ tham số dòng lệnh; batch_id là UUIDv4 sinh mới cho mỗi lần chạy."""
        batch_code = args.batch_code or f"{job_name}_{datetime.now():%Y%m%d%H%M%S}"
        return cls(
            batch_id=str(uuid.uuid4()),
            batch_code=batch_code,
            job_name=job_name,
            dag_id=args.dag_id,
            task_id=args.task_id,
            try_number=args.try_number,
        )


@dataclass
class TableRunRecord:
    """Lưu kết quả chạy (watermark, số dòng, snapshot, trạng thái, lỗi) của 1 bảng đích."""

    target_table: str
    source_system: str
    source_object: str
    load_mode: str
    started_at: datetime
    status: str = STATUS_RUNNING
    ended_at: datetime | None = None
    watermark_from: str | None = None
    watermark_to: str | None = None
    source_file_count: int | None = None
    rows_read: int | None = None
    rows_written: int | None = None
    snapshot_id: int | None = None
    error_message: str | None = None

    def set_watermarks(self, watermark_from, watermark_to) -> None:
        """Ghi lại mốc watermark trước và sau khi nạp (dạng chuỗi)."""
        self.watermark_from = _as_text(watermark_from)
        self.watermark_to = _as_text(watermark_to)

    def mark_skipped(self) -> None:
        """Đánh dấu bảng bị bỏ qua (không có dữ liệu mới) với số dòng ghi = 0."""
        self.status = STATUS_SKIPPED
        self.rows_written = 0
        if self.rows_read is None:
            self.rows_read = 0

    def finish(self, error: BaseException | None = None) -> None:
        """Chốt thời điểm kết thúc và trạng thái cuối (FAILED nếu có lỗi, ngược lại SUCCESS)."""
        self.ended_at = _utcnow()
        if error is not None:
            self.status = STATUS_FAILED
            # Cắt gọn thông báo lỗi để tránh vượt kích thước cột log
            self.error_message = f"{type(error).__name__}: {error}"[:MAX_ERROR_LENGTH]
        elif self.status == STATUS_RUNNING:
            self.status = STATUS_SUCCESS

    def to_row(self, ctx: RunContext, spark_app_id: str | None) -> tuple:
        """Chuyển bản ghi thành tuple khớp đúng thứ tự cột của RUN_LOG_SCHEMA."""
        if self.ended_at is None:
            # Job dừng giữa chừng (vd: bị kill) trước khi bảng này xử lý xong
            self.finish(RuntimeError("Job dung truoc khi bang xu ly xong"))
        duration = (self.ended_at - self.started_at).total_seconds()
        return (
            ctx.batch_id,
            ctx.batch_code,
            ctx.dag_id,
            ctx.task_id,
            ctx.try_number,
            ctx.job_name,
            spark_app_id,
            self.source_system,
            self.source_object,
            self.target_table,
            self.load_mode,
            self.watermark_from,
            self.watermark_to,
            self.source_file_count,
            self.rows_read,
            self.rows_written,
            self.snapshot_id,
            self.status,
            self.error_message,
            self.started_at,
            self.ended_at,
            round(duration, 3),
        )


class RunAuditLogger:
    """Gom kết quả chạy của các bảng trong job và ghi 1 lần vào bảng audit."""

    def __init__(self, ctx: RunContext):
        self.ctx = ctx
        self.records: list[TableRunRecord] = []

    @contextmanager
    def track(self, target_table: str, source_system: str, source_object: str, load_mode: str) -> Iterator[TableRunRecord]:
        """Theo dõi quá trình nạp 1 bảng: tự chốt SUCCESS/FAILED và vẫn ném lại lỗi nếu có."""
        record = TableRunRecord(
            target_table=target_table,
            source_system=source_system,
            source_object=source_object,
            load_mode=load_mode,
            started_at=_utcnow(),
        )
        self.records.append(record)
        try:
            yield record
        except BaseException as exc:
            record.finish(exc)
            raise
        else:
            record.finish()

    def flush(self, spark: SparkSession) -> None:
        """Ghi toàn bộ bản ghi đã gom trong 1 commit; bắt mọi lỗi để không che lỗi chính của job."""
        if not self.records:
            return
        try:
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{AUDIT_NAMESPACE}")
            spark.sql(RUN_LOG_DDL)
            _add_missing_columns(spark)
            app_id = spark.sparkContext.applicationId
            rows = [record.to_row(self.ctx, app_id) for record in self.records]
            spark.createDataFrame(rows, schema=RUN_LOG_SCHEMA).writeTo(RUN_LOG_TABLE).append()
            logger.info(f"Da ghi {len(rows)} dong run log vao {RUN_LOG_TABLE}")
        except Exception:
            logger.exception(f"Khong ghi duoc run log vao {RUN_LOG_TABLE}")
        finally:
            # Xóa bộ đệm sau khi ghi để tránh ghi trùng nếu flush() bị gọi lại
            self.records = []

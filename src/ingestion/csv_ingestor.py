"""Job ingest file CSV sang Iceberg tầng Bronze, điều khiển bởi src/config/bronze_csv_tables.yaml.

Quy ước: mỗi bảng nằm trong thư mục `src/data/<source_folder>/`, mỗi file đặt tên
`<YYYY-MM-DD>.csv`. Mỗi lần chạy chỉ đọc các file có ngày mới hơn `max(_file_date)`
đã nạp trong bảng Bronze.
"""

import argparse
import re
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config_loader import load_table_configs
from common.iceberg_writer import latest_snapshot_id, write_bronze
from common.logger import get_logger
from common.run_audit import RunAuditLogger, RunContext, TableRunRecord, add_run_context_args
from common.spark_session import get_spark_session
from common.watermark import get_last_watermark

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "bronze_csv_tables.yaml"
DATA_ROOT = Path(__file__).resolve().parents[1] / "data"
# Trích ngày YYYY-MM-DD từ tên file CSV để làm mốc watermark (_file_date)
FILE_DATE_PATTERN = re.compile(r"(\d{4}-\d{2}-\d{2})\.csv$")

logger = get_logger("csv_ingestor")


def list_new_files(data_dir: Path, last_loaded_date) -> list[Path]:
    """Liệt kê các file CSV hợp lệ có ngày mới hơn `last_loaded_date` (hoặc tất cả nếu chạy lần đầu)."""
    if not data_dir.is_dir():
        logger.info(f"Khong tim thay folder {data_dir}")
        return []

    new_files = []
    for path in sorted(data_dir.glob("*.csv")):
        match = FILE_DATE_PATTERN.search(path.name)
        if not match:
            logger.info(f"Bo qua file khong dung quy uoc ten YYYY-MM-DD.csv: {path.name}")
            continue
        file_date = match.group(1)
        # So sánh chuỗi YYYY-MM-DD trực tiếp theo thứ tự thời gian
        if last_loaded_date is None or file_date > str(last_loaded_date):
            new_files.append(path)
    return new_files


def read_csv_files(spark: SparkSession, table_cfg: dict, files: list[Path], batch_id: str) -> DataFrame:
    """Đọc danh sách file CSV bằng Spark và gắn thêm các cột metadata (`_file_date`, `_ingested_at`, `_batch_id`, `_source_system`)."""
    df = (
        spark.read.option("header", table_cfg.get("header", True))
        .option("delimiter", table_cfg.get("delimiter", ","))
        .option("inferSchema", True)
        .csv([str(f) for f in files])
    )
    # Tách `_file_date` từ đường dẫn file đang đọc và gắn metadata phục vụ phân vùng/truy vết
    return (
        df.withColumn("_file_date", F.regexp_extract(F.input_file_name(), FILE_DATE_PATTERN.pattern, 1))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_system", F.lit("csv"))
    )


def run_table(spark: SparkSession, table_cfg: dict, data_root: Path, batch_id: str, record: TableRunRecord) -> None:
    """Thực thi ingest cho 1 bảng CSV: tìm file mới, đọc, ghi Iceberg và cập nhật audit record."""
    name = table_cfg["name"]
    namespace = table_cfg["namespace"]
    started = time.time()

    # Lấy ngày file mới nhất đã nạp trong bảng đích để chỉ đọc các file phát sinh thêm
    last_loaded_date = get_last_watermark(spark, namespace, name, "_file_date")
    files = list_new_files(data_root / table_cfg["source_folder"], last_loaded_date)
    record.source_file_count = len(files)
    if not files:
        logger.info(f"[{name}] Khong co file moi, bo qua")
        record.set_watermarks(last_loaded_date, last_loaded_date)
        record.mark_skipped()
        return

    newest_file_date = max(FILE_DATE_PATTERN.search(f.name).group(1) for f in files)
    record.set_watermarks(last_loaded_date, newest_file_date)

    # Cache để tránh đọc lại file CSV khi vừa count vừa ghi Iceberg
    df = read_csv_files(spark, table_cfg, files, batch_id).cache()
    row_count = df.count()
    record.rows_read = row_count
    # Lần nạp đầu (`last_loaded_date is None`) tạo/ghi đè bảng; các lần sau chỉ append
    target = write_bronze(spark, df, namespace, name, overwrite=last_loaded_date is None)
    df.unpersist()
    record.rows_written = row_count
    record.snapshot_id = latest_snapshot_id(spark, target)

    elapsed = time.time() - started
    logger.info(f"[{name}] Ghi {row_count} dong tu {len(files)} file vao {target} ({elapsed:.1f}s)")


def parse_args() -> argparse.Namespace:
    """Parse tham số dòng lệnh (--config, --batch-id và ngữ cảnh Airflow)."""
    parser = argparse.ArgumentParser(description="Ingest CSV -> Iceberg bronze")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    parser.add_argument("--batch-id", default=time.strftime("%Y%m%d%H%M%S"))
    add_run_context_args(parser)
    return parser.parse_args()


def main() -> None:
    """Điểm vào chính: đọc cấu hình, ingest từng bảng CSV, ghi audit log và báo lỗi nếu có bảng thất bại."""
    args = parse_args()

    global logger
    logger = get_logger("csv_ingestor", batch_id=args.batch_id)
    run_log = RunAuditLogger(RunContext.from_args(args, job_name="csv_ingestor"))

    table_configs = load_table_configs(args.config)
    if not table_configs:
        logger.info("Khong co bang nao duoc enable trong config")
        return

    spark = get_spark_session(app_name="csv_bronze_ingestor")

    failed_tables = []
    try:
        for table_cfg in table_configs:
            try:
                with run_log.track(
                    target_table=f"lakehouse.{table_cfg['namespace']}.{table_cfg['name']}",
                    source_system="csv",
                    source_object=f"src/data/{table_cfg['source_folder']}",
                    load_mode="incremental",
                ) as record:
                    run_table(spark, table_cfg, DATA_ROOT, args.batch_id, record)
            except Exception:
                # Lỗi 1 bảng vẫn ghi nhận và tiếp tục chạy các bảng còn lại
                logger.exception(f"[{table_cfg['name']}] Ingest loi")
                failed_tables.append(table_cfg["name"])
    finally:
        # Luôn ghi run log trước khi tắt SparkSession, kể cả khi có bảng lỗi
        run_log.flush(spark)
        spark.stop()

    if failed_tables:
        # Thoát mã lỗi 1 để Airflow nhận biết task thất bại
        logger.error(f"Cac bang ingest loi: {failed_tables}")
        sys.exit(1)


if __name__ == "__main__":
    main()

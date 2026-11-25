"""Job ingest dữ liệu từ Oracle sang Iceberg tầng Bronze, điều khiển bởi src/config/bronze_tables.yaml."""

import argparse
import os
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
from common.watermark import build_incremental_predicate, get_last_watermark

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "bronze_tables.yaml"
JDBC_DRIVER = "oracle.jdbc.OracleDriver"
# Ép định dạng ngày/giờ cho session Oracle JDBC để khớp với watermark.py (tránh lỗi ORA-01843)
JDBC_SESSION_INIT = (
    "ALTER SESSION SET "
    "NLS_TIMESTAMP_FORMAT='YYYY-MM-DD HH24:MI:SS.FF6' "
    "NLS_DATE_FORMAT='YYYY-MM-DD HH24:MI:SS'"
)

logger = get_logger("oracle_ingestor")


def build_jdbc_options() -> dict[str, str]:
    #Tạo kết nối tới Oracle 
    user = os.environ.get("ORACLE_APP_USER")
    password = os.environ.get("ORACLE_APP_USER_PASSWORD")
    if not user or not password:
        raise RuntimeError("Thiếu biến ORACLE_APP_USER / ORACLE_APP_USER_PASSWORD")

    host = os.environ.get("ORACLE_HOST", "oracle-db")
    port = os.environ.get("ORACLE_PORT", "1521")
    service = os.environ.get("ORACLE_SERVICE", "XEPDB1")
    return {
        "url": f"jdbc:oracle:thin:@{host}:{port}/{service}",
        "driver": JDBC_DRIVER,
        "user": user,
        "password": password,
        "sessionInitStatement": JDBC_SESSION_INIT,
    }


def read_bound(spark: SparkSession, jdbc_opts: dict[str, str], dbtable: str, column: str):
    #Phân vùng min/max trên Oracle để chia luồng đọc JDBC song song."""
    query = f'(SELECT MIN("{column}") AS "lb", MAX("{column}") AS "ub" FROM {dbtable}) bounds'
    row = spark.read.format("jdbc").options(**jdbc_opts).option("dbtable", query).load().first()
    return row["lb"], row["ub"]


def read_from_oracle(
    spark: SparkSession, table_cfg: dict, jdbc_opts: dict[str, str], batch_id: str
) -> tuple[DataFrame, object]:

    source_table = table_cfg["source_table"]
    load_mode = table_cfg.get("load_mode", "full")

    # Nếu nạp incremental: lấy watermark cũ và đẩy điều kiện WHERE xuống Oracle lọc trước
    last_watermark = None
    if load_mode == "incremental":
        last_watermark = get_last_watermark(
            spark, table_cfg["namespace"], table_cfg["name"], table_cfg["watermark_column"]
        )
        predicate = build_incremental_predicate(table_cfg["watermark_column"], last_watermark)
        where_clause = f" WHERE {predicate}" if predicate else ""
        dbtable = f"(SELECT * FROM {source_table}{where_clause}) src"
    else:
        dbtable = source_table

    reader = (
        spark.read.format("jdbc")
        .options(**jdbc_opts)
        .option("dbtable", dbtable)
        .option("fetchsize", table_cfg.get("fetch_size", 10000))
    )

    # Ép các cột Oracle NUMBER(*,0) về int thay vì Spark đọc mặc định thành Decimal(38,0)
    int_columns = table_cfg.get("int_columns")
    if int_columns:
        custom_schema = ", ".join(f"{col} int" for col in int_columns)
        reader = reader.option("customSchema", custom_schema)

    num_partitions = table_cfg.get("num_partitions", 1)
    partition_column = table_cfg.get("partition_column")
    if num_partitions > 1 and partition_column:
        # Tính biên MIN/MAX trên chính dbtable (đã gắn WHERE nếu incremental) để chia luồng sát dữ liệu
        lower_bound, upper_bound = read_bound(spark, jdbc_opts, dbtable, partition_column)
        if lower_bound is not None and upper_bound is not None:
            reader = (
                reader.option("partitionColumn", partition_column)
                .option("numPartitions", num_partitions)
                .option("lowerBound", lower_bound)
                .option("upperBound", upper_bound)
            )

    # Gắn các cột metadata phục vụ phân vùng theo ngày và truy vết batch
    enriched = reader.load().withColumns(
        {
            "_ingested_at": F.current_timestamp(),
            "_batch_id": F.lit(batch_id),
            "_source_system": F.lit("oracle"),
        }
    )
    return enriched, last_watermark


def run_table(
    spark: SparkSession,
    table_cfg: dict,
    jdbc_opts: dict[str, str],
    batch_id: str,
    record: TableRunRecord,
) -> None:
    #Thực thi ingest cho 1 bảng: đọc Oracle, cập nhật watermark/số dòng, ghi Iceberg và lưu snapshot
    name = table_cfg["name"]
    namespace = table_cfg["namespace"]
    load_mode = table_cfg.get("load_mode", "full")
    started = time.time()
    logger.info(f"[{name}] Bat dau ingest (mode={load_mode})")

    df, last_watermark = read_from_oracle(spark, table_cfg, jdbc_opts, batch_id)
    # Cache để tránh đọc lại từ Oracle nhiều lần khi đếm/lấy watermark và ghi Iceberg
    df = df.cache()
    try:
        if load_mode == "incremental":
            # Tính gộp số dòng và watermark mới nhất trong 1 lần quét
            stats = df.agg(
                F.count("*").alias("cnt"),
                F.max(table_cfg["watermark_column"]).alias("wm"),
            ).first()
            row_count = stats["cnt"]
            record.set_watermarks(last_watermark, stats["wm"] if row_count > 0 else last_watermark)
        else:
            row_count = df.count()
        record.rows_read = row_count

        # Bảng đã có dữ liệu trước đó mà không phát sinh dòng mới -> bỏ qua ghi để tránh tạo snapshot rỗng
        is_first_load = last_watermark is None
        if row_count == 0 and not is_first_load:
            logger.info(f"[{name}] Khong co dong moi, bo qua ghi Iceberg")
            record.mark_skipped()
            return

        # Ghi đè nếu chạy mode full hoặc lần nạp đầu tiên; các lần nạp incremental sau chỉ append
        overwrite = load_mode == "full" or is_first_load
        target = write_bronze(spark, df, namespace, name, overwrite=overwrite)
    finally:
        # Giải phóng cache kể cả khi skip hoặc gặp lỗi ghi
        df.unpersist()

    record.rows_written = row_count
    record.snapshot_id = latest_snapshot_id(spark, target)

    elapsed = time.time() - started
    logger.info(f"[{name}] Ghi {row_count} dong vao {target} ({elapsed:.1f}s)")


def parse_args() -> argparse.Namespace:
    #Parse tham số dòng lệnh
    parser = argparse.ArgumentParser(description="Ingest Oracle -> Iceberg bronze")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    parser.add_argument("--batch-id", default=time.strftime("%Y%m%d%H%M%S"))
    add_run_context_args(parser)
    return parser.parse_args()


def main() -> None:
    #Điểm vào chính: đọc cấu hình, ingest từng bảng, ghi audit log và báo lỗi nếu có bảng thất bại.
    args = parse_args()

    global logger
    logger = get_logger("oracle_ingestor", batch_id=args.batch_id)
    run_log = RunAuditLogger(RunContext.from_args(args, job_name="oracle_ingestor"))

    table_configs = load_table_configs(args.config)
    if not table_configs:
        logger.info("Không tìm thấy bảng trong scr/config")
        return

    jdbc_opts = build_jdbc_options()
    spark = get_spark_session(app_name="oracle_bronze_ingestor")

    failed_tables = []
    try:
        for table_cfg in table_configs:
            try:
                with run_log.track(
                    target_table=f"lakehouse.{table_cfg['namespace']}.{table_cfg['name']}",
                    source_system="oracle",
                    source_object=f"{table_cfg.get('schema', '').upper()}.{table_cfg['source_table']}",
                    load_mode=table_cfg.get("load_mode", "full"),
                ) as record:
                    run_table(spark, table_cfg, jdbc_opts, args.batch_id, record)
            except Exception:
                # Lỗi 1 bảng vẫn ghi nhận và tiếp tục chạy các bảng còn lại
                logger.exception(f"[{table_cfg['name']}] Ingest loi")
                failed_tables.append(table_cfg["name"])
    finally:
        # Luôn ghi run log trước khi dừng SparkSession, kể cả khi có bảng lỗi
        run_log.flush(spark)
        spark.stop()

    if failed_tables:
        # Thoát mã lỗi 1 để Airflow nhận biết task thất bại
        logger.error(f"Cac bang ingest loi: {failed_tables}")
        sys.exit(1)


if __name__ == "__main__":
    main()

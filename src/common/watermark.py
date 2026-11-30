from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from common.logger import get_logger

logger = get_logger(__name__)

ORACLE_TIMESTAMP_FORMAT = "YYYY-MM-DD HH24:MI:SS.FF6"

def get_last_watermark(spark: SparkSession, namespace: str, table_name: str, watermark_column: str):
    """Lấy mốc dữ liệu mới nhất (MAX của cột watermark) trong bảng Iceberg đích.
    Trả về None nếu bảng chưa tồn tại hoặc rỗng trong lần nạp dữ liệu đầu tiên.
    """
    full_table = f"lakehouse.{namespace}.{table_name}"

    try:
        row = spark.table(full_table).selectExpr(f"max({watermark_column}) as wm").first()
    except AnalysisException:
        logger.info(f"Bảng {full_table} không tồn tại")
        return None

    value = row["wm"] if row else None
    logger.info(f"Watermark hiện tại của bảng {full_table}.{watermark_column}: {value}")
    return value


def get_last_watermark_by_source(
    spark: SparkSession,
    tables: str | list[str],
    source_system: str,
    watermark_column: str = "_ingested_at",
):
    """Lấy MAX(watermark_column) cho 1 `_source_system` trên 1 hoặc nhiều bảng (vd Silver + Quarantine).
    Trả về None nếu bảng chưa tồn tại hoặc chưa có dữ liệu của nguồn đó.
    """
    table_list = [tables] if isinstance(tables, str) else list(tables)
    watermarks = []
    for full_table in table_list:
        try:
            row = (
                spark.table(full_table)
                .filter(F.col("_source_system") == source_system)
                .agg(F.max(watermark_column).alias("wm"))
                .first()
            )
        except AnalysisException:
            continue
        if row and row["wm"] is not None:
            watermarks.append(row["wm"])

    value = max(watermarks) if watermarks else None
    logger.info(f"Watermark [{source_system}] trên {table_list}.{watermark_column}: {value}")
    return value


def get_table_max(spark: SparkSession, full_table: str, column: str):
    """MAX(column) của 1 bảng Iceberg (tên đầy đủ catalog.namespace.table).
    Trả về None nếu bảng chưa tồn tại hoặc rỗng.
    """
    try:
        row = spark.table(full_table).agg(F.max(column).alias("wm")).first()
    except AnalysisException:
        logger.info(f"Bảng {full_table} không tồn tại")
        return None

    value = row["wm"] if row else None
    logger.info(f"Watermark {full_table}.{column}: {value}")
    return value


def build_incremental_predicate(watermark_column: str, last_value) -> str | None:
    """Tạo điều kiện WHERE đọc bản ghi mới hơn `last_value` từ Oracle.
    Trả về None nếu chưa có mốc.
    """
    if last_value is None:
        return None

    value = last_value.strftime("%Y-%m-%d %H:%M:%S.%f")
    return f'"{watermark_column}" > TO_TIMESTAMP(\'{value}\', \'{ORACLE_TIMESTAMP_FORMAT}\')'

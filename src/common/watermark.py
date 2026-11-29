from pyspark.sql import SparkSession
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


def build_incremental_predicate(watermark_column: str, last_value) -> str | None:
    """Tạo điều kiện WHERE đọc bản ghi mới hơn `last_value` từ Oracle.
    Trả về None nếu chưa có mốc.
    """
    if last_value is None:
        return None

    value = last_value.strftime("%Y-%m-%d %H:%M:%S.%f")
    return f'"{watermark_column}" > TO_TIMESTAMP(\'{value}\', \'{ORACLE_TIMESTAMP_FORMAT}\')'

"""Tìm giá trị watermark đã xử lý đến đâu, rồi dùng giá trị đó để lần sau chỉ đọc các dòng mới hơn"""

from datetime import date, timedelta
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.logger import get_logger

logger = get_logger(__name__)

#Lấy giá trị thời điểm lớn nhất của một cột
def get_table_max(spark: SparkSession, full_table: str, column: str, condition: str = "true"):
    if not spark.catalog.tableExists(full_table):
        logger.info(f"Chưa có bảng {full_table}")
        return None

    value = spark.table(full_table).filter(condition).selectExpr(f"max({column})").first()[0]
    logger.info(f"Mốc đã nạp của {full_table}.{column}: {value}")
    return value

#Lấy mốc mới nhất
def get_last_watermark(spark: SparkSession, full_table: str, watermark_column: str, source_system: str):
    return get_table_max(spark, full_table, watermark_column, f"_source_system = '{source_system}'")

#Lấy mốc của bảng Silver
def get_silver_watermarks(spark: SparkSession, silver_table: str, quarantine_table: str, watermark_column: str) -> dict:
    columns = ["_source_system", watermark_column]
    loaded = []  # các dòng đã xử lý: dòng đúng (Silver) + dòng lỗi của bảng này (Quarantine)
    if spark.catalog.tableExists(silver_table):
        loaded.append(spark.table(silver_table).select(*columns))
    if spark.catalog.tableExists(quarantine_table):
        this_table = F.col("table_rejects") == silver_table.split(".")[-1]
        loaded.append(spark.table(quarantine_table).filter(this_table).select(*columns))
    if not loaded:
        return {}

    all_loaded = reduce(DataFrame.unionByName, loaded)
    per_source = all_loaded.groupBy("_source_system").agg(F.max(watermark_column).alias("watermark")).collect()

    watermarks = {row["_source_system"]: row["watermark"] for row in per_source if row["watermark"] is not None}
    logger.info(f"Mốc đã nạp của {silver_table}.{watermark_column} theo nguồn: {watermarks}")
    return watermarks


# lấy dòng mới trong oracle
def build_incremental_predicate(watermark_column: str, last_value) -> str | None:
    if last_value is None:
        return None
    value = last_value.strftime("%Y-%m-%d %H:%M:%S.%f")
    return f"\"{watermark_column}\" > TO_TIMESTAMP('{value}', 'YYYY-MM-DD HH24:MI:SS.FF6')"


# Điều kiện Oracle lấy các dòng trong một khoảng ngày (dùng khi xử lý lại)
def build_window_predicate(watermark_column: str, from_date: date, to_date: date) -> str:
    """Lấy trọn các ngày từ from_date đến hết to_date, theo giá trị lưu trong Oracle.

    Vd ("updated_at", 2026-12-05, 2026-12-06)
       -> "updated_at" >= DATE '2026-12-05' AND "updated_at" < DATE '2026-12-07'
    """
    day_after = to_date + timedelta(days=1)
    return (f"\"{watermark_column}\" >= DATE '{from_date.isoformat()}' "
            f"AND \"{watermark_column}\" < DATE '{day_after.isoformat()}'")

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.logger import get_logger

logger = get_logger(__name__)

# Ghi dữ liệu vào tầng bronze
def write_bronze(spark: SparkSession, df: DataFrame, namespace: str, table_name: str, overwrite: bool) -> str:

    target = f"lakehouse.{namespace}.{table_name}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{namespace}")

    if overwrite:
        df.writeTo(target).partitionedBy(F.days("_ingested_at")).createOrReplace()
    else:
        df.writeTo(target).append()
    return target

# Lấy snapshot_id mới nhất của bảng Iceberg để ghi run log
def latest_snapshot_id(spark: SparkSession, full_table: str) -> int | None:

    try:
        row = spark.sql(
            f"SELECT snapshot_id FROM {full_table}.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).first()
    except Exception:
        logger.warning(f"Không tìm thấy snapshot_id mới nhất {full_table}", exc_info=True)
        return None
    return row["snapshot_id"] if row else None

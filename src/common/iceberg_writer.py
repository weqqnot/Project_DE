from uuid import uuid4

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

# Ghi dữ liệu vào tầng silver

def merge_silver(spark: SparkSession, df: DataFrame, target_table: str, key_cols: str | list[str], update_ts_col: str | None = "updated_at") -> str:
    keys = [key_cols] if isinstance(key_cols, str) else list(key_cols)
    target_cols = spark.table(target_table).columns
    if "_silver_updated_at" in target_cols and "_silver_updated_at" not in df.columns:
        df = df.withColumn("_silver_updated_at", F.current_timestamp())

    on_clause = " AND ".join(f"target.{c} = source.{c}" for c in keys)
    ts_cond = (
        f" AND (source.{update_ts_col} >= target.{update_ts_col} OR target.{update_ts_col} IS NULL)"
        if update_ts_col
        else ""
    )

    view = f"_merge_src_{uuid4().hex[:8]}"
    df.select(*target_cols).createOrReplaceTempView(view)
    try:
        spark.sql(
            f"""
            MERGE INTO {target_table} AS target
            USING {view} AS source
            ON {on_clause}
            WHEN MATCHED{ts_cond} THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    finally:
        spark.catalog.dropTempView(view)

    return target_table


def write_quarantine(spark: SparkSession, df: DataFrame, quarantine_table: str) -> str:
    """Ghi APPEND bản ghi vi phạm DQ vào bảng Quarantine (đã có DDL từ silver_ddl.py)."""
    target_cols = spark.table(quarantine_table).columns
    if "_quarantined_at" in target_cols and "_quarantined_at" not in df.columns:
        df = df.withColumn("_quarantined_at", F.current_timestamp())
    df.select(*target_cols).writeTo(quarantine_table).append()
    return quarantine_table


# Ghi dữ liệu vào tầng gold

def overwrite_table(spark: SparkSession, df: DataFrame, target_table: str) -> str:
    """Thay toàn bộ dữ liệu bảng trong 1 snapshot; khác createOrReplace là giữ nguyên DDL (comment, partition, properties)."""
    target_cols = spark.table(target_table).columns
    df.select(*target_cols).writeTo(target_table).overwrite(F.lit(True))
    return target_table


def merge_gold(
    spark: SparkSession,
    df: DataFrame,
    target_table: str,
    key_cols: str | list[str],
    update_ts_col: str | None = None,
    preserve_cols: tuple[str, ...] = (),
    update_exprs: dict[str, str] | None = None,
) -> str:
    """MERGE phần dữ liệu mới vào bảng Gold.

    - Bảng đích rỗng (lần nạp đầu) -> append, tránh MERGE phải join toàn bộ dữ liệu.
    - preserve_cols: cột giữ nguyên giá trị cũ khi UPDATE (vd giá chụp BR-05).
    - update_exprs: biểu thức SQL thay cho `source.<cột>` khi UPDATE, được tham chiếu `target.<cột>`.
    """
    keys = [key_cols] if isinstance(key_cols, str) else list(key_cols)
    target_cols = spark.table(target_table).columns
    df = df.select(*target_cols)

    if spark.table(target_table).limit(1).count() == 0:
        df.writeTo(target_table).append()
        return target_table

    update_exprs = update_exprs or {}
    set_clause = ", ".join(
        f"target.{c} = {update_exprs.get(c, f'source.{c}')}"
        for c in target_cols
        if c not in keys and c not in preserve_cols
    )
    on_clause = " AND ".join(f"target.{c} = source.{c}" for c in keys)
    ts_cond = f" AND source.{update_ts_col} > target.{update_ts_col}" if update_ts_col else ""

    view = f"_merge_src_{uuid4().hex[:8]}"
    df.createOrReplaceTempView(view)
    try:
        spark.sql(
            f"""
            MERGE INTO {target_table} AS target
            USING {view} AS source
            ON {on_clause}
            WHEN MATCHED{ts_cond} THEN UPDATE SET {set_clause}
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    finally:
        spark.catalog.dropTempView(view)

    return target_table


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

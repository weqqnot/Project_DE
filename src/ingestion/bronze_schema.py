"""Chuẩn hóa schema tầng Bronze, dùng chung cho oracle_ingestor và csv_ingestor."""

from pathlib import Path

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from common.config_loader import load_yaml
from common.logger import get_logger

logger = get_logger(__name__)

SCHEMA_CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "bronze_schemas.yaml"
# Cột metadata chỉ nguồn file mới có; nguồn database để NULL
FILE_ONLY_METADATA = ["_source_file", "_file_date"]
# Thứ tự cột metadata ở cuối mọi bảng Bronze
METADATA_COLUMNS = ["_ingested_at", "_batch_code", "_batch_id", "_source_system", *FILE_ONLY_METADATA]
CAST_FAILURE_PREFIX = "__cast_fail__"


def load_bronze_schema(entity: str) -> dict[str, str]:
    """Đọc schema (tên cột -> kiểu Spark SQL) của 1 thực thể, vd 'customers'."""
    return load_yaml(SCHEMA_CONFIG_PATH)[entity]


def conform_to_schema(df: DataFrame, schema: dict[str, str], column_defaults: dict | None = None) -> DataFrame:
    """Ép kiểu, sắp thứ tự cột theo schema. Cột thiếu: lấy giá trị mặc định, không có thì báo lỗi.
    Cột ngoài schema: giữ lại phía sau và cảnh báo."""
    defaults = column_defaults or {}
    missing = [c for c in schema if c not in df.columns and c not in defaults]
    if missing:
        raise ValueError(f"Nguồn thiếu cột bắt buộc theo bronze_schemas.yaml: {missing}")

    passthrough = [c for c in df.columns if c not in schema]
    extras = [c for c in passthrough if not c.startswith("_")]
    if extras:
        logger.warning(f"Cột nguồn chưa khai báo trong bronze_schemas.yaml (giữ nguyên kiểu): {extras}")

    typed = [(F.col(c) if c in df.columns else F.lit(defaults[c])).cast(t).alias(c) for c, t in schema.items()]
    return df.select(*typed, *passthrough)


def cast_failure_aggs(df: DataFrame, schema: dict[str, str]) -> list[Column]:
    """Biểu thức đếm số giá trị khác NULL ở nguồn nhưng thành NULL sau khi CAST."""
    return [
        F.sum((F.col(c).isNotNull() & F.col(c).cast(t).isNull()).cast("int")).alias(CAST_FAILURE_PREFIX + c)
        for c, t in schema.items()
        if c in df.columns and t != "string"
    ]


def extract_cast_failures(stats_row) -> dict[str, int]:
    """Lấy các cột có lỗi ép kiểu (> 0) từ kết quả của `cast_failure_aggs`."""
    return {
        k.removeprefix(CAST_FAILURE_PREFIX): v
        for k, v in stats_row.asDict().items()
        if k.startswith(CAST_FAILURE_PREFIX) and v
    }


def add_bronze_metadata(df: DataFrame, batch_id: str, batch_code: str, source_system: str) -> DataFrame:
    """Gắn các cột metadata vào cuối bảng; cột riêng của nguồn file giữ nguyên nếu đã có."""
    data_columns = [c for c in df.columns if c not in METADATA_COLUMNS]
    return df.withColumns({
        "_ingested_at": F.current_timestamp(),
        "_batch_code": F.lit(batch_code),
        "_batch_id": F.lit(batch_id),
        "_source_system": F.lit(source_system),
        **{c: F.lit(None).cast("string") for c in FILE_ONLY_METADATA if c not in df.columns},
    }).select(*data_columns, *METADATA_COLUMNS)

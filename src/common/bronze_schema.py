"""Chuẩn hóa schema tầng Bronze dùng chung cho oracle_ingestor và csv_ingestor.

- `conform_to_schema`: ép kiểu cột dữ liệu theo src/config/bronze_schemas.yaml, bổ sung cột
  thiếu bằng giá trị mặc định (vd: CSV không có is_deleted -> false) và sắp đúng thứ tự cột.
- `add_bronze_metadata`: gắn đủ bộ cột metadata theo thiết kế, đảm bảo bảng *_db và *_csv
  có cùng cấu trúc để Silver hợp nhất bằng unionByName.
"""

from pathlib import Path

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from common.config_loader import load_yaml
from common.logger import get_logger

logger = get_logger(__name__)

SCHEMA_CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "bronze_schemas.yaml"

# Thứ tự cột metadata ở cuối mọi bảng Bronze (theo sheet *_bronze)
METADATA_COLUMNS = ["_ingested_at", "_batch_code", "_batch_id", "_source_system", "_source_file", "_file_date"]
# Cột metadata chỉ có ý nghĩa với nguồn file; nguồn database để NULL
FILE_ONLY_METADATA = ["_source_file", "_file_date"]
# Tiền tố alias cho các cột đếm lỗi ép kiểu trong cùng 1 lượt agg
CAST_FAILURE_PREFIX = "__cast_fail__"


def load_bronze_schema(entity: str) -> dict[str, str]:
    """Đọc schema (tên cột -> kiểu Spark SQL) của 1 thực thể, vd 'customers'."""
    schemas = load_yaml(SCHEMA_CONFIG_PATH)
    if entity not in schemas:
        raise KeyError(f"Không có schema '{entity}' trong {SCHEMA_CONFIG_PATH.name}")
    return schemas[entity]


def conform_to_schema(df: DataFrame, schema: dict[str, str], column_defaults: dict | None = None) -> DataFrame:
    """Ép kiểu và sắp thứ tự cột theo schema Bronze.

    - Cột có trong nguồn: CAST sang kiểu khai báo.
    - Cột thiếu trong nguồn nhưng có giá trị mặc định: thêm cột hằng (vd is_deleted = false).
    - Cột thiếu và không có mặc định: báo lỗi để phát hiện sớm nguồn đổi cấu trúc.
    - Cột nguồn ngoài schema: giữ lại phía sau và log cảnh báo (không âm thầm bỏ dữ liệu).
    """
    column_defaults = column_defaults or {}
    missing = [c for c in schema if c not in df.columns and c not in column_defaults]
    if missing:
        raise ValueError(f"Nguồn thiếu cột bắt buộc theo bronze_schemas.yaml: {missing}")

    typed = [
        (F.col(c) if c in df.columns else F.lit(column_defaults[c])).cast(dtype).alias(c)
        for c, dtype in schema.items()
    ]
    passthrough = [c for c in df.columns if c not in schema]
    extras = [c for c in passthrough if not c.startswith("_")]
    if extras:
        logger.warning(f"Cột nguồn chưa khai báo trong bronze_schemas.yaml (giữ nguyên kiểu): {extras}")
    return df.select(*typed, *passthrough)


def cast_failure_aggs(df: DataFrame, schema: dict[str, str]) -> list[Column]:
    """Biểu thức agg đếm số giá trị khác NULL ở nguồn nhưng thành NULL sau khi CAST.

    Gộp vào cùng lượt agg đếm dòng để không phải quét dữ liệu thêm lần nữa.
    """
    return [
        F.sum(F.when(F.col(c).isNotNull() & F.col(c).cast(dtype).isNull(), 1).otherwise(0)).alias(
            f"{CAST_FAILURE_PREFIX}{c}"
        )
        for c, dtype in schema.items()
        if c in df.columns and dtype != "string"
    ]


def extract_cast_failures(stats_row) -> dict[str, int]:
    """Lấy các cột có lỗi ép kiểu (> 0) từ kết quả agg của `cast_failure_aggs`."""
    return {
        key[len(CAST_FAILURE_PREFIX):]: value
        for key, value in stats_row.asDict().items()
        if key.startswith(CAST_FAILURE_PREFIX) and value
    }


def add_bronze_metadata(df: DataFrame, batch_id: str, batch_code: str, source_system: str) -> DataFrame:
    """Gắn bộ cột metadata Bronze và đặt chúng ở cuối bảng theo đúng thứ tự thiết kế.

    `_source_file` / `_file_date` giữ nguyên nếu ingestor đã tạo (nguồn CSV), ngược lại để NULL.
    """
    columns = {
        "_ingested_at": F.current_timestamp(),
        "_batch_code": F.lit(batch_code),
        "_batch_id": F.lit(batch_id),
        "_source_system": F.lit(source_system),
    }
    for col in FILE_ONLY_METADATA:
        if col not in df.columns:
            columns[col] = F.lit(None).cast("string")

    df = df.withColumns(columns)
    data_columns = [c for c in df.columns if c not in METADATA_COLUMNS]
    return df.select(*data_columns, *METADATA_COLUMNS)

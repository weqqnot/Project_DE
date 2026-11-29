"""Kiểm tra chất lượng dữ liệu (DQ) tầng Silver.

Cách dùng trong base_silver:
    df = tag_raw(bronze_df, natural_keys, "lakehouse.bronze.sales_db")  # ngay sau khi đọc Bronze
    df = transform(df)                                                   # chuẩn hóa, đổi tên cột
    log_violations(df, RULES)                                            # đếm vi phạm mọi luật
    valid, rejects = split_by_rules(df, RULES)  # ERROR -> rejects (khớp DDL quarantine), WARN chỉ log

Luật viết theo kiểu `fail_when`: biểu thức TRUE = dòng vi phạm, NULL = không vi phạm.
"""

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from common.logger import get_logger

logger = get_logger(__name__)

ERROR = "ERROR"  # vi phạm -> dòng vào quarantine
WARN = "WARN"    # vi phạm -> chỉ log, dòng vẫn vào Silver

_FAILED = "__dq_failed"
_FAILED_TYPE = "struct<code:string,reason:string>"


@dataclass(frozen=True)
class Rule:
    code: str         
    reason: str       
    fail_when: Column 
    severity: str = ERROR


def not_null(code: str, *cols: str) -> list[Rule]:
    """Sinh 1 luật NOT NULL cho mỗi cột."""
    return [Rule(code, f"{c} is null", F.col(c).isNull()) for c in cols]


def tag_raw(df: DataFrame, natural_keys: list[str], source_table: str) -> DataFrame:
    """Giữ khóa tự nhiên + bản ghi Bronze gốc (JSON) trước khi transform làm đổi tên/giá trị cột."""
    return df.withColumns({
        "_natural_key": F.to_json(F.struct(*natural_keys)),
        "_raw_payload": F.to_json(F.struct(*df.columns), {"ignoreNullFields": "false"}),
        "_source_table": F.lit(source_table),
    })


def split_by_rules(df: DataFrame, rules: list[Rule]) -> tuple[DataFrame, DataFrame]:
    """Tách (valid, rejects) theo các luật ERROR trong 1 lượt quét."""
    checks = [
        F.when(r.fail_when, F.struct(F.lit(r.code).alias("code"), F.lit(r.reason).alias("reason")))
        for r in rules
        if r.severity == ERROR
    ] or [F.lit(None).cast(_FAILED_TYPE)]

    flagged = df.withColumn(_FAILED, F.filter(F.array(*checks), lambda x: x.isNotNull()))
    is_bad = F.size(_FAILED) > 0

    valid = flagged.filter(~is_bad).drop(_FAILED)
    rejects = flagged.filter(is_bad).select(
        F.col("_source_table").alias("source_table"),
        "_source_system",
        "_source_file",
        F.col("_natural_key").alias("natural_key"),
        F.array_join(F.array_distinct(F.col(f"{_FAILED}.code")), ",").alias("dq_rule_ids"),
        F.array_join(F.transform(_FAILED, lambda x: F.concat_ws(": ", x.code, x.reason)), "; ").alias("error_reasons"),
        F.col("_raw_payload").alias("raw_payload"),
        "_ingested_at",
        "_batch_code",
        "_batch_id",
    )
    return valid, rejects


def log_violations(df: DataFrame, rules: list[Rule]) -> dict[str, int]:
    """Đếm số dòng vi phạm từng luật (cả ERROR lẫn WARN) trong 1 lượt agg và log ra."""
    if not rules:
        return {}
    row = df.agg(*[F.sum(F.when(r.fail_when, 1).otherwise(0)).alias(f"r{i}") for i, r in enumerate(rules)]).first()

    result = {}
    for i, r in enumerate(rules):
        count = row[f"r{i}"] or 0
        result[f"{r.code}: {r.reason}"] = count
        if count:
            logger.warning(f"[{r.severity}] {r.code} {r.reason}: {count} dòng")
    return result

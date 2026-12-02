from functools import reduce

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from common.dq import Rule, log_violations, split_by_rules, tag_raw
from common.dq_audit import ERROR, WARN, DqAuditLogger
from common.iceberg_writer import latest_snapshot_id, merge_silver, write_quarantine
from common.logger import get_logger
from common.run_audit import RunAuditLogger
from common.watermark import get_last_watermark_by_source
from transform.silver_ddl import ensure_quarantine_table, ensure_silver_table

logger = get_logger(__name__)

DUP_COUNT = "_dup_count"  # số phiên bản cùng (nguồn, khóa tự nhiên) trong batch, gắn ở dedup()


class BaseSilver:
    @property
    def rules(self) -> list[Rule]:
        """Luật DQ của bảng (lớp con override). Tạo lúc chạy vì F.col() cần SparkContext đang hoạt động."""
        return []

    def __init__(self, spark: SparkSession, cfg: dict):
        self.spark = spark
        self.cfg = cfg
        self.target = f"{cfg['catalog']}.{cfg['target_space']}.{cfg['name']}"
        self.quarantine = f"{cfg['catalog']}.{cfg['quarantine_space']}.{cfg['quarantine_table']}"

    def transform(self, df: DataFrame) -> DataFrame:
        """Chuẩn hóa + sinh cột Silver (gồm primary_key). Phải giữ lại các cột metadata `_*`."""
        raise NotImplementedError

    def read_bronze(self) -> tuple[DataFrame | None, dict]:
        """Đọc phần mới (> watermark) của từng bảng Bronze nguồn rồi gộp lại."""
        wm_col = self.cfg["watermark_column"]
        parts, watermarks = [], {}
        for src in self.cfg["source"]:
            table = f"{self.cfg['catalog']}.{self.cfg['source_space']}.{src['table']}"
            # Mốc tính trên cả Silver lẫn Quarantine để dòng đã bị reject không bị đọc lại
            last = get_last_watermark_by_source(self.spark, [self.target, self.quarantine], src["source_system"], wm_col)
            watermarks[src["source_system"]] = str(last)
            try:
                df = self.spark.table(table)
            except AnalysisException:
                logger.warning(f"Bỏ qua {table}: bảng Bronze chưa tồn tại")
                continue
            if last is not None:
                df = df.filter(F.col(wm_col) > F.lit(last))
            parts.append(tag_raw(df, self.cfg["natural_keys"], table))
        return (reduce(DataFrame.unionByName, parts) if parts else None), watermarks

    def dedup(self, df: DataFrame) -> DataFrame:
        """Giữ bản mới nhất cho mỗi (nguồn, khóa tự nhiên) vì Bronze chỉ append.
        Gắn thêm cột DUP_COUNT (số phiên bản của khóa trong batch) cho check DQ-02, không tốn thêm shuffle."""
        order = [F.col(c).desc_nulls_last() for c in self.cfg["dedup_order_by"]]
        key = Window.partitionBy("_source_system", *self.cfg["natural_keys"])
        return (
            df.withColumn("_rn", F.row_number().over(key.orderBy(*order)))
            .withColumn(DUP_COUNT, F.count(F.lit(1)).over(key))
            .filter("_rn = 1")
            .drop("_rn")
        )

    def _dq_checks(self, dq: DqAuditLogger, df: DataFrame, valid: DataFrame, stats, n_rejects: int) -> None:
        """DQ-02 trùng khóa + DQ-08 / DQ-10 completeness cho batch vừa xử lý."""
        cfg, t, n = self.cfg, self.target, stats["n"]
        check = dict(layer="silver", table_name=t)

        # DQ-02: Bronze có nhiều phiên bản cùng khóa trong batch -> dedup giữ bản mới nhất (thường là cập nhật, chỉ WARN)
        dup_rows = stats["dup_rows"] or 0
        samples = ([r[0] for r in df.filter(F.col(DUP_COUNT) > 1).select("_natural_key").limit(20).collect()]
                   if dup_rows else None)
        dq.add(**check, rule_code="DQ-02", check_name="duplicate_in_batch", severity=WARN,
               metric_name="duplicate_rows_removed", actual=dup_rows, rows_checked=n + dup_rows, rows_failed=dup_rows,
               sample_failed_keys=samples,
               details=f"{stats['dup_keys'] or 0} khóa có nhiều phiên bản; giữ bản mới nhất theo {cfg['dedup_order_by']}")

        # 1 lần join các khóa vừa ghi với bảng đích: thiếu (DQ-08) hoặc trùng (DQ-02)
        pk = cfg["primary_key"]
        touched = valid.select(pk).distinct()
        target_keys = self.spark.table(t).select(F.col(pk).alias("_t_pk"))
        per_key = (touched.join(target_keys, F.col(pk) == F.col("_t_pk"), "left")
                   .groupBy(pk).agg(F.count("_t_pk").alias("_n")))
        res = per_key.agg(F.count("*").alias("keys"),
                          F.sum(F.when(F.col("_n") == 0, 1).otherwise(0)).alias("missing"),
                          F.sum(F.when(F.col("_n") > 1, 1).otherwise(0)).alias("dup")).first()
        keys = res["keys"] or 0
        dq.add(**check, rule_code="DQ-02", check_name="duplicate_pk_in_target", severity=ERROR,
               metric_name="duplicate_keys", actual=res["dup"] or 0, rows_checked=keys, rows_failed=res["dup"] or 0,
               details=f"Khóa {pk} của {keys} dòng vừa MERGE phải duy nhất trong {t}")
        dq.add(**check, rule_code="DQ-08", check_name="batch_keys_in_target", severity=ERROR,
               metric_name="missing_keys", actual=res["missing"] or 0, expected=0, rows_checked=keys,
               rows_failed=res["missing"] or 0,
               details=f"Batch: đọc {n} dòng (sau dedup) = hợp lệ {n - n_rejects} + quarantine {n_rejects}")

        # DQ-10: tỷ lệ NULL các cột không bắt buộc (cột bắt buộc đã chặn ở DQ-01)
        threshold = cfg.get("null_ratio_warn", 0.05)
        for c in cfg.get("completeness_columns") or []:
            nulls = stats[f"_null_{c}"] or 0
            ratio = round(nulls / n, 4) if n else 0.0
            dq.add(**check, rule_code="DQ-10", check_name=f"null_ratio_{c}", severity=WARN, metric_name="null_ratio",
                   actual=ratio, expected=threshold, rows_checked=n, rows_failed=nulls, passed=ratio <= threshold,
                   details=f"{nulls}/{n} dòng NULL ở cột {c} (ngưỡng {threshold:.0%})")

    def run(self, run_log: RunAuditLogger, dq_log: DqAuditLogger | None = None) -> None:
        cfg = self.cfg
        dq = dq_log or DqAuditLogger(run_log.ctx, cfg["catalog"])
        sources = ", ".join(s["table"] for s in cfg["source"])
        with run_log.track(self.target, "iceberg", sources, cfg["write_mode"]) as rec:
            ensure_silver_table(self.spark, cfg["name"], cfg["catalog"], cfg["target_space"])
            ensure_quarantine_table(self.spark, cfg["quarantine_table"], cfg["catalog"], cfg["quarantine_space"])

            bronze, watermarks = self.read_bronze()
            if bronze is None:
                rec.mark_skipped()
                return

            df = self.transform(self.dedup(bronze)).persist()
            try:
                # 1 lượt agg: số dòng, watermark, số dòng trùng bị dedup loại (DQ-02), số NULL từng cột (DQ-10)
                stats = df.agg(
                    F.count("*").alias("n"),
                    F.max(cfg["watermark_column"]).alias("wm"),
                    F.sum(F.col(DUP_COUNT) - 1).alias("dup_rows"),
                    F.sum(F.when(F.col(DUP_COUNT) > 1, 1).otherwise(0)).alias("dup_keys"),
                    *[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"_null_{c}")
                      for c in cfg.get("completeness_columns") or []],
                ).first()
                rec.rows_read = stats["n"]
                rec.set_watermarks(watermarks, stats["wm"])
                if stats["n"] == 0:
                    rec.mark_skipped()
                    return

                log_violations(df, self.rules)
                valid, rejects = split_by_rules(df, self.rules)
                n_rejects = rejects.count()

                # MERGE trước: nếu ghi Quarantine trước rồi MERGE lỗi, watermark sẽ vượt qua các dòng hợp lệ
                merge_silver(self.spark, valid, self.target, cfg["primary_key"], cfg["merged_timestamp_col"])
                if n_rejects:
                    write_quarantine(self.spark, rejects, self.quarantine)

                rec.rows_written = stats["n"] - n_rejects
                rec.snapshot_id = latest_snapshot_id(self.spark, self.target)
                logger.info(f"{self.target}: đọc {stats['n']}, ghi {rec.rows_written}, quarantine {n_rejects}")

                self._dq_checks(dq, df, valid, stats, n_rejects)
                dq.raise_if_failed(self.target)  # dữ liệu đã ghi nhưng task FAILED -> bảng phụ thuộc không chạy
            finally:
                df.unpersist()

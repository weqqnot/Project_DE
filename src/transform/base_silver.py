from functools import reduce

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from common.dq import Rule, log_violations, split_by_rules, tag_raw
from common.dq_audit import DQAuditLogger
from common.iceberg_writer import latest_snapshot_id, merge_silver, write_quarantine
from common.logger import get_logger
from common.run_audit import RunAuditLogger
from common.watermark import get_last_watermark_by_source
from transform.silver_ddl import ensure_quarantine_table, ensure_silver_table

logger = get_logger(__name__)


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
        """Giữ bản mới nhất cho mỗi (nguồn, khóa tự nhiên) vì Bronze chỉ append."""
        order = [F.col(c).desc_nulls_last() for c in self.cfg["dedup_order_by"]]
        w = Window.partitionBy("_source_system", *self.cfg["natural_keys"]).orderBy(*order)
        return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

    def run(self, run_log: RunAuditLogger, dq_logger: DQAuditLogger | None = None) -> None:
        cfg = self.cfg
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
                stats = df.agg(F.count("*").alias("n"), F.max(cfg["watermark_column"]).alias("wm")).first()
                rec.rows_read = stats["n"]
                rec.set_watermarks(watermarks, stats["wm"])
                if stats["n"] == 0:
                    rec.mark_skipped()
                    return

                violations = log_violations(df, self.rules)

                # Ghi kết quả DQ check vào audit.dq_check_results
                if dq_logger is not None and self.rules:
                    dq_logger.record_checks(self.target, self.rules, violations, stats["n"])

                valid, rejects = split_by_rules(df, self.rules)
                n_rejects = rejects.count()

                # MERGE trước: nếu ghi Quarantine trước rồi MERGE lỗi, watermark sẽ vượt qua các dòng hợp lệ
                merge_silver(self.spark, valid, self.target, cfg["primary_key"], cfg["merged_timestamp_col"])
                if n_rejects:
                    write_quarantine(self.spark, rejects, self.quarantine)

                rec.rows_written = stats["n"] - n_rejects
                rec.snapshot_id = latest_snapshot_id(self.spark, self.target)
                logger.info(f"{self.target}: đọc {stats['n']}, ghi {rec.rows_written}, quarantine {n_rejects}")
            finally:
                df.unpersist()

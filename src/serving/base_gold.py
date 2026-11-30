"""Khung chung Silver -> Gold. Mỗi bảng kế thừa BaseGold và chỉ viết build():

    class DimStores(BaseGold):
        def build(self, rec):
            return self.read("silver.stores").select(...)

Luồng run(): đảm bảo DDL -> build() -> gắn _gold_loaded_at -> ghi theo write_mode -> ghi audit.
- write_mode = overwrite: build() trả toàn bộ bảng, ghi đè trong 1 snapshot (giữ DDL).
- write_mode = merge: build() chỉ trả phần mới theo watermark và tự gán rec.rows_read;
  trả None khi không có gì mới -> SKIPPED. Lớp con khai báo preserve_on_update / update_exprs nếu cần.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.iceberg_writer import latest_snapshot_id, merge_gold, overwrite_table
from common.logger import get_logger
from common.run_audit import RunAuditLogger, TableRunRecord
from serving.gold_ddl import ensure_gold_table

logger = get_logger(__name__)


class BaseGold:
    # Chỉ dùng khi write_mode = merge (chuỗi SQL, không phải Column -> khai báo ở mức class được)
    preserve_on_update: tuple[str, ...] = ()
    update_exprs: dict[str, str] = {}

    def __init__(self, spark: SparkSession, cfg: dict):
        self.spark = spark
        self.cfg = cfg
        self.target = f"{cfg['catalog']}.{cfg['target_space']}.{cfg['name']}"

    def read(self, name: str) -> DataFrame:
        """Đọc bảng '<namespace>.<bảng>' trong cùng catalog, vd 'silver.sales', 'gold.fact_sales'."""
        return self.spark.table(f"{self.cfg['catalog']}.{name}")

    def build(self, rec: TableRunRecord) -> DataFrame | None:
        """Trả DataFrame đúng cột của bảng Gold (trừ _gold_loaded_at); None = không có gì để ghi."""
        raise NotImplementedError

    def run(self, run_log: RunAuditLogger) -> None:
        cfg = self.cfg
        with run_log.track(self.target, "iceberg", ", ".join(cfg["sources"]), cfg["write_mode"]) as rec:
            ensure_gold_table(self.spark, cfg["name"], cfg["catalog"], cfg["target_space"])

            df = self.build(rec)
            if df is None:
                rec.mark_skipped()
                return
            df = df.withColumn("_gold_loaded_at", F.current_timestamp())

            if cfg["write_mode"] == "merge":
                merge_gold(self.spark, df, self.target, cfg["primary_key"], cfg.get("watermark_column"),
                           self.preserve_on_update, self.update_exprs)
                rec.rows_written = rec.rows_read
            else:
                overwrite_table(self.spark, df, self.target)
                # count(*) không filter được Iceberg trả từ metadata, không quét lại dữ liệu
                rec.rows_written = rec.rows_read = self.spark.table(self.target).count()

            rec.snapshot_id = latest_snapshot_id(self.spark, self.target)
            logger.info(f"{self.target}: ghi {rec.rows_written} dòng ({cfg['write_mode']})")

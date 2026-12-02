"""Khung chung Silver -> Gold. Mỗi bảng kế thừa BaseGold và chỉ viết build():

    class DimStores(BaseGold):
        def build(self, rec):
            return self.read("silver.stores").select(...)

Luồng run(): đảm bảo DDL -> build() -> gắn _gold_loaded_at -> ghi theo write_mode -> DQ -> ghi audit.
- write_mode = upsert (dim): build() trả toàn bộ bảng; chỉ dòng MỚI hoặc KHÁC bảng đích (so mọi cột trừ
  _gold_loaded_at) mới được MERGE. Không có gì đổi -> SKIPPED, không sinh snapshot.
- write_mode = merge (fact): build() chỉ trả phần mới theo watermark và tự gán rec.rows_read;
  trả None khi không có gì mới -> SKIPPED. Lớp con khai báo preserve_on_update / update_exprs nếu cần.
- write_mode = overwrite: build() trả toàn bộ bảng, ghi đè trong 1 snapshot (giữ DDL).
- DQ (ghi audit.dq_check_results, FAIL mức ERROR/BLOCKER -> task FAILED):
    DQ-02 primary_key không trùng (overwrite: cả bảng; merge / upsert: các khóa vừa ghi)
    DQ-08 đối soát với bảng Silver `reconcile_with` (số dòng + tổng `reconcile_sum`, nhóm theo `reconcile_by`);
          chạy cả khi SKIPPED để phát hiện lệch giữa 2 tầng.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.dq_audit import ERROR, DqAuditLogger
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

    def run(self, run_log: RunAuditLogger, dq_log: DqAuditLogger | None = None) -> None:
        cfg = self.cfg
        dq = dq_log or DqAuditLogger(run_log.ctx, cfg["catalog"])
        with run_log.track(self.target, "iceberg", ", ".join(cfg["sources"]), cfg["write_mode"]) as rec:
            ensure_gold_table(self.spark, cfg["name"], cfg["catalog"], cfg["target_space"])

            mode = cfg["write_mode"]
            cached: list[DataFrame] = []
            try:
                df = self.build(rec)
                if df is not None and mode == "upsert":
                    df = self._changed_rows(df, rec, cached)

                if df is None:
                    rec.mark_skipped()
                else:
                    df = df.withColumn("_gold_loaded_at", F.current_timestamp())
                    if mode in ("merge", "upsert"):
                        merge_gold(self.spark, df, self.target, cfg["primary_key"],
                                   cfg.get("watermark_column") if mode == "merge" else None,
                                   self.preserve_on_update, self.update_exprs)
                        if mode == "merge":
                            rec.rows_written = rec.rows_read
                    else:
                        overwrite_table(self.spark, df, self.target)
                        # count(*) không filter được Iceberg trả từ metadata, không quét lại dữ liệu
                        rec.rows_written = rec.rows_read = self.spark.table(self.target).count()
                    rec.snapshot_id = latest_snapshot_id(self.spark, self.target)
                    logger.info(f"{self.target}: ghi {rec.rows_written} dòng ({mode})")

                if df is not None:
                    self._check_duplicate_pk(dq, df)
                self._check_reconcile(dq)
                dq.raise_if_failed(self.target)
            finally:
                for d in cached:
                    d.unpersist()

    def _changed_rows(self, built: DataFrame, rec: TableRunRecord, cached: list[DataFrame]) -> DataFrame | None:
        """upsert: giữ các dòng mới hoặc khác bảng đích (so mọi cột trừ _gold_loaded_at, NULL so như bằng nhau).
        Dòng không đổi không bị ghi lại -> _gold_loaded_at = lần cuối dòng thay đổi."""
        schema = {f.name: f.dataType for f in self.spark.table(self.target).schema}
        cols = [c for c in schema if c != "_gold_loaded_at"]
        built = built.select(*[F.col(c).cast(schema[c]).alias(c) for c in cols]).persist()
        cached.append(built)
        rec.rows_read = built.count()

        changed = built.subtract(self.spark.table(self.target).select(*cols)).persist()
        cached.append(changed)
        rec.rows_written = changed.count()
        logger.info(f"{self.target}: build {rec.rows_read} dòng, {rec.rows_written} dòng mới / thay đổi")
        return changed if rec.rows_written else None

    def _check_duplicate_pk(self, dq: DqAuditLogger, batch: DataFrame) -> None:
        """DQ-02: overwrite -> kiểm tra cả bảng; merge -> chỉ các khóa vừa ghi (đọc lại batch chỉ cột khóa)."""
        pk = self.cfg.get("primary_key")
        if not pk:
            return
        keys = self.spark.table(self.target).select(pk)
        incremental = self.cfg["write_mode"] in ("merge", "upsert")
        if incremental:
            keys = keys.join(batch.select(pk).distinct(), pk, "left_semi")
        res = (keys.groupBy(pk).count()
               .agg(F.count("*").alias("keys"), F.sum(F.when(F.col("count") > 1, 1).otherwise(0)).alias("dup"))
               .first())
        dup = res["dup"] or 0
        scope = "các khóa vừa MERGE" if incremental else "toàn bảng"
        samples = None
        if dup:
            samples = [r[0] for r in keys.groupBy(pk).count().filter("count > 1").select(pk).limit(20).collect()]
        dq.add(layer="gold", table_name=self.target, rule_code="DQ-02", check_name="duplicate_pk", severity=ERROR,
               metric_name="duplicate_keys", actual=dup, rows_checked=res["keys"] or 0, rows_failed=dup,
               sample_failed_keys=samples, details=f"Khóa {pk} phải duy nhất ({scope})")

    def _check_reconcile(self, dq: DqAuditLogger) -> None:
        """DQ-08: số dòng (+ tổng các cột reconcile_sum) của bảng Gold phải bằng bảng Silver nguồn, theo từng nhóm."""
        source = self.cfg.get("reconcile_with")
        if not source:
            return
        by = self.cfg.get("reconcile_by") or []
        metrics = {"rows": F.count("*"), **{f"sum_{c}": F.sum(c) for c in self.cfg.get("reconcile_sum") or []}}

        def totals(df: DataFrame) -> dict:
            agg = [e.alias(m) for m, e in metrics.items()]
            rows = (df.groupBy(*by).agg(*agg) if by else df.agg(*agg)).collect()
            return {tuple(r[c] for c in by): r for r in rows}

        gold, silver = totals(self.spark.table(self.target)), totals(self.read(source))
        severity = self.cfg.get("reconcile_severity", ERROR)
        for m in metrics:
            groups = sorted(set(gold) | set(silver), key=str)
            g = {k: (gold[k][m] if k in gold else 0) or 0 for k in groups}
            s = {k: (silver[k][m] if k in silver else 0) or 0 for k in groups}
            mismatched = [k for k in groups if g[k] != s[k]]
            label = lambda k: "/".join(map(str, k)) or "all"  # noqa: E731
            dq.add(layer="gold", table_name=self.target, rule_code="DQ-08", check_name=f"reconcile_{m}",
                   severity=severity, metric_name=m, actual=sum(g.values()), expected=sum(s.values()),
                   rows_checked=len(groups), rows_failed=len(mismatched),
                   sample_failed_keys=[label(k) for k in mismatched] or None,
                   details="; ".join(f"{label(k)}: gold={g[k]} silver={s[k]}" for k in groups)
                           + f" (so với {source}{', theo ' + '/'.join(by) if by else ''})")

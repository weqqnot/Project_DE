"""Chạy Bronze -> Silver cho các bảng trong silver_tables.yaml (theo thứ tự khai báo: bảng master trước, sales sau).

    spark-submit silver_runner.py                      # mọi bảng enabled
    spark-submit silver_runner.py --tables sales       # chỉ 1 số bảng
"""

import argparse
import sys
from pathlib import Path

from common.config_loader import load_table_configs
from common.dq_audit import DqAuditLogger
from common.logger import get_logger
from common.run_audit import RunAuditLogger, RunContext, add_run_context_args
from common.spark_session import get_spark_session
from transform.tables.customers import CustomersSilver
from transform.tables.products import ProductsSilver
from transform.tables.sales import SalesSilver
from transform.tables.stores import StoresSilver

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "silver_tables.yaml"
JOBS = {"customers": CustomersSilver, "stores": StoresSilver, "products": ProductsSilver, "sales": SalesSilver}

logger = get_logger("silver_runner")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Transform Bronze -> Silver")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    parser.add_argument("--tables", nargs="*", help="Tên bảng cần chạy; bỏ trống = tất cả")
    add_run_context_args(parser)  # --batch-code, --dag-id, --task-id, --try-number
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    ctx = RunContext.from_args(args, job_name="silver_runner")
    run_log = RunAuditLogger(ctx)
    dq_log = DqAuditLogger(ctx)  # kết quả check DQ-02 / DQ-08 / DQ-10 -> audit.dq_check_results

    configs = [c for c in load_table_configs(args.config) if not args.tables or c["name"] in args.tables]
    if not configs:
        logger.info("Không có bảng Silver nào cần chạy")
        return

    spark = get_spark_session(app_name="silver_transformation")
    failed = []
    try:
        for cfg in configs:
            name = cfg["name"]
            # Bảng phụ thuộc (depends_on) lỗi trong lần chạy này -> bỏ qua để tránh dồn dòng mồ côi FK vào quarantine
            broken = [d for d in cfg.get("depends_on", []) if d in failed]
            if broken:
                logger.error(f"[{name}] Bỏ qua vì bảng phụ thuộc lỗi: {broken}")
                failed.append(name)
                continue
            try:
                JOBS[name](spark, cfg).run(run_log, dq_log)
            except Exception:
                logger.exception(f"[{name}] Transform lỗi")
                failed.append(name)
    finally:
        run_log.flush(spark)  # luôn ghi audit trước khi dừng Spark
        dq_log.flush(spark)
        spark.stop()

    if failed:
        logger.error(f"Các bảng Silver lỗi: {failed}")
        sys.exit(1)  # để Airflow đánh dấu task thất bại


if __name__ == "__main__":
    main()

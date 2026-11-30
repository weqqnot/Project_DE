"""DAG: Nạp dữ liệu Oracle → Iceberg tầng Bronze & Kiểm tra đối soát tự động.

Kiến trúc chuẩn DataOps (2 tasks hoàn toàn trên Spark):
  start → spark_oracle_ingest → verify_bronze_reconciliation → end

- spark_oracle_ingest: 
    Gọi src/ingestion/oracle_ingestor.py (đọc incremental Oracle -> ghi lakehouse.bronze.* -> ghi audit log).
- verify_bronze_reconciliation: 
    Gọi tests/jobs/verify_bronze_ingestion.py (đối soát rows_read == rows_written, snapshot commit, status check).
"""

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

# Thêm đường dẫn thư mục hiện tại vào sys.path để Airflow tìm thấy module helper
sys.path.insert(0, str(Path(__file__).resolve().parent))

from airflow import DAG
from airflow.operators.empty import EmptyOperator

from dag_common import DEFAULT_ARGS, ORACLE_ENV, spark_task

CONFIG = "/opt/airflow/src/config/bronze_tables.yaml"  # đổi sang src/config/bronze_tables.yaml khi đủ 4 bảng

with DAG(
    dag_id="ingest_oracle_bronze",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ingest", "oracle", "bronze"],
) as dag:
    start, end = EmptyOperator(task_id="start"), EmptyOperator(task_id="end")

    ingest = spark_task(
        "spark_oracle_ingest",
        "/opt/airflow/src/ingestion/oracle_ingestor.py",
        extra_args=["--config", CONFIG],
        env_vars=ORACLE_ENV,
    )
    verify_audit = spark_task(
        "verify_audit_log",
        "/opt/airflow/tests/jobs/verify_audit_log.py",
        with_run_context=False,
        extra_args=["--batch-id", "{{ run_id }}", "--job-name", "oracle_ingestor"],
    )
    verify_bronze = spark_task(
        "verify_bronze_reconciliation",
        "/opt/airflow/tests/jobs/verify_bronze_reconciliation.py",
        with_run_context=False,
        extra_args=["--config", CONFIG],
        env_vars=ORACLE_ENV,
    )

    start >> ingest >> verify_audit >> verify_bronze >> end


        
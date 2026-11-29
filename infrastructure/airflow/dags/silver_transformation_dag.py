"""Bronze -> Silver: mỗi bảng trong `src/config/silver_tables.yaml` là 1 task spark-submit.

- **Lịch**: tự chạy khi *cả 2* task Bronze (oracle, csv) cập nhật Dataset; vẫn Trigger tay được.
- **Thứ tự**: sinh từ `depends_on` trong yaml (customers / stores / products trước, sales sau để tra FK).
  Thêm, bật/tắt bảng chỉ cần sửa yaml, không sửa DAG.
- **max_active_tasks=1**: worker Spark chỉ 2 core / 2G; chạy song song nhiều app chỉ khiến các app
  chờ nhau và tốn RAM driver (deploy-mode client chạy driver ngay trong container Airflow).
- **Chạy lại 1 bảng**: Clear đúng task đó. Job idempotent theo watermark nên bảng không có dữ liệu
  mới sẽ SKIPPED; bảng phụ thuộc lỗi -> task sau `upstream_failed`, không dồn dòng mồ côi FK vào quarantine.
- **Kết thúc**: `silver_done` cập nhật Dataset `lakehouse://silver` để DAG gold chạy tiếp.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

from common.config_loader import load_table_configs  # PYTHONPATH=/opt/airflow/src (docker-compose)

SRC_DIR = "/opt/airflow/src"
SILVER_CONFIG = f"{SRC_DIR}/config/silver_tables.yaml"
SILVER_RUNNER = f"{SRC_DIR}/transform/silver_runner.py"

BRONZE_ORACLE = Dataset("lakehouse://bronze/oracle")
BRONZE_CSV = Dataset("lakehouse://bronze/csv")
SILVER = Dataset("lakehouse://silver")  # DAG gold lắng nghe

RUN_CONTEXT_ARGS = [
    "--batch-code", "{{ run_id }}",
    "--dag-id", "{{ dag.dag_id }}",
    "--task-id", "{{ task.task_id }}",
    "--try-number", "{{ ti.try_number }}",
]

with DAG(
    dag_id="silver_transformation",
    start_date=datetime(2026, 1, 1),
    schedule=(BRONZE_ORACLE & BRONZE_CSV),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(hours=3),
    tags=["silver", "transform"],
    doc_md=__doc__,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=1),
    },
) as dag:
    configs = load_table_configs(SILVER_CONFIG)  # chỉ gồm bảng enabled

    tasks = {
        cfg["name"]: SparkSubmitOperator(
            task_id=f"silver_{cfg['name']}",
            application=SILVER_RUNNER,
            conn_id="spark_default",
            deploy_mode="client",
            application_args=["--tables", cfg["name"], *RUN_CONTEXT_ARGS],
        )
        for cfg in configs
    }

    for cfg in configs:
        for dep in cfg.get("depends_on") or []:
            if dep in tasks:  # bảng phụ thuộc bị tắt -> đọc bản Silver hiện có, không chặn
                tasks[dep] >> tasks[cfg["name"]]

    silver_done = EmptyOperator(task_id="silver_done", outlets=[SILVER])
    list(tasks.values()) >> silver_done

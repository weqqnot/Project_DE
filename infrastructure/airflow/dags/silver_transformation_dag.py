from datetime import datetime, timedelta

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
<<<<<<< HEAD
from common.alerting import notify_sla_miss, notify_task_failure
=======
from pipeline_alerts import notify_failure, notify_success
>>>>>>> 0766ed093b406335c38e3ef3a7928a462dd7a84e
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
    # Nạp lần đầu silver.sales (~20M dòng) trên worker 2 core/2G mất > 1h; các lần sau incremental nhanh hơn nhiều
    dagrun_timeout=timedelta(hours=4),
    tags=["silver", "transform"],
    doc_md=__doc__,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=3),
        "sla": timedelta(minutes=45),
        "on_failure_callback": notify_task_failure,
    },
<<<<<<< HEAD
    sla_miss_callback=notify_sla_miss,
=======
    on_success_callback=notify_success,
    on_failure_callback=notify_failure,
>>>>>>> 0766ed093b406335c38e3ef3a7928a462dd7a84e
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

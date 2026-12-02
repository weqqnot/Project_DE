"""Silver -> Gold: mỗi bảng trong src/config/gold_tables.yaml là 1 task spark-submit, thứ tự theo depends_on.
Tự chạy khi DAG silver_transformation cập nhật Dataset lakehouse://silver; xong thì cập nhật lakehouse://gold."""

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
GOLD_CONFIG = f"{SRC_DIR}/config/gold_tables.yaml"
GOLD_RUNNER = f"{SRC_DIR}/serving/gold_runner.py"

SILVER = Dataset("lakehouse://silver")
GOLD = Dataset("lakehouse://gold")  # DAG báo cáo / mart lắng nghe

RUN_CONTEXT_ARGS = [
    "--batch-code", "{{ run_id }}",
    "--dag-id", "{{ dag.dag_id }}",
    "--task-id", "{{ task.task_id }}",
    "--try-number", "{{ ti.try_number }}",
]

with DAG(
    dag_id="gold_serving",
    start_date=datetime(2026, 1, 1),
    schedule=[SILVER],
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,  # worker Spark 2 core / 2G: chạy song song chỉ khiến các app chờ nhau
    # Nạp lần đầu fact_sales (~10M dòng) lâu; các lần sau incremental theo _silver_updated_at
    dagrun_timeout=timedelta(hours=4),
    tags=["gold", "serving"],
    doc_md=__doc__,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=2),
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
    configs = load_table_configs(GOLD_CONFIG)  # chỉ gồm bảng enabled

    tasks = {
        cfg["name"]: SparkSubmitOperator(
            task_id=f"gold_{cfg['name']}",
            application=GOLD_RUNNER,
            conn_id="spark_default",
            deploy_mode="client",
            application_args=["--tables", cfg["name"], *RUN_CONTEXT_ARGS],
        )
        for cfg in configs
    }

    for cfg in configs:
        for dep in cfg.get("depends_on") or []:
            if dep in tasks:
                tasks[dep] >> tasks[cfg["name"]]

    gold_done = EmptyOperator(task_id="gold_done", outlets=[GOLD])
    list(tasks.values()) >> gold_done

from datetime import datetime, timedelta

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.trigger_rule import TriggerRule
from common.alerting import notify_sla_miss, notify_task_failure
from common.config_loader import load_table_configs  # PYTHONPATH=/opt/airflow/src (docker-compose)
from common.silver_ops import (
    capture_pre_run_snapshots,
    rollback_silver_snapshots,
    run_silver_dq_gate,
)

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
        "retries": 3,
        "retry_delay": timedelta(seconds=45),
        "execution_timeout": timedelta(hours=3),
        "sla": timedelta(minutes=45),
        "on_failure_callback": notify_task_failure,
    },
    sla_miss_callback=notify_sla_miss,
) as dag:
    configs = load_table_configs(SILVER_CONFIG)  # chỉ gồm bảng enabled
    table_names = [cfg["name"] for cfg in configs]

    # 1. Chụp snapshot_id an toàn của 4 bảng Silver trước khi transform (phục vụ Rollback nếu có lỗi)
    capture_snapshots = PythonOperator(
        task_id="capture_pre_run_snapshots",
        python_callable=capture_pre_run_snapshots,
        op_kwargs={"tables": table_names},
        retries=2,
    )

    # 2. Transform từng bảng Bronze -> Silver (3 bảng master trước, sales sau)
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
        deps = [d for d in (cfg.get("depends_on") or []) if d in tasks]
        if deps:
            for dep in deps:  # bảng phụ thuộc bị tắt -> đọc bản Silver hiện có, không chặn
                tasks[dep] >> tasks[cfg["name"]]
        else:
            capture_snapshots >> tasks[cfg["name"]]

    # 3. Cổng kiểm tra chất lượng dữ liệu trước khi publish sang Gold
    silver_dq_gate = PythonOperator(
        task_id="silver_dq_gate",
        python_callable=run_silver_dq_gate,
        op_kwargs={"tables": table_names},
        trigger_rule=TriggerRule.ALL_SUCCESS,
        retries=1,
        sla=timedelta(minutes=10),
    )

    # 4a. Nhánh thành công -> phát Dataset lakehouse://silver kích hoạt Gold DAG
    silver_done = EmptyOperator(
        task_id="silver_done",
        trigger_rule=TriggerRule.ALL_SUCCESS,
        outlets=[SILVER],
    )

    # 4b. Nhánh lỗi -> phục hồi các bảng Silver đã bị ghi dở về snapshot_id trước đó
    silver_rollback = PythonOperator(
        task_id="silver_rollback_snapshots",
        python_callable=rollback_silver_snapshots,
        trigger_rule=TriggerRule.ONE_FAILED,
        retries=1,
    )

    list(tasks.values()) >> silver_dq_gate >> silver_done
    [*tasks.values(), silver_dq_gate] >> silver_rollback

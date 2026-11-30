from datetime import datetime, timedelta
import sys
from pathlib import Path

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# Thêm đường dẫn thư mục hiện tại vào sys.path để Airflow tìm thấy module helper
sys.path.insert(0, str(Path(__file__).resolve().parent))

RUN_CONTEXT_ARGS = [
    "--batch-code", "{{ run_id }}",
    "--dag-id", "{{ dag.dag_id }}",
    "--task-id", "{{ task.task_id }}",
    "--try-number", "{{ ti.try_number }}",
]

with DAG(
    dag_id="bronze_ingestion",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["bronze", "ingestion"],
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
) as dag:
    submit_oracle_bronze = SparkSubmitOperator(
        task_id="submit_oracle_bronze",
        application="/opt/airflow/src/ingestion/oracle_ingestor.py",
        conn_id="spark_default",
        deploy_mode="client",
        application_args=RUN_CONTEXT_ARGS,
    )

    submit_csv_bronze = SparkSubmitOperator(
        task_id="submit_csv_bronze",
        application="/opt/airflow/src/ingestion/csv_ingestor.py",
        conn_id="spark_default",
        deploy_mode="client",
        application_args=RUN_CONTEXT_ARGS,
    )

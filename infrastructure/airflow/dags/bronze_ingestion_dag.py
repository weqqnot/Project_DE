from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# Tham so job dung de ghi vet chay vao lakehouse.audit.etl_run_log (src/common/run_audit.py).
# try_number tang moi lan retry/Clear task nen moi lan thu la 1 nhom dong rieng.
RUN_CONTEXT_ARGS = [
    "--batch-id", "{{ run_id }}",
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

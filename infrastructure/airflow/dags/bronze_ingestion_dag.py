from datetime import datetime, timedelta

from airflow import DAG
from airflow.datasets import Dataset
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
<<<<<<< HEAD
from common.alerting import notify_sla_miss, notify_task_failure
=======
from pipeline_alerts import notify_failure, notify_success
>>>>>>> 0766ed093b406335c38e3ef3a7928a462dd7a84e

# Dataset báo cho DAG silver_transformation biết Bronze đã nạp xong
BRONZE_ORACLE = Dataset("lakehouse://bronze/oracle")
BRONZE_CSV = Dataset("lakehouse://bronze/csv")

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
        "on_failure_callback": notify_task_failure,
    },
<<<<<<< HEAD
    sla_miss_callback=notify_sla_miss,
=======
    on_success_callback=notify_success,
    on_failure_callback=notify_failure,
>>>>>>> 0766ed093b406335c38e3ef3a7928a462dd7a84e
) as dag:
    submit_oracle_bronze = SparkSubmitOperator(
        task_id="submit_oracle_bronze",
        application="/opt/airflow/src/ingestion/oracle_ingestor.py",
        conn_id="spark_default",
        deploy_mode="client",
        application_args=RUN_CONTEXT_ARGS,
        sla=timedelta(minutes=30),
        outlets=[BRONZE_ORACLE],
    )

    submit_csv_bronze = SparkSubmitOperator(
        task_id="submit_csv_bronze",
        application="/opt/airflow/src/ingestion/csv_ingestor.py",
        conn_id="spark_default",
        deploy_mode="client",
        application_args=RUN_CONTEXT_ARGS,
        sla=timedelta(minutes=15),
        outlets=[BRONZE_CSV],
    )

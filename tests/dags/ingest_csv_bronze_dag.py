from datetime import datetime
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from dag_common import DEFAULT_ARGS, spark_task

with DAG(
    dag_id="ingest_csv_bronze",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ingest", "csv", "bronze"],
) as dag:
    start, end = EmptyOperator(task_id="start"), EmptyOperator(task_id="end")

    ingest = spark_task(
        "spark_csv_ingest",
        "/opt/airflow/src/ingestion/csv_ingestor.py",
    )
    verify_audit = spark_task(
        "verify_audit_log",
        "/opt/airflow/tests/jobs/verify_audit_log.py",
        with_run_context=False,
        extra_args=["--batch-id", "{{ run_id }}", "--job-name", "csv_ingestor"],
    )

    start >> ingest >> verify_audit >> end
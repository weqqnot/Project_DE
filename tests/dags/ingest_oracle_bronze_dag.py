from datetime import datetime, timedelta

from airflow import DAG

from pipeline_dag_common import spark_job


with DAG(
    dag_id="ingest_oracle_bronze",
    description="Full snapshot from Oracle Lakehouse schema to Iceberg Bronze",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "oracle", "bronze"],
    default_args={
        "owner": "dataops",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=60),
    },
) as dag:
    spark_job("ingest_oracle_tables", "ingest_oracle_bronze.py")

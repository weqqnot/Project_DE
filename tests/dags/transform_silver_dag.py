import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from airflow import DAG

from pipeline_dag_common import spark_job


with DAG(
    dag_id="transform_silver",
    description="Normalize and validate Bronze retail tables into Silver",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "silver", "data-quality"],
    default_args={
        "owner": "dataops",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=60),
    },
) as dag:
    spark_job("validate_and_transform_silver", "transform_silver.py")

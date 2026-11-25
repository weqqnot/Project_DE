from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


SPARK_PACKAGES = (
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,"
    "org.apache.iceberg:iceberg-aws-bundle:1.6.1,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.620,"
    "com.oracle.database.jdbc:ojdbc11:23.4.0.24.05"
)

with DAG(
    dag_id="oracle_to_bronze",
    description="Ingest 4 bang nguon Oracle vao Bronze Iceberg",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "ingest", "oracle", "bronze"],
    default_args={
        "owner": "dataops",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=60),
    },
) as dag:
    ingest_oracle_to_bronze = SparkSubmitOperator(
        task_id="ingest_oracle_to_bronze",
        application="/opt/airflow/jobs/oracle_to_bronze.py",
        application_args=["--batch-id", "{{ ds }}"],
        conn_id="spark_default",
        deploy_mode="client",
        packages=SPARK_PACKAGES,
        repositories="https://repo.maven.apache.org/maven2",
        conf={
            "spark.driver.extraJavaOptions": "-Daws.region=us-east-1",
            "spark.executor.extraJavaOptions": "-Daws.region=us-east-1",
            "spark.pyspark.python": "/usr/local/bin/python3.12",
            "spark.sql.shuffle.partitions": "8",
        },
    )

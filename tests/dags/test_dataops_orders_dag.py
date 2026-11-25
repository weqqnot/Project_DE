from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


SPARK_PACKAGES = (
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,"
    "org.apache.iceberg:iceberg-aws-bundle:1.6.1,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.620"
)

with DAG(
    dag_id="test_dataops_orders",
    description="Test-only Orders pipeline: fixture to Bronze, Silver, and Gold",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["test", "dataops", "orders"],
    default_args={
        "owner": "dataops",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=30),
    },
) as dag:
    spark_conf = {
        "spark.driver.extraJavaOptions": "-Daws.region=us-east-1",
        "spark.executor.extraJavaOptions": "-Daws.region=us-east-1",
        "spark.pyspark.python": "/usr/local/bin/python3.12",
        "spark.sql.shuffle.partitions": "2",
    }

    build_bronze_fixture = SparkSubmitOperator(
        task_id="build_bronze_fixture",
        application="/opt/airflow/jobs/test_dataops_orders_pipeline.py",
        application_args=["--stage", "bronze"],
        conn_id="spark_default",
        deploy_mode="client",
        packages=SPARK_PACKAGES,
        repositories="https://repo.maven.apache.org/maven2",
        conf=spark_conf,
    )

    transform_silver = SparkSubmitOperator(
        task_id="transform_silver",
        application="/opt/airflow/jobs/test_dataops_orders_pipeline.py",
        application_args=["--stage", "silver"],
        conn_id="spark_default",
        deploy_mode="client",
        packages=SPARK_PACKAGES,
        repositories="https://repo.maven.apache.org/maven2",
        conf=spark_conf,
    )

    aggregate_gold_and_assert = SparkSubmitOperator(
        task_id="aggregate_gold_and_assert",
        application="/opt/airflow/jobs/test_dataops_orders_pipeline.py",
        application_args=["--stage", "gold"],
        conn_id="spark_default",
        deploy_mode="client",
        packages=SPARK_PACKAGES,
        repositories="https://repo.maven.apache.org/maven2",
        conf=spark_conf,
    )

    build_bronze_fixture >> transform_silver >> aggregate_gold_and_assert

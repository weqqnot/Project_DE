"""Shared Spark, Oracle, quality-check, and operational-metric helpers."""

import argparse
import json
import logging
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.error import URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

from pyspark.sql import DataFrame, SparkSession


SOURCE_TABLES = ("sales", "customers", "stores", "products")
LOGGER = logging.getLogger("retail_pipeline")


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stdout,
    )


def build_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config(
            "spark.sql.catalog.lakehouse.catalog-impl",
            "org.apache.iceberg.rest.RESTCatalog",
        )
        .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181")
        .config("spark.sql.catalog.lakehouse.warehouse", "s3://warehouse/")
        .config(
            "spark.sql.catalog.lakehouse.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://minio:9000")
        .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
        .config("spark.sql.catalog.lakehouse.s3.region", "us-east-1")
        .config("spark.sql.catalog.lakehouse.client.region", "us-east-1")
        .config(
            "spark.sql.catalog.lakehouse.s3.access-key-id",
            os.environ.get("MINIO_ROOT_USER", "minioadmin"),
        )
        .config(
            "spark.sql.catalog.lakehouse.s3.secret-access-key",
            os.environ["MINIO_ROOT_PASSWORD"],
        )
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config(
            "spark.hadoop.fs.s3a.access.key",
            os.environ.get("MINIO_ROOT_USER", "minioadmin"),
        )
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .getOrCreate()
    )


def require(condition: bool, message: str) -> None:
    if not condition:
        LOGGER.error("DATA_QUALITY_FAIL %s", message)
        raise RuntimeError(f"DATA_QUALITY_FAIL: {message}")


def parse_pipeline_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--source-mode", choices=("oracle", "fixture"), default="oracle")
    parser.add_argument("--target-suffix", choices=("", "_test"), default="")
    return parser.parse_args()


def target_table(layer: str, table: str, target_suffix: str) -> str:
    if target_suffix not in ("", "_test"):
        raise ValueError(f"Unsupported target namespace suffix: {target_suffix}")
    return f"lakehouse.{layer}{target_suffix}.{table}"


def ensure_namespace(spark: SparkSession, layer: str, target_suffix: str) -> None:
    if target_suffix not in ("", "_test"):
        raise ValueError(f"Unsupported target namespace suffix: {target_suffix}")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{layer}{target_suffix}")


def require_columns(df: DataFrame, required_columns: set[str], table: str) -> None:
    missing = sorted(required_columns.difference(df.columns))
    require(not missing, f"{table}: required source columns missing: {missing}")


def oracle_jdbc_options() -> dict[str, str]:
    host = os.environ.get("ORACLE_HOST", "oracle-db")
    port = os.environ.get("ORACLE_PORT", "1521")
    service_name = os.environ.get("ORACLE_SERVICE_NAME", "XEPDB1")
    schema = os.environ.get("ORACLE_SCHEMA", "lakehouse")
    user = os.environ["ORACLE_APP_USER"]
    password = os.environ["ORACLE_APP_USER_PASSWORD"]
    return {
        "url": f"jdbc:oracle:thin:@//{host}:{port}/{service_name}",
        "user": user,
        "password": password,
        "driver": "oracle.jdbc.OracleDriver",
        "schema": schema,
    }


def normalize_source_columns(df: DataFrame) -> DataFrame:
    return df.toDF(*[column.lower() for column in df.columns])


def safe_batch_id(batch_id: str) -> str:
    safe_id = re.sub(r"[^A-Za-z0-9._-]", "_", batch_id)
    if not safe_id:
        raise ValueError("batch_id must contain at least one safe path character")
    return safe_id


def _spark_ui_json(spark: SparkSession, path: str) -> Any:
    ui_url = spark.sparkContext.uiWebUrl
    if not ui_url:
        raise RuntimeError("Spark UI URL is unavailable; cannot collect executor metrics")
    app_id = quote(spark.sparkContext.applicationId, safe="")
    request = Request(
        f"{ui_url.rstrip('/')}/api/v1/applications/{app_id}/{path}",
        headers={"Accept": "application/json"},
    )
    try:
        with urlopen(request, timeout=10) as response:
            return json.load(response)
    except (URLError, TimeoutError, json.JSONDecodeError) as exc:
        LOGGER.exception("Unable to read Spark UI metrics endpoint %s", path)
        raise RuntimeError(f"Unable to collect Spark resource metrics from {path}") from exc


def collect_spark_resource_metrics(spark: SparkSession) -> dict[str, Any]:
    stages = _spark_ui_json(spark, "stages?status=complete")
    executors = _spark_ui_json(spark, "executors")
    return {
        "spark_application_id": spark.sparkContext.applicationId,
        "spark_executor_count": sum(1 for item in executors if item.get("id") != "driver"),
        "spark_total_cores": sum(
            int(item.get("totalCores", 0))
            for item in executors
            if item.get("id") != "driver"
        ),
        "spark_executor_run_time_ms": sum(
            int(item.get("executorRunTime", 0)) for item in stages
        ),
        "spark_executor_cpu_time_ns": sum(
            int(item.get("executorCpuTime", 0)) for item in stages
        ),
        "spark_input_bytes": sum(int(item.get("inputBytes", 0)) for item in stages),
        "spark_output_bytes": sum(int(item.get("outputBytes", 0)) for item in stages),
        "spark_shuffle_read_bytes": sum(
            int(item.get("shuffleReadBytes", 0)) for item in stages
        ),
        "spark_shuffle_write_bytes": sum(
            int(item.get("shuffleWriteBytes", 0)) for item in stages
        ),
        "spark_memory_bytes_spilled": sum(
            int(item.get("memoryBytesSpilled", 0)) for item in stages
        ),
        "spark_disk_bytes_spilled": sum(
            int(item.get("diskBytesSpilled", 0)) for item in stages
        ),
        "spark_peak_execution_memory_bytes": max(
            (int(item.get("peakExecutionMemory", 0)) for item in stages),
            default=0,
        ),
        "spark_executor_storage_memory_used_bytes": max(
            (
                int(item.get("memoryUsed", 0))
                for item in executors
                if item.get("id") != "driver"
            ),
            default=0,
        ),
    }


def save_ops_metrics(
    spark: SparkSession,
    *,
    stage: str,
    batch_id: str,
    started_at: datetime,
    duration_seconds: float,
    measurements: dict[str, Any],
) -> dict[str, Any]:
    metrics = {
        "stage": stage,
        "batch_id": batch_id,
        "status": "success",
        "started_at": started_at.astimezone(timezone.utc).isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "duration_seconds": round(duration_seconds, 3),
        **measurements,
        **collect_spark_resource_metrics(spark),
    }
    metrics_dir = Path(
        os.environ.get("OPS_METRICS_DIR", "/opt/airflow/logs/ops_metrics")
    )
    output_dir = metrics_dir / safe_batch_id(batch_id)
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"{stage}.json"
    temporary_path = output_path.with_suffix(".json.tmp")
    serialized = json.dumps(metrics, sort_keys=True)
    temporary_path.write_text(serialized, encoding="utf-8")
    temporary_path.replace(output_path)
    LOGGER.info("OPS_METRICS %s", serialized)
    LOGGER.info("OPS_METRICS_FILE %s", output_path)
    return metrics

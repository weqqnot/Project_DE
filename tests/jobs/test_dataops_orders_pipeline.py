"""Isolated test pipeline with synthetic orders and data-quality assertions."""

import argparse
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window


NAMESPACE = "lakehouse.test_dataops_orders"
BRONZE_TABLE = f"{NAMESPACE}.bronze_orders"
SILVER_TABLE = f"{NAMESPACE}.silver_orders"
GOLD_TABLE = f"{NAMESPACE}.gold_daily_sales"


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("test_dataops_orders")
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
        .config("spark.sql.catalog.lakehouse.s3.access-key-id", "minioadmin")
        .config("spark.sql.catalog.lakehouse.s3.secret-access-key", "aA@123456")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "aA@123456")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .getOrCreate()
    )


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(f"DATA QUALITY CHECK FAILED: {message}")


def build_bronze(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    schema = StructType(
        [
            StructField("order_id", IntegerType(), nullable=False),
            StructField("customer_id", StringType(), nullable=False),
            StructField("amount", IntegerType(), nullable=False),
            StructField("status", StringType(), nullable=False),
            StructField("event_ts", TimestampType(), nullable=False),
        ]
    )
    rows = [
        (1001, "C001", 100, "PAID", datetime(2026, 11, 20, 8, 0)),
        (1002, "C002", 50, "PAID", datetime(2026, 11, 20, 9, 0)),
        (1002, "C002", 50, "PAID", datetime(2026, 11, 20, 9, 0)),
        (1003, "C003", -20, "PAID", datetime(2026, 11, 20, 10, 0)),
        (1004, "C004", 40, "PENDING", datetime(2026, 11, 20, 11, 0)),
    ]
    bronze = spark.createDataFrame(rows, schema)
    bronze.writeTo(BRONZE_TABLE).createOrReplace()

    actual_count = spark.table(BRONZE_TABLE).count()
    require(actual_count == 5, f"Bronze expected 5 raw rows, found {actual_count}")
    print(f"DATAOPS_TEST_PASS stage=bronze raw_rows={actual_count}")


def transform_silver(spark: SparkSession) -> None:
    bronze = spark.table(BRONZE_TABLE)
    require(bronze.count() == 5, "Bronze fixture is missing or has unexpected rows")

    dedup_window = Window.partitionBy("order_id").orderBy(
        F.col("event_ts").desc(),
        F.col("customer_id").asc(),
    )
    silver = (
        bronze.filter((F.col("status") == "PAID") & (F.col("amount") > 0))
        .withColumn("_row_number", F.row_number().over(dedup_window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number", "status")
        .withColumn("order_date", F.to_date("event_ts"))
    )
    silver.writeTo(SILVER_TABLE).createOrReplace()

    saved_silver = spark.table(SILVER_TABLE)
    actual_count = saved_silver.count()
    actual_revenue = saved_silver.agg(F.sum("amount")).first()[0]
    require(actual_count == 2, f"Silver expected 2 valid unique orders, found {actual_count}")
    require(actual_revenue == 150, f"Silver expected revenue 150, found {actual_revenue}")
    print(
        f"DATAOPS_TEST_PASS stage=silver valid_unique_orders={actual_count} "
        f"revenue={actual_revenue}"
    )


def aggregate_gold(spark: SparkSession) -> None:
    silver = spark.table(SILVER_TABLE)
    gold = silver.groupBy("order_date").agg(
        F.count("*").alias("total_orders"),
        F.sum("amount").alias("total_revenue"),
    )
    gold.writeTo(GOLD_TABLE).createOrReplace()

    rows = spark.table(GOLD_TABLE).collect()
    require(len(rows) == 1, f"Gold expected one daily summary row, found {len(rows)}")
    row = rows[0]
    require(str(row["order_date"]) == "2026-11-20", "Gold produced an unexpected order date")
    require(row["total_orders"] == 2, "Gold expected total_orders=2")
    require(row["total_revenue"] == 150, "Gold expected total_revenue=150")
    print(
        "DATAOPS_TEST_PASS stage=gold order_date={} total_orders={} total_revenue={}".format(
            row["order_date"],
            row["total_orders"],
            row["total_revenue"],
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", choices=("bronze", "silver", "gold"), required=True)
    stage = parser.parse_args().stage

    spark = build_spark()
    try:
        if stage == "bronze":
            build_bronze(spark)
        elif stage == "silver":
            transform_silver(spark)
        else:
            aggregate_gold(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

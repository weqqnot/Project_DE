"""Full-snapshot ingestion of the four Oracle source tables into Iceberg Bronze."""

import logging
import time
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from pipeline_common import (
    SOURCE_TABLES,
    build_spark,
    configure_logging,
    ensure_namespace,
    normalize_source_columns,
    oracle_jdbc_options,
    parse_pipeline_args,
    require,
    save_ops_metrics,
    target_table,
)


def fixture_sources(spark: SparkSession) -> dict[str, Any]:
    sales_schema = StructType(
        [
            StructField("order_number", StringType(), False),
            StructField("line_item", IntegerType(), False),
            StructField("order_date", DateType(), False),
            StructField("delivery_date", DateType(), True),
            StructField("customer_key", LongType(), False),
            StructField("store_key", LongType(), False),
            StructField("product_key", LongType(), False),
            StructField("quantity", LongType(), False),
        ]
    )
    customers_schema = StructType(
        [
            StructField("customer_key", LongType(), False),
            StructField("gender", StringType(), True),
            StructField("name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("state_code", StringType(), True),
            StructField("state", StringType(), True),
            StructField("zip_code", StringType(), True),
            StructField("country", StringType(), True),
            StructField("continent", StringType(), True),
            StructField("birthday", DateType(), True),
        ]
    )
    stores_schema = StructType(
        [
            StructField("store_key", LongType(), False),
            StructField("country", StringType(), True),
            StructField("state", StringType(), True),
            StructField("square_meters", DecimalType(10, 2), True),
            StructField("open_date", DateType(), True),
        ]
    )
    products_schema = StructType(
        [
            StructField("product_key", LongType(), False),
            StructField("product_name", StringType(), True),
            StructField("brand", StringType(), True),
            StructField("color", StringType(), True),
            StructField("unit_cost_usd", DecimalType(10, 2), True),
            StructField("unit_price_usd", DecimalType(10, 2), True),
            StructField("subcategory_key", LongType(), True),
            StructField("subcategory", StringType(), True),
            StructField("category_key", LongType(), True),
            StructField("category", StringType(), True),
        ]
    )
    return {
        "sales": spark.createDataFrame(
            [
                ("O1001", 1, datetime(2020, 1, 2).date(), None, 1, 0, 10, 2),
                ("O1001", 2, datetime(2020, 1, 2).date(), None, 1, 0, 11, 1),
                ("O1002", 1, datetime(2020, 1, 3).date(), None, 2, 1, 10, 1),
            ],
            sales_schema,
        ),
        "customers": spark.createDataFrame(
            [
                (1, "F", "Fixture One", "Sample City", "SC", "Sample State", "00123", "US", "North America", datetime(1990, 1, 1).date()),
                (2, "M", "Fixture Two", "Other City", "OC", "Other State", "00456", "US", "North America", datetime(1985, 5, 5).date()),
            ],
            customers_schema,
        ),
        "stores": spark.createDataFrame(
            [
                (0, "Online", "Online", None, datetime(2010, 1, 1).date()),
                (1, "United States", "California", Decimal("120.00"), datetime(2015, 6, 1).date()),
            ],
            stores_schema,
        ),
        "products": spark.createDataFrame(
            [
                (10, "Sample Product 10", "Fixture", "Blue", Decimal("6.00"), Decimal("10.00"), 1, "Sample Subcategory", 1, "Sample Category"),
                (11, "Sample Product 11", "Fixture", "Red", Decimal("12.00"), Decimal("20.00"), 1, "Sample Subcategory", 1, "Sample Category"),
            ],
            products_schema,
        ),
    }


def run(
    spark: SparkSession,
    batch_id: str,
    source_mode: str,
    target_suffix: str,
) -> dict[str, Any]:
    logger = logging.getLogger("retail_pipeline.ingest")
    started_at = datetime.now(timezone.utc)
    timer = time.perf_counter()
    if source_mode == "fixture" and target_suffix != "_test":
        raise ValueError("Fixture source mode must write to the isolated _test namespaces")
    jdbc = oracle_jdbc_options() if source_mode == "oracle" else None
    fixtures = fixture_sources(spark) if source_mode == "fixture" else {}
    source_read_seconds = 0.0
    iceberg_write_seconds = 0.0
    row_counts: dict[str, int] = {}

    ensure_namespace(spark, "bronze", target_suffix)
    logger.info("INGEST_SOURCE mode=%s target_suffix=%s", source_mode, target_suffix or "(none)")
    for table in SOURCE_TABLES:
        read_started = time.perf_counter()
        if source_mode == "fixture":
            source = fixtures[table]
        else:
            source = (
                spark.read.format("jdbc")
                .option("url", jdbc["url"])
                .option("dbtable", f"{jdbc['schema']}.{table.upper()}")
                .option("user", jdbc["user"])
                .option("password", jdbc["password"])
                .option("driver", jdbc["driver"])
                .load()
            )
        source = normalize_source_columns(source).persist(StorageLevel.MEMORY_AND_DISK)

        source_count = source.count()
        source_read_seconds += time.perf_counter() - read_started
        require(source_count > 0, f"Oracle source {table.upper()} returned no rows")

        bronze = (
            source.withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_ingested_at", F.current_timestamp())
        )
        write_started = time.perf_counter()
        table_name = target_table("bronze", table, target_suffix)
        bronze.writeTo(table_name).createOrReplace()
        iceberg_write_seconds += time.perf_counter() - write_started

        bronze_count = spark.table(table_name).count()
        source.unpersist()
        require(
            bronze_count == source_count,
            f"{table}: Oracle rows {source_count} != Bronze rows {bronze_count}",
        )
        row_counts[table] = bronze_count
        logger.info(
            "INGEST_TABLE_PASS table=%s rows=%s batch_id=%s",
            table.upper(),
            bronze_count,
            batch_id,
        )

    return save_ops_metrics(
        spark,
        stage="ingest_bronze",
        batch_id=batch_id,
        started_at=started_at,
        duration_seconds=time.perf_counter() - timer,
        measurements={
            "oracle_read_seconds": round(source_read_seconds, 3),
            "iceberg_write_seconds": round(iceberg_write_seconds, 3),
            "input_rows_by_table": row_counts,
            "output_rows_by_table": row_counts,
            "input_rows": sum(row_counts.values()),
            "output_rows": sum(row_counts.values()),
        },
    )


def main() -> None:
    configure_logging()
    args = parse_pipeline_args()
    spark = build_spark(f"oracle_ingest_bronze_{args.batch_id}")
    try:
        run(spark, args.batch_id, args.source_mode, args.target_suffix)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

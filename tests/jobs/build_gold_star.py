"""Build a PII-minimized retail star schema from validated Silver tables."""

import logging
import time
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DecimalType

from pipeline_common import (
    build_spark,
    configure_logging,
    ensure_namespace,
    parse_pipeline_args,
    require,
    save_ops_metrics,
    target_table,
)


def run(spark: SparkSession, batch_id: str, target_suffix: str) -> dict[str, Any]:
    logger = logging.getLogger("retail_pipeline.gold")
    started_at = datetime.now(timezone.utc)
    timer = time.perf_counter()
    sales = spark.table(target_table("silver", "sales", target_suffix)).filter(
        F.col("_batch_id") == batch_id
    )
    customers = spark.table(target_table("silver", "customers", target_suffix)).filter(
        F.col("_batch_id") == batch_id
    )
    stores = spark.table(target_table("silver", "stores", target_suffix)).filter(
        F.col("_batch_id") == batch_id
    )
    products = spark.table(target_table("silver", "products", target_suffix)).filter(
        F.col("_batch_id") == batch_id
    )

    sales_count = sales.count()
    require(sales_count > 0, f"Silver sales has no rows for batch {batch_id}")
    ensure_namespace(spark, "gold", target_suffix)
    iceberg_write_seconds = 0.0

    product_prices = products.select(
        "product_key", "unit_price_usd", "unit_cost_usd"
    )
    fact = sales.join(product_prices, on="product_key", how="left")
    unmatched_products = fact.filter(F.col("unit_price_usd").isNull()).count()
    require(unmatched_products == 0, f"Gold fact_sales has {unmatched_products} unmatched products")
    fact = (
        fact.withColumn(
            "gross_revenue_usd",
            (
                F.col("quantity").cast(DecimalType(18, 0))
                * F.col("unit_price_usd").cast(DecimalType(18, 2))
            ).cast(DecimalType(20, 2)),
        )
        .withColumn(
            "cost_amount_usd",
            (
                F.col("quantity").cast(DecimalType(18, 0))
                * F.col("unit_cost_usd").cast(DecimalType(18, 2))
            ).cast(DecimalType(20, 2)),
        )
        .withColumn(
            "gross_profit_usd",
            (F.col("gross_revenue_usd") - F.col("cost_amount_usd")).cast(
                DecimalType(20, 2)
            ),
        )
        .withColumn(
            "date_key",
            F.date_format(F.col("order_date"), "yyyyMMdd").cast("integer"),
        )
        .select(
            "order_number",
            "line_item",
            "date_key",
            "order_date",
            "delivery_date",
            "customer_key",
            "store_key",
            "product_key",
            "quantity",
            "gross_revenue_usd",
            "cost_amount_usd",
            "gross_profit_usd",
            "_batch_id",
        )
    )
    write_started = time.perf_counter()
    fact.writeTo(target_table("gold", "fact_sales", target_suffix)).createOrReplace()
    iceberg_write_seconds += time.perf_counter() - write_started

    dimensions = {
        "dim_customer": customers.select(
            "customer_key", "gender", "country", "continent"
        ),
        "dim_store": stores.select(
            "store_key", "country", "state", "square_meters", "open_date"
        ),
        "dim_product": products.select(
            "product_key",
            "product_name",
            "brand",
            "color",
            "unit_cost_usd",
            "unit_price_usd",
            "subcategory_key",
            "subcategory",
            "category_key",
            "category",
        ),
    }
    for table_name, dimension in dimensions.items():
        write_started = time.perf_counter()
        dimension.writeTo(target_table("gold", table_name, target_suffix)).createOrReplace()
        iceberg_write_seconds += time.perf_counter() - write_started

    dim_date = (
        sales.select(F.to_date("order_date").alias("full_date"))
        .filter(F.col("full_date").isNotNull())
        .distinct()
        .withColumn(
            "date_key",
            F.date_format(F.col("full_date"), "yyyyMMdd").cast("integer"),
        )
        .withColumn("year", F.year("full_date"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("day", F.dayofmonth("full_date"))
        .withColumn("day_of_week", F.dayofweek("full_date"))
    )
    write_started = time.perf_counter()
    dim_date.writeTo(target_table("gold", "dim_date", target_suffix)).createOrReplace()
    iceberg_write_seconds += time.perf_counter() - write_started

    saved_fact = spark.table(target_table("gold", "fact_sales", target_suffix))
    output_count = saved_fact.count()
    require(output_count == sales_count, f"Gold fact rows {output_count} != Silver sales {sales_count}")
    totals = saved_fact.agg(
        F.sum("quantity").alias("total_quantity"),
        F.sum("gross_revenue_usd").alias("gross_revenue_usd"),
        F.sum("cost_amount_usd").alias("cost_amount_usd"),
        F.sum("gross_profit_usd").alias("gross_profit_usd"),
        F.countDistinct("order_number").alias("distinct_orders"),
        F.countDistinct("customer_key").alias("active_customers"),
        F.countDistinct("product_key").alias("sold_products"),
        F.countDistinct("store_key").alias("active_stores"),
    ).first()
    revenue = totals["gross_revenue_usd"]
    cost = totals["cost_amount_usd"]
    profit = totals["gross_profit_usd"]
    margin = float(profit / revenue) if revenue else 0.0
    require(revenue is not None and cost is not None, "Gold revenue/cost totals are null")
    logger.info(
        "GOLD_RECONCILIATION rows=%s orders=%s quantity=%s revenue=%s cost=%s "
        "profit=%s margin=%s customers=%s products=%s stores=%s",
        output_count,
        totals["distinct_orders"],
        totals["total_quantity"],
        revenue,
        cost,
        profit,
        margin,
        totals["active_customers"],
        totals["sold_products"],
        totals["active_stores"],
    )
    logger.info("GOLD_TABLES_WRITTEN fact_sales, dim_customer, dim_store, dim_product, dim_date")
    logger.info("GOLD_PII_POLICY dim_customer excludes name, birthday, city, zip_code and state")

    return save_ops_metrics(
        spark,
        stage="gold",
        batch_id=batch_id,
        started_at=started_at,
        duration_seconds=time.perf_counter() - timer,
        measurements={
            "input_rows": sales_count,
            "output_rows": output_count,
            "iceberg_write_seconds": round(iceberg_write_seconds, 3),
            "output_rows_by_table": {
                "fact_sales": output_count,
                "dim_customer": customers.count(),
                "dim_store": stores.count(),
                "dim_product": products.count(),
                "dim_date": dim_date.count(),
            },
            "gross_revenue_usd": str(revenue),
            "cost_amount_usd": str(cost),
            "gross_profit_usd": str(profit),
            "gross_margin": margin,
        },
    )


def main() -> None:
    configure_logging()
    args = parse_pipeline_args()
    spark = build_spark(f"retail_gold_star_{args.batch_id}")
    try:
        run(spark, args.batch_id, args.target_suffix)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

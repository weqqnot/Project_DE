"""lakehouse.gold.agg_customer_segment: chỉ số mua hàng và phân khúc (BR-12) của từng khách, 1 dòng / khách.

Tách khỏi dim_customers để mọi dim chạy trước fact_sales; bảng này đọc fact_sales nên chạy sau.
Join 1-1 với dim_customers theo customer_id. Gồm cả khách chưa mua (total_orders = 0).

Phân khúc tính trên fact_sales (bỏ dòng is_deleted), so trong cùng _source_system vì 2 nguồn là 2 tập khách khác nhau:
  REGISTERED_ONLY  chưa có đơn
  VIP              top `vip_top_pct` doanh thu trọn đời trong số khách đã mua (ưu tiên trước ONE_TIME / REPEAT)
  ONE_TIME         đúng 1 đơn
  REPEAT           từ 2 đơn

Vd 4 khách cùng nguồn oracle, vip_top_pct = 0.10:
    khách  total_orders  lifetime_revenue_usd  hạng doanh thu  customer_segment
    A      3             5000                  0.0             VIP
    C      2             300                   0.5             REPEAT
    B      1             200                   1.0             ONE_TIME
    D      0             0                     -               REGISTERED_ONLY
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from common.run_audit import TableRunRecord
from serving.gold_runner import BaseGold


class AggCustomerSegment(BaseGold):
    def build(self, rec: TableRunRecord) -> DataFrame:
        # 1. Chỉ số mua hàng của từng khách đã mua, xếp hạng doanh thu trong cùng nguồn
        buyers = (
            self.read("gold.fact_sales")
            .filter(~F.col("is_deleted"))
            .groupBy("customer_id", "_source_system")
            .agg(
                F.countDistinct("order_id").alias("_orders"),
                F.sum("gross_revenue_usd").alias("_revenue"),
                F.min("order_date").alias("first_order_date"),
                F.max("order_date").alias("last_order_date"),
            )
            .withColumn("_revenue_rank", F.percent_rank().over(
                Window.partitionBy("_source_system").orderBy(F.col("_revenue").desc())))
            .drop("_source_system")
        )

        # 2. Phân khúc (BR-12); khách không có trong buyers là chưa mua
        orders = F.col("_orders")
        segment = (F.when(orders.isNull(), "REGISTERED_ONLY")
                    .when(F.col("_revenue_rank") < self.cfg["vip_top_pct"], "VIP")
                    .when(orders == 1, "ONE_TIME")
                    .otherwise("REPEAT"))

        # 3. Mọi khách hiện tại ở Silver, kể cả khách chưa mua
        return self.read_current("silver.customers").join(buyers, "customer_id", "left").select(
            "customer_id",
            F.coalesce(orders, F.lit(0)).cast("int").alias("total_orders"),
            F.coalesce(F.col("_revenue"), F.lit(0)).cast("decimal(18,2)").alias("lifetime_revenue_usd"),
            "first_order_date", "last_order_date",
            segment.alias("customer_segment"),
            "_source_system",
        )

"""lakehouse.gold.fact_sales: grain 1 dòng hàng, incremental theo silver.sales._silver_updated_at.

BR-05: đơn giá / giá vốn chụp từ silver.products lúc dòng được nạp lần đầu. Khi dòng thay đổi ở Silver
(quantity, is_deleted...), MERGE cập nhật mọi cột trừ giá đã chụp; measure tính lại = quantity mới x giá đã chụp.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from common.run_audit import TableRunRecord
from common.watermark import get_table_max
from serving.base_gold import BaseGold
from serving.tables.dim_date import date_key


def _money(expr: Column) -> Column:
    return expr.cast("decimal(18,2)")


class FactSales(BaseGold):
    preserve_on_update = ("unit_price_usd", "unit_cost_usd", "price_snapshot_at")
    update_exprs = {
        "gross_revenue_usd": "CAST(source.quantity * target.unit_price_usd AS DECIMAL(18,2))",
        "total_cost_usd": "CAST(source.quantity * target.unit_cost_usd AS DECIMAL(18,2))",
        "gross_profit_usd": "CAST(source.quantity * (target.unit_price_usd - target.unit_cost_usd) AS DECIMAL(18,2))",
    }

    def build(self, rec: TableRunRecord) -> DataFrame | None:
        wm_col = self.cfg["watermark_column"]
        last = get_table_max(self.spark, self.target, wm_col)

        sales = self.read("silver.sales")
        if last is not None:
            sales = sales.filter(F.col(wm_col) > F.lit(last))

        # Chỉ đọc cột watermark để đếm batch, trước khi build đầy đủ
        stats = sales.agg(F.count("*").alias("n"), F.max(wm_col).alias("wm")).first()
        rec.rows_read = stats["n"]
        rec.set_watermarks(last, stats["wm"] if stats["n"] else last)
        if stats["n"] == 0:
            return None

        # Silver đảm bảo product_id tồn tại (DQ-05); left join để thiếu giá thì ghi lỗi NOT NULL thay vì mất dòng
        prices = F.broadcast(self.read("silver.products").select("product_id", "unit_price_usd", "unit_cost_usd"))
        qty, price, cost = F.col("quantity"), F.col("unit_price_usd"), F.col("unit_cost_usd")

        return sales.join(prices, "product_id", "left").select(
            "sales_line_id", "order_id", "order_number", "line_item",
            date_key("order_date").alias("order_date_key"), "order_date",
            date_key("effective_delivery_date").alias("delivery_date_key"), "delivery_date", "effective_delivery_date",
            "customer_id", "customer_code", "store_id", "store_code", "product_id", "product_code",
            "sales_channel", "delivery_status", "quantity",
            "unit_price_usd", "unit_cost_usd",
            _money(qty * price).alias("gross_revenue_usd"),
            _money(qty * cost).alias("total_cost_usd"),
            _money(qty * (price - cost)).alias("gross_profit_usd"),
            "delivery_days",
            F.current_timestamp().alias("price_snapshot_at"),
            "is_deleted", "_source_system", "_silver_updated_at",
        )

"""DAG tầng Gold (`gold`): Mô hình hóa Star Schema -> `lakehouse.gold.*`.

- Được điều phối bởi Master DAG `full_pipeline_DAG` (nên để `schedule=None`, không tự chạy theo lịch).
- Thứ tự phụ thuộc các bảng Dim & Fact:
    `[gold_dim_products, gold_dim_stores, gold_dim_date, gold_dim_customers] >> gold_fact_sales
        >> gold_agg_customer_segment >> done`
  Giải thích:
    1. 4 bảng chiều chỉ đọc Silver, độc lập với nhau, chạy trước `fact_sales` (fact tham chiếu dim).
    2. `fact_sales` chạy sau khi các chiều đã sẵn sàng.
    3. `agg_customer_segment` (số đơn, doanh thu trọn đời, phân khúc BR-12) đọc `gold.fact_sales`
       nên chạy sau fact.
- Cuối DAG phát Dataset `lakehouse://gold` qua `done_task("sales", "gold")`.
"""

from airflow import DAG

from dag_common import DAG_ARGS, done_task, gold_task

with DAG(
    dag_id="gold",
    schedule=None,  # Chỉ chạy khi Master DAG (full_pipeline_DAG) trigger
    tags=["medallion", "gold", "serving", "star_schema"],
    doc_md=__doc__,
    **DAG_ARGS,
):
    dim_products = gold_task("dim_products")
    dim_stores = gold_task("dim_stores")
    dim_date = gold_task("dim_date")

    dim_customers = gold_task("dim_customers")

    fact_sales = gold_task("fact_sales")
    agg_customer_segment = gold_task("agg_customer_segment")  # BR-12: đọc gold.fact_sales

    done = done_task("sales", "gold")

    # Các dim chạy trước -> fact_sales -> agg_customer_segment -> done
    [dim_products, dim_stores, dim_date, dim_customers] >> fact_sales >> agg_customer_segment >> done

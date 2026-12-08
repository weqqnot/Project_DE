"""DAG tầng Gold (`gold`): Mô hình hóa Star Schema -> `lakehouse.gold.*`.

- Được điều phối bởi Master DAG `full_pipeline_DAG` (nên để `schedule=None`, không tự chạy theo lịch).
- Thứ tự phụ thuộc các bảng Dim & Fact:
    `[gold_dim_products, gold_dim_stores, gold_dim_date] >> gold_fact_sales >> gold_dim_customers >> done`
  Giải thích:
    1. `dim_products`, `dim_stores`, `dim_date` là các bảng chiều độc lập, chạy trước để cung cấp
       surrogate key cho `fact_sales`.
    2. `fact_sales` chạy sau khi các chiều tham chiếu trên đã sẵn sàng.
    3. `dim_customers` đặt sau `fact_sales` vì theo code hiện tại (`src/serving/tables/dim_customers.py`),
       phân khúc khách hàng (`BR-12`) được tính toán trực tiếp từ `gold.fact_sales`.
- Cuối DAG phát Dataset `lakehouse://gold` qua `done_task("sales", "gold")` để `daily_report` tự chạy.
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
    

    done = done_task("sales", "gold")

    # Các dim nền tảng chạy trước -> fact_sales -> dim_customers (BR-12 đọc từ fact_sales) -> done
    [dim_products, dim_stores, dim_date, dim_customers] >> fact_sales >> done

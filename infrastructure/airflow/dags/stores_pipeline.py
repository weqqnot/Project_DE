"""Pipeline bảng stores: Oracle + CSV -> bronze.stores -> silver.stores (SCD2) -> gold.dim_stores.

Chạy hằng ngày. Xong thì báo Dataset lakehouse://stores cho sales_pipeline.
"""

from airflow import DAG

from dag_common import DAG_ARGS, bronze_task, done_task, gold_task, silver_task

with DAG(dag_id="stores_pipeline", schedule="@daily", tags=["stores"], doc_md=__doc__, **DAG_ARGS):
    (
        bronze_task("stores", "oracle")
        >> bronze_task("stores", "csv")  # nối tiếp: 2 nguồn ghi chung bảng bronze.stores
        >> silver_task("stores")
        >> gold_task("dim_stores")
        >> done_task("stores")
    )

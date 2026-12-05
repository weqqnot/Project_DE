"""Pipeline bảng customers: Oracle + CSV -> bronze.customers -> silver.customers (SCD2).

Chạy hằng ngày. Xong thì báo Dataset lakehouse://customers cho sales_pipeline.
dim_customers không nằm ở đây mà ở sales_pipeline, vì phân khúc khách (BR-12) tính trên fact_sales.
"""

from airflow import DAG

from dag_common import DAG_ARGS, bronze_task, done_task, silver_task

with DAG(dag_id="customers_pipeline", schedule="@daily", tags=["customers"], doc_md=__doc__, **DAG_ARGS):
    (
        bronze_task("customers", "oracle")
        >> bronze_task("customers", "csv")  # nối tiếp: 2 nguồn ghi chung bảng bronze.customers
        >> silver_task("customers")
        >> done_task("customers")
    )

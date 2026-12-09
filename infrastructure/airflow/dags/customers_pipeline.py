"""Pipeline bảng customers: Oracle + CSV -> bronze.customers -> silver.customers (SCD2) -> gold.dim_customers.

Chạy hằng ngày. Xong thì báo Dataset lakehouse://customers cho sales_pipeline.
Phân khúc khách (BR-12) tính trên fact_sales nên nằm ở sales_pipeline (agg_customer_segment).
"""

from airflow import DAG

from dag_common import DAG_ARGS, bronze_task, done_task, gold_task, silver_task


with DAG(dag_id="customers_pipeline", schedule="@daily", tags=["customers"], doc_md=__doc__, **DAG_ARGS):
    oracle = bronze_task("customers", "oracle")
    csv = bronze_task("customers", "csv")

    [oracle, csv] >> silver_task("customers") >> gold_task("dim_customers") >> done_task("customers")


"""DAG tầng Silver (`silver`): Làm sạch, kiểm tra DQ và áp dụng SCD2/SCD1 -> `lakehouse.silver.*`.

- Được điều phối bởi Master DAG `full_pipeline_DAG` (nên để `schedule=None`, không tự chạy theo lịch).
- Thứ tự phụ thuộc bắt buộc trên UI:
    `[silver_customers, silver_products, silver_stores] >> silver_sales`
  Lý do: `silver.sales` phải tra cứu khóa ngoại trên Silver của 3 bảng master (`DQ-05` trong
  `src/config/dq_rules.yaml`), nên 3 bảng master phải hoàn thành trước rồi mới chạy `silver_sales`.
- Lưu ý về Retry:
    - Lỗi hạ tầng/tạm thời (mất kết nối Spark/MinIO/REST): Airflow retry 1 lần theo `DAG_ARGS`.
    - Lỗi dữ liệu bẩn: `silver_runner.py` không fail job mà tự động đẩy dòng lỗi vào bảng
      quarantine (`DQ-01`..`DQ-05`) và ghi log vào `iceberg.audit.etl_run_log`.
"""

from airflow import DAG

from dag_common import DAG_ARGS, done_task, silver_task

with DAG(
    dag_id="silver",
    schedule=None,  # Chỉ chạy khi Master DAG (full_pipeline_DAG) trigger
    tags=["medallion", "silver", "transform", "dq"],
    doc_md=__doc__,
    **DAG_ARGS,
):
    # 3 bảng master (SCD Type 2)
    silver_customers = silver_task("customers")
    silver_products = silver_task("products")
    silver_stores = silver_task("stores")

    # Bảng giao dịch (SCD Type 1) — chỉ chạy sau khi cả 3 bảng master đã sạch ở Silver
    silver_sales = silver_task("sales")

    # Báo tầng Silver đã xong qua Dataset `lakehouse://silver` (hiện trên UI & Datasets)
    done = done_task("silver")

    [silver_customers, silver_products, silver_stores] >> silver_sales >> done

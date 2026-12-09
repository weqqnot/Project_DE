"""Master DAG (`full_pipeline_DAG`): Điều phối toàn bộ pipeline theo kiến trúc Medallion.

Luồng điều phối tuần tự (từ trên xuống dưới):
    `bronze` (Oracle & CSV -> Bronze)
        >> `silver` (DQ & SCD2/SCD1 -> Silver: Customers, Products, Stores -> Sales)
        >> `gold`   (Star Schema -> Gold: Dims -> Fact -> Dim Customers -> lakehouse://gold)
        >> `pipeline_completed`

Nguyên tắc thiết kế & vận hành:
    1. Tách biệt lịch chạy: Chỉ Master DAG có `schedule="0 3 * * *"` (10h sáng giờ VN). 3 DAG con (`bronze`, `silver`, `gold`)
       để `schedule=None` để không tự chạy song song hoặc tạo vòng lặp điều phối.
    2. Chờ hoàn tất đồng bộ: Mỗi `TriggerDagRunOperator` bật `wait_for_completion=True`,
       `allowed_states=["success"]`, `failed_states=["failed"]` -> tầng sau chỉ chạy khi tầng trước thành công.
    3. Retry đúng chỗ:
       - Ở Master DAG: đặt `retries=0` cho các task trigger (nếu DAG con fail, không tự trigger lại mù quáng).
       - Ở DAG con: cấu hình retry trong `DAG_ARGS` xử lý lỗi tạm thời; lỗi logic/cấu hình không retry
         (dùng `AirflowFailException`), còn lỗi dữ liệu được tách vào bảng quarantine ở Silver.
    4. Backfill có kiểm soát & Idempotent:
       - Truyền thống nhất `logical_date="{{ logical_date }}"` và `reset_dag_run=True` từ Master xuống DAG con.
       - Kết hợp `max_active_runs=1` để chạy tuần tự từng ngày khi backfill (`airflow dags backfill -s ... -e ... full_pipeline_DAG`).
       - Các job Spark đọc theo watermark / merge khóa tự nhiên nên đảm bảo tính idempotent, và tự ghi
         số dòng đọc/ghi + đối chiếu (`DQ-08`) vào `iceberg.audit.etl_run_log`.
"""

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from dag_common import DAG_ARGS

# Master DAG không retry bước Trigger (retry lỗi tạm thời đã nằm ở từng task trong DAG con)
TRIGGER_COMMON_ARGS = {
    "wait_for_completion": True,
    "poke_interval": 15,
    "allowed_states": ["success"],
    "failed_states": ["failed"],
    "logical_date": "{{ logical_date }}",  # Đồng bộ mốc thời gian khi chạy lịch hoặc backfill
    "reset_dag_run": True,                 # Idempotent: cho phép chạy lại / backfill cùng logical_date
    "retries": 0,
    "conf": {
        "triggered_by": "{{ dag.dag_id }}",
        "parent_run_id": "{{ run_id }}",
    },
}

with DAG(
    dag_id="full_pipeline_DAG",
    schedule="0 3 * * *",  # 03:00 UTC = 10:00 sáng hằng ngày theo giờ Việt Nam (UTC+7)
    tags=["master", "orchestrator", "medallion"],
    doc_md=__doc__,
    **DAG_ARGS,
):
    run_bronze = TriggerDagRunOperator(
        task_id="run_bronze",
        trigger_dag_id="bronze",
        **TRIGGER_COMMON_ARGS,
    )

    run_silver = TriggerDagRunOperator(
        task_id="run_silver",
        trigger_dag_id="silver",
        **TRIGGER_COMMON_ARGS,
    )

    run_gold = TriggerDagRunOperator(
        task_id="run_gold",
        trigger_dag_id="gold",
        **TRIGGER_COMMON_ARGS,
    )

    pipeline_completed = EmptyOperator(task_id="pipeline_completed")

    run_bronze >> run_silver >> run_gold >> pipeline_completed

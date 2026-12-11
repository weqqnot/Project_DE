"""Master DAG (`full_pipeline_DAG`): Điều phối toàn bộ pipeline theo kiến trúc Medallion.

Luồng điều phối tuần tự (từ trên xuống dưới):
    `bronze` (Oracle & CSV -> Bronze)
        >> `silver` (DQ & SCD2/SCD1 -> Silver: Customers, Products, Stores -> Sales)
        >> `gold`   (Star Schema -> Gold: Dims -> Fact -> agg_customer_segment -> lakehouse://gold)
        >> `pipeline_completed`

Nguyên tắc thiết kế & vận hành:
    1. Tách biệt lịch chạy: Chỉ Master DAG có `schedule="@daily"`. 3 DAG con (`bronze`, `silver`, `gold`)
       để `schedule=None` để không tự chạy song song hoặc tạo vòng lặp điều phối.
    2. Chờ hoàn tất đồng bộ: Mỗi `TriggerDagRunOperator` bật `wait_for_completion=True`,
       `allowed_states=["success"]`, `failed_states=["failed"]` -> tầng sau chỉ chạy khi tầng trước thành công.
    3. Retry đúng chỗ:
       - Ở Master DAG: đặt `retries=0` cho các task trigger (nếu DAG con fail, không tự trigger lại mù quáng).
       - Ở DAG con: `retries=1` trong `DAG_ARGS` cho lỗi tạm thời (mất kết nối, hết bộ nhớ...).
         Kiểm tra DQ không đạt (DQ-06/07/08) thì job thoát mã 3 -> `SparkJobOperator` báo
         `AirflowFailException`, task Failed ngay, không thử lại (chạy lại vẫn lỗi y hệt).
         Dòng lỗi (DQ-01..05) không làm task lỗi: được tách vào bảng quarantine ở Silver.
    4. Chạy lại & xử lý lại:
       - Job đọc theo mốc (watermark) lấy từ chính bảng đích, KHÔNG theo logical_date.
         -> Lỡ vài ngày không chạy: chỉ cần chạy 1 lần, job tự đọc hết phần chưa nạp.
         -> KHÔNG dùng `airflow dags backfill`: mỗi ngày backfill chỉ đọc "phần mới", không xử lý lại đúng ngày đó.
       - Xử lý lại một khoảng ngày ĐÃ nạp (nguồn sửa dữ liệu, sửa bug logic): Trigger DAG w/ config
         {"from_date": "2026-12-05", "to_date": "2026-12-05"}. Bronze đọc lại khoảng đó (ghi thêm); Silver/Gold tự nhận
         các dòng vừa nạp lại vì mốc của 2 tầng này là thời điểm nạp (_ingested_at, _silver_updated_at).
       - Silver/Gold MERGE theo khóa, bản cũ hơn không đè bản mới hơn -> chạy lại nhiều lần cho cùng kết quả.
         Số dòng đọc/ghi + đối chiếu (DQ-08) ghi vào audit.etl_run_log (load_mode = 'reload' khi xử lý lại).
       - `reset_dag_run=True` + `max_active_runs=1`: chạy lại cùng logical_date không bị trùng, không chạy chồng.
"""

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from alert_email import notify_dag_failure, notify_dag_success
from dag_common import DAG_ARGS

# Master DAG không retry bước Trigger (retry lỗi tạm thời đã nằm ở từng task trong DAG con)
TRIGGER_COMMON_ARGS = {
    # Task trong DAG con đã gửi thư lỗi chi tiết; Master chỉ gửi 1 thư [DỪNG] ở cấp DAG (bên dưới)
    "on_failure_callback": None,
    "wait_for_completion": True,
    "poke_interval": 15,
    "allowed_states": ["success"],
    "failed_states": ["failed"],
    "logical_date": "{{ logical_date }}",  # DAG con dùng cùng logical_date với Master
    "reset_dag_run": True,                 # Chạy lại cùng logical_date thì thay lượt cũ, không báo trùng
    "retries": 0,
    "conf": {
        "triggered_by": "{{ dag.dag_id }}",
        "parent_run_id": "{{ run_id }}",
        # Xử lý lại khoảng ngày (để trống = chạy bình thường). Chỉ DAG bronze dùng, xem RELOAD_ARGS
        "from_date": "{{ params.from_date or '' }}",
        "to_date": "{{ params.to_date or '' }}",
    },
}

with DAG(
    dag_id="full_pipeline_DAG",
    schedule="@daily",
    tags=["master", "orchestrator", "medallion"],
    doc_md=__doc__,
    # Form "Trigger DAG w/ config" trên giao diện Airflow; chạy theo lịch thì cả 2 để trống
    params={
        "from_date": Param(None, type=["null", "string"], format="date",
                           title="Xử lý lại từ ngày", description="Để trống = chạy bình thường theo mốc"),
        "to_date": Param(None, type=["null", "string"], format="date",
                         title="Xử lý lại đến ngày", description="Phải <= ngày đã nạp gần nhất"),
    },
    # Email (alert_email.py): thành công -> DAG, Status, Run ID, Batch; dừng -> tầng dừng + người phụ trách
    on_success_callback=notify_dag_success,
    on_failure_callback=notify_dag_failure,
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

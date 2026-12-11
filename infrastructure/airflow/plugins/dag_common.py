"""Phần dùng chung cho các DAG pipeline (customers, stores, products, sales).

Airflow tự thêm thư mục plugins/ vào PYTHONPATH, nên DAG import thẳng: from dag_common import ...

Gồm:
    1. Email báo lỗi                              notify_task_failure (nội dung thư: alert_email.py)
    2. Cấu hình chung của DAG                     DAG_ARGS
    3. Hàm tạo task cho từng tầng                 bronze_task -> silver_task -> gold_task -> done_task

Ví dụ một DAG:
    with DAG(dag_id="customers_pipeline", schedule="@daily", **DAG_ARGS):
        bronze_task("customers", "oracle") >> bronze_task("customers", "csv") >> silver_task("customers") >> done_task("customers")
"""

from datetime import datetime, timedelta

from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator

from alert_email import notify_task_failure
from spark_job_operator import SparkJobOperator

SRC = "/opt/airflow/src"  # thư mục src/ mount vào container (docker-compose.yml)


# =====================================================================
# 1. Email báo lỗi
# =====================================================================
# Mỗi task hỏng hẳn (hết lượt thử lại, hoặc lỗi DQ) gửi 1 thư chi tiết: loại lỗi, người phụ trách,
# trạng thái dữ liệu, link log (gắn vào default_args bên dưới).
# Thư thành công / thư dừng chỉ do full_pipeline_DAG gửi (full_pipeline_dag.py), DAG con không gửi.


# =====================================================================
# 2. Cấu hình chung của DAG
# =====================================================================

DAG_ARGS = {
    "start_date": datetime(2026, 1, 1),
    "catchup": False,
    "max_active_runs": 1,
    # Nạp lần đầu silver.sales (~10M dòng) mất 35 phút - 1h; các lần sau chỉ đọc phần mới
    "dagrun_timeout": timedelta(hours=4),
    "default_args": {
        "retries": 1,  # chỉ cho lỗi tạm thời; lỗi DQ không thử lại (spark_job_operator.py)
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=3),
        "on_failure_callback": notify_task_failure,  # chỉ gọi khi task hỏng hẳn, không gọi ở lần thử lại
    },
}

# Truyền vào mọi job spark-submit để ghi nhật ký audit.etl_run_log (xem src/common/run_audit.py)
RUN_CONTEXT_ARGS = [
    "--batch-code", "{{ run_id }}",
    "--dag-id", "{{ dag.dag_id }}",
    "--task-id", "{{ task.task_id }}",
    "--try-number", "{{ ti.try_number }}",
]

# Xử lý lại một khoảng ngày ở Bronze: Trigger DAG kèm config {"from_date": "2026-12-05", "to_date": "2026-12-05"}.
# Chạy theo lịch (không có config) -> chuỗi rỗng -> bronze_ingestor đọc phần mới theo mốc như bình thường.
RELOAD_ARGS = [
    "--from-date", "{{ (dag_run.conf or {}).get('from_date') or '' }}",
    "--to-date", "{{ (dag_run.conf or {}).get('to_date') or '' }}",
]

# Pool "spark" có 1 slot (tạo trong airflow-init, docker-compose.yml): worker Spark chỉ có 2 core / 2G,
# nên mọi job Spark của mọi DAG chạy lần lượt; job chưa tới lượt chờ ở trạng thái scheduled.
SPARK_ARGS = {"conn_id": "spark_default", "deploy_mode": "client", "pool": "spark"}


# =====================================================================
# 3. Hàm tạo task cho từng tầng
# =====================================================================

def bronze_task(table: str, source: str, task_id: str | None = None) -> SparkJobOperator:
    """Nạp 1 nguồn (oracle | csv) của 1 bảng vào Bronze. Không có dữ liệu mới -> task Skipped.
    DAG chạy kèm config from_date/to_date -> xử lý lại khoảng ngày đó (xem RELOAD_ARGS).

    task_id: mặc định 'bronze_<source>' (dùng cho DAG riêng từng bảng).
             Khi gom nhiều bảng vào chung 1 TaskGroup (như full_pipeline_DAG), truyền thêm
             task_id=f'bronze_{table}_{source}' để tránh trùng task_id.
    """
    return SparkJobOperator(
        task_id=task_id or f"bronze_{source}",
        application=f"{SRC}/ingestion/bronze_ingestor.py",
        application_args=["--source", source, "--tables", table, *RELOAD_ARGS, *RUN_CONTEXT_ARGS],
        trigger_rule="all_done",  # 2 nguồn độc lập: Oracle lỗi / không có gì mới thì CSV vẫn chạy
        **SPARK_ARGS,
    )


def silver_task(table: str) -> SparkJobOperator:
    """Bronze -> Silver. Chỉ chạy khi có ít nhất 1 nguồn có dữ liệu mới và không nguồn nào lỗi.
    Kiểm tra DQ không đạt -> task Failed ngay, không thử lại (xem spark_job_operator.py)."""
    return SparkJobOperator(
        task_id=f"silver_{table}",
        application=f"{SRC}/transform/silver_runner.py",
        application_args=["--tables", table, *RUN_CONTEXT_ARGS],
        trigger_rule="none_failed_min_one_success",
        **SPARK_ARGS,
    )


def gold_task(table: str) -> SparkJobOperator:
    """Silver -> Gold. Chạy cả khi Silver không có gì mới, vì bảng khác có thể đã đổi
    (vd khách đổi tên -> dim_customers). Dim chỉ ghi dòng thay đổi, fact chỉ đọc phần mới.
    Kiểm tra DQ không đạt -> task Failed ngay, không thử lại (xem spark_job_operator.py)."""
    return SparkJobOperator(
        task_id=f"gold_{table}",
        application=f"{SRC}/serving/gold_runner.py",
        application_args=["--tables", table, *RUN_CONTEXT_ARGS],
        trigger_rule="none_failed",
        **SPARK_ARGS,
    )


def done_task(table: str, *also: str) -> EmptyOperator:
    """Báo bảng đã xong trong ngày qua Dataset lakehouse://<bảng>, kể cả khi không có dữ liệu mới.
    Có task trước bị lỗi thì không báo, nên DAG đang chờ Dataset này (vd sales_pipeline) không chạy.

    also: tên Dataset báo thêm, vd done_task("sales", "gold") báo cả lakehouse://sales và lakehouse://gold.
    """
    outlets = [Dataset(f"lakehouse://{name}") for name in (table, *also)]
    return EmptyOperator(task_id="done", outlets=outlets, trigger_rule="none_failed")

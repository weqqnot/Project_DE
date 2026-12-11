"""DAG tầng Bronze (`bronze`): Nạp dữ liệu thô từ Oracle và CSV vào `lakehouse.bronze.*`.

- Được điều phối bởi Master DAG `full_pipeline_DAG` (nên để `schedule=None`, không tự chạy theo lịch).
- Gom thành 2 TaskGroup theo nguồn dữ liệu:
    1. `oracle`: nạp 4 bảng (customers, products, stores, sales) từ Oracle DB.
    2. `csv`:    nạp 4 bảng (customers, products, stores, sales) từ thư mục CSV.
- Với từng bảng, task Oracle chạy trước rồi mới tới CSV (`oracle_<table> >> csv_<table>`)
  để 2 nguồn ghi tuần tự vào cùng 1 bảng Iceberg `lakehouse.bronze.<table>`, tránh xung đột ghi.
- Nếu nguồn nào không có dữ liệu mới -> `SparkJobOperator` tự động chuyển trạng thái `Skipped` (exit code 99).
"""

from airflow import DAG
from airflow.utils.task_group import TaskGroup

from dag_common import DAG_ARGS, bronze_task, done_task

TABLES = ("customers", "products", "stores", "sales")

with DAG(
    dag_id="bronze",
    schedule=None,  # Chỉ chạy khi Master DAG (full_pipeline_DAG) trigger
    tags=["medallion", "bronze", "ingestion"],
    doc_md=__doc__,
    **DAG_ARGS,
):
    # =========================================================================
    # Group 1: Nguồn Oracle DB -> lakehouse.bronze.<table>
    # =========================================================================
    with TaskGroup(group_id="oracle", tooltip="Nạp dữ liệu từ Oracle DB vào Bronze"):
        oracle_tasks = {
            tbl: bronze_task(tbl, "oracle", task_id=tbl)
            for tbl in TABLES
        }

    # =========================================================================
    # Group 2: Nguồn CSV -> lakehouse.bronze.<table>
    # =========================================================================
    with TaskGroup(group_id="csv", tooltip="Nạp dữ liệu từ file CSV vào Bronze"):
        csv_tasks = {
            tbl: bronze_task(tbl, "csv", task_id=tbl)
            for tbl in TABLES
        }

    # =========================================================================
    # Dependency theo từng bảng: Oracle xong -> CSV mới ghi vào cùng bảng Bronze
    # =========================================================================
    for tbl in TABLES:
        oracle_tasks[tbl] >> csv_tasks[tbl]

    # Báo tầng Bronze đã xong qua Dataset `lakehouse://bronze` (hiện trên UI & Datasets).
    # `done` nối sau cả task Oracle: CSV chạy cả khi Oracle lỗi (all_done), nên nếu chỉ nối sau CSV
    # thì DAG vẫn success và che mất lỗi Oracle. Oracle Skipped (không có dữ liệu mới) vẫn qua (none_failed).
    done = done_task("bronze")
    [*oracle_tasks.values(), *csv_tasks.values()] >> done

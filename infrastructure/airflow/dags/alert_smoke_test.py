"""Kiểm tra email cảnh báo: chạy tay với conf {"mode": "success" | "failed" | "killed"} rồi xem thư ở Mailpit (http://localhost:8025).

    success -> 1 thư [SUCCESS]
    failed  -> 1 thư [LỖI KỸ THUẬT] của task probe + 1 thư [DỪNG] của DAG
    killed  -> như failed (task bị kill giữa chừng)
"""

import pendulum

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from alert_email import notify_dag_failure, notify_dag_success, notify_task_failure


with DAG(
    dag_id="alert_smoke_test",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    default_args={"retries": 0, "on_failure_callback": notify_task_failure},
    params={
        "mode": Param("success", type="string", enum=["success", "failed", "killed"]),
    },
    on_success_callback=notify_dag_success,
    on_failure_callback=notify_dag_failure,
):
    BashOperator(
        task_id="probe",
        env={"TEST_MODE": "{{ dag_run.conf.get('mode', 'success') }}"},
        append_env=True,
        bash_command="""
            case "$TEST_MODE" in
                success) exit 0 ;;
                failed) exit 1 ;;
                killed) kill -KILL "$$" ;;
                *) exit 2 ;;
            esac
        """,
    )

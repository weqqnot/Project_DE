import os
from html import escape

from airflow.utils.email import send_email


def _send_result_email(context, status):
    run = context["dag_run"]

    send_email(
        to=[os.environ["AIRFLOW_ALERT_EMAIL_TO"]],
        subject=f"[Airflow][{status}] {run.dag_id}",
        html_content=(
            f"<p>Status: {status}</p>"
            f"<p>DAG: {escape(run.dag_id)}</p>"
            f"<p>Run ID: {escape(run.run_id)}</p>"
        ),
    )


def notify_success(context):
    _send_result_email(context, "SUCCESS")


def notify_failure(context):
    _send_result_email(context, "FAILED")
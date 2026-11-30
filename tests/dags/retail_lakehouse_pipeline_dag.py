import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule

from ops_checks import (
    check_status,
    report_duration,
    report_latency,
    report_resources,
    summarize_ops,
)


CHILD_RUN_ID = "{{ dag_run.run_id | replace(':', '_') | replace('+', '_') }}"
CHILD_CONF = {
    "batch_id": CHILD_RUN_ID,
    "source_mode": "{{ dag_run.conf.get('source_mode', 'oracle') }}",
    "target_suffix": "{{ dag_run.conf.get('target_suffix', '') }}",
}

with DAG(
    dag_id="retail_lakehouse_pipeline",
    description="Orchestrate Oracle ingest, Silver, Gold, and final Ops checks",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "oracle", "bronze", "silver", "gold", "ops"],
) as dag:
    run_ingest = TriggerDagRunOperator(
        task_id="run_ingest_oracle_bronze",
        trigger_dag_id="ingest_oracle_bronze",
        trigger_run_id=CHILD_RUN_ID,
        conf=CHILD_CONF,
        reset_dag_run=True,
        wait_for_completion=True,
        poke_interval=15,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    run_silver = TriggerDagRunOperator(
        task_id="run_transform_silver",
        trigger_dag_id="transform_silver",
        trigger_run_id=CHILD_RUN_ID,
        conf=CHILD_CONF,
        reset_dag_run=True,
        wait_for_completion=True,
        poke_interval=15,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    run_gold = TriggerDagRunOperator(
        task_id="run_build_gold",
        trigger_dag_id="build_gold_star",
        trigger_run_id=CHILD_RUN_ID,
        conf=CHILD_CONF,
        reset_dag_run=True,
        wait_for_completion=True,
        poke_interval=15,
        allowed_states=["success"],
        failed_states=["failed"],
    )

    ops_check_status = PythonOperator(
        task_id="ops_check_status",
        python_callable=check_status,
        trigger_rule=TriggerRule.ALL_DONE,
    )
    ops_report_duration = PythonOperator(
        task_id="ops_report_duration",
        python_callable=report_duration,
        trigger_rule=TriggerRule.ALL_DONE,
    )
    ops_report_resources = PythonOperator(
        task_id="ops_report_resources",
        python_callable=report_resources,
        trigger_rule=TriggerRule.ALL_DONE,
    )
    ops_report_latency = PythonOperator(
        task_id="ops_report_latency",
        python_callable=report_latency,
        trigger_rule=TriggerRule.ALL_DONE,
    )
    ops_summary = PythonOperator(
        task_id="ops_summary",
        python_callable=summarize_ops,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    run_ingest >> run_silver >> run_gold
    run_gold >> [
        ops_check_status,
        ops_report_duration,
        ops_report_resources,
        ops_report_latency,
    ] >> ops_summary

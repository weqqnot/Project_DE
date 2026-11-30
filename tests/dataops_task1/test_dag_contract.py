"""Contract tests for the staged DataOps DAGs; these tests never execute Spark jobs."""

import os
import tempfile
from datetime import timedelta
from pathlib import Path

if os.name == "nt":
    airflow_home = Path(tempfile.gettempdir()) / "project-de-airflow-test"
    airflow_home.mkdir(parents=True, exist_ok=True)
    os.environ["AIRFLOW_HOME"] = str(airflow_home)
    Path("/tmp/project-de-airflow-test").mkdir(parents=True, exist_ok=True)
    os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = (
        "sqlite:////tmp/project-de-airflow-test/airflow.db"
    )
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")

from airflow.models import DagBag
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

DAG_DIR = Path(__file__).resolve().parent / "dags"
DAG_BAG = DagBag(dag_folder=str(DAG_DIR), include_examples=False)


def test_staged_dags_parse_without_import_errors():
    assert DAG_BAG.import_errors == {}
    assert set(DAG_BAG.dags) == {
        "bronze_ingestion",
        "silver_transformation",
        "gold_serving",
    }


def test_spark_tasks_receive_run_context_and_operational_limits():
    expected_limits = {
        "bronze_ingestion": (timedelta(hours=3), {
            "submit_oracle_bronze": timedelta(hours=3),
            "submit_csv_bronze": timedelta(hours=1),
        }),
        "silver_transformation": (timedelta(hours=3), {
            "silver_customers": timedelta(hours=3),
            "silver_stores": timedelta(hours=3),
            "silver_products": timedelta(hours=3),
            "silver_sales": timedelta(hours=3),
        }),
        "gold_serving": (timedelta(hours=2), {
            "gold_dim_date": timedelta(hours=2),
            "gold_dim_products": timedelta(hours=2),
            "gold_dim_stores": timedelta(hours=2),
            "gold_fact_sales": timedelta(hours=2),
            "gold_dim_customers": timedelta(hours=2),
        }),
    }

    for dag_id, (execution_timeout, task_slas) in expected_limits.items():
        dag = DAG_BAG.dags[dag_id]
        assert dag.dagrun_timeout == timedelta(hours=4)
        for task_id, sla in task_slas.items():
            task = dag.get_task(task_id)
            assert isinstance(task, SparkSubmitOperator)
            args = task.application_args
            assert args[args.index("--batch-code") + 1] == "{{ run_id }}"
            assert args[args.index("--dag-id") + 1] == "{{ dag.dag_id }}"
            assert args[args.index("--task-id") + 1] == "{{ task.task_id }}"
            assert args[args.index("--try-number") + 1] == "{{ ti.try_number }}"
            assert task.retries == 1
            assert task.retry_delay == timedelta(minutes=5)
            assert task.execution_timeout == execution_timeout
            assert task.sla == sla


def test_silver_and_gold_dependencies_follow_table_configs():
    silver = DAG_BAG.dags["silver_transformation"]
    assert silver.get_task("silver_sales").upstream_task_ids == {
        "silver_customers",
        "silver_stores",
        "silver_products",
    }
    assert silver.get_task("silver_done").upstream_task_ids == {
        "silver_customers",
        "silver_stores",
        "silver_products",
        "silver_sales",
    }

    gold = DAG_BAG.dags["gold_serving"]
    assert gold.get_task("gold_fact_sales").upstream_task_ids == {
        "gold_dim_date",
        "gold_dim_products",
        "gold_dim_stores",
    }
    assert gold.get_task("gold_dim_customers").upstream_task_ids == {
        "gold_fact_sales",
    }
    assert gold.get_task("gold_done").upstream_task_ids == {
        "gold_dim_date",
        "gold_dim_products",
        "gold_dim_stores",
        "gold_fact_sales",
        "gold_dim_customers",
    }


def test_datasets_connect_the_three_layers():
    bronze = DAG_BAG.dags["bronze_ingestion"]
    assert bronze.schedule_interval == "@daily"
    assert {
        dataset.uri
        for dataset in bronze.get_task("submit_oracle_bronze").outlets
    } == {"lakehouse://bronze/oracle"}
    assert {
        dataset.uri
        for dataset in bronze.get_task("submit_csv_bronze").outlets
    } == {"lakehouse://bronze/csv"}
    assert {
        dataset.uri
        for dataset in DAG_BAG.dags["silver_transformation"].get_task("silver_done").outlets
    } == {"lakehouse://silver/"}
    assert {
        dataset.uri
        for dataset in DAG_BAG.dags["gold_serving"].get_task("gold_done").outlets
    } == {"lakehouse://gold/"}


def test_scheduled_dags_are_paused_and_do_not_automatically_catch_up():
    for dag_id in DAG_BAG.dags:
        dag = DAG_BAG.dags[dag_id]
        assert dag.catchup is False
        assert dag.is_paused_upon_creation is True
        assert dag.max_active_runs == 1

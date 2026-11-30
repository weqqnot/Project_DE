# Task 1 - DataOps orchestration prototype

This prototype stays outside `tests/dags/` because Docker Compose mounts that folder
directly into Airflow. It is not loaded by the current Airflow scheduler.

## What the three DAGs do

1. `bronze_ingestion` submits the existing Oracle and CSV ingestion jobs. Each task
   publishes a Bronze Dataset only after it succeeds.
2. `silver_transformation` waits until both Bronze Datasets have been updated. It
   creates one Spark task per enabled table in `src/config/silver_tables.yaml` and
   follows each table's `depends_on`.
3. `gold_serving` waits for the Silver Dataset, then creates one Spark task per
   enabled Gold table and follows the configured `depends_on`.

Every Spark task passes the Airflow `run_id`, DAG ID, task ID, and attempt number
to the existing `RunContext` arguments. Retries, task execution timeouts, DAG-run
timeouts, and SLA targets are declared separately: an SLA is a lateness target,
while an execution timeout stops a task that runs too long.

## Validate without running ETL

From the repository root:

```powershell
.\.venv\Scripts\python.exe -m pytest tests\dataops_task1\test_dag_contract.py -q
```

These tests parse the DAGs and inspect their task graph and settings. They do not
submit Spark jobs or write to Iceberg.

## Backfill boundary

The Bronze DAG has a daily schedule and supports manually creating historical
Airflow runs with `airflow dags backfill`. It currently has `catchup=False` so
ordinary scheduler startup does not launch every missed interval.

That only replays Airflow runs; it is not yet a date-bounded data backfill. The
Oracle job filters by its latest `updated_at` watermark, and the CSV job selects
files newer than its latest `_file_date`. Neither currently accepts the Airflow
data interval. Also, Dataset-triggered Silver/Gold runs are freshness-driven and
are not guaranteed to create one downstream run for every historical Bronze run.
Do not treat this as a complete historical recovery workflow until the source
jobs and cross-layer backfill strategy are designed.

## Before mounting into Airflow

The Spark operators call the real project jobs and target the real Bronze/Silver/
Gold tables. Keep this prototype unmounted and only parse it until the team agrees
to test against the shared lakehouse. When approved, reconcile these files with
`infrastructure/airflow/dags/`; do not copy them over Trang's DAGs without review.

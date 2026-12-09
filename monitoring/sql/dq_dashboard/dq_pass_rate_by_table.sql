WITH ranked_runs AS (
    SELECT
        batch_id,
        batch_code,
        dag_id,
        task_id,
        job_name,
        target_table,
        COALESCE(try_number, 1) AS try_number,
        status,
        COALESCE(rows_read, 0) AS rows_read,
        started_at,
        at_timezone(started_at, 'Asia/Ho_Chi_Minh') AS started_at_local,
        ROW_NUMBER() OVER (
            PARTITION BY
                COALESCE(batch_code, batch_id),
                COALESCE(dag_id, ''),
                COALESCE(task_id, job_name),
                target_table
            ORDER BY COALESCE(try_number, 1) DESC, started_at DESC
        ) AS attempt_rank
    FROM iceberg.audit.etl_run_log
    WHERE target_table LIKE 'lakehouse.silver.%'
      AND started_at >= current_timestamp - INTERVAL '30' DAY
),
latest_runs AS (
    SELECT
        split_part(target_table, '.', 3) AS table_name,
        CAST(started_at_local AS DATE) AS run_day,
        status,
        rows_read
    FROM ranked_runs
    WHERE attempt_rank = 1
),
daily_runs AS (
    SELECT table_name, run_day, SUM(rows_read) AS total_records
    FROM latest_runs
    WHERE status = 'SUCCESS'
    GROUP BY table_name, run_day
),
rejects_by_table_day AS (
    -- Quarantine giữ metadata batch Bronze; đối chiếu với lượt chạy Silver theo bảng và ngày giờ Việt Nam.
    SELECT
        table_rejects AS table_name,
        CAST(at_timezone(_quarantined_at, 'Asia/Ho_Chi_Minh') AS DATE) AS run_day,
        COUNT(DISTINCT _quarantine_id) AS rejected_records
    FROM iceberg.quarantine.silver_rejects
    WHERE _quarantined_at >= current_timestamp - INTERVAL '30' DAY
    GROUP BY
        table_rejects,
        CAST(at_timezone(_quarantined_at, 'Asia/Ho_Chi_Minh') AS DATE)
),
records AS (
    SELECT
        runs.table_name,
        runs.run_day,
        runs.total_records,
        COALESCE(rejects.rejected_records, 0) AS rejected_records,
        GREATEST(
            runs.total_records - COALESCE(rejects.rejected_records, 0),
            0
        ) AS valid_records
    FROM daily_runs AS runs
    LEFT JOIN rejects_by_table_day AS rejects
        ON runs.table_name = rejects.table_name
       AND runs.run_day = rejects.run_day
)
SELECT
    table_name,
    SUM(total_records) AS total_records,
    SUM(valid_records) AS valid_records,
    SUM(rejected_records) AS rejected_records,
    ROUND(
        100.0E0 * SUM(valid_records) / NULLIF(SUM(total_records), 0),
        2
    ) AS dq_pass_rate_pct
FROM records
GROUP BY table_name

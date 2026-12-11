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
),
rule_counts AS (
    SELECT
        rule_code,
        table_name,
        violations,
        CASE rule_code
            WHEN 'DQ-01' THEN 'DQ-01 Completeness'
            WHEN 'DQ-02' THEN 'DQ-02 Range'
            WHEN 'DQ-03' THEN 'DQ-03 Consistency'
            WHEN 'DQ-04' THEN 'DQ-04 Date validity'
            WHEN 'DQ-05' THEN 'DQ-05 Referential integrity'
            WHEN 'DQ-06' THEN 'DQ-06 Uniqueness'
        END AS rule_name
    FROM (
        SELECT
            rule_code,
            table_name,
            COUNT(*) AS violations
        FROM (
            SELECT DISTINCT
                rejects._batch_id,
                rejects._quarantine_id,
                rejects.table_rejects AS table_name,
                TRIM(error_codes.rule_code) AS rule_code
            FROM iceberg.quarantine.silver_rejects AS rejects
            CROSS JOIN UNNEST(SPLIT(rejects._error_code, ',')) AS error_codes(rule_code)
            WHERE rejects._quarantined_at >= current_timestamp - INTERVAL '30' DAY
              AND TRIM(error_codes.rule_code) IN ('DQ-01', 'DQ-02', 'DQ-03', 'DQ-04', 'DQ-05')
        ) AS row_violations
        GROUP BY rule_code, table_name

        UNION ALL

        SELECT
            'DQ-06' AS rule_code,
            split_part(table_name, '.', 3) AS table_name,
            SUM(rows_failed) AS violations
        FROM iceberg.audit.dq_check_results
        WHERE layer = 'silver'
          AND rule_code = 'DQ-06'
          AND rows_failed > 0
          AND checked_at >= current_timestamp - INTERVAL '30' DAY
        GROUP BY split_part(table_name, '.', 3)
    )
)
SELECT
    COALESCE(SUM(total_records), 0) AS total_records,
    COALESCE(SUM(valid_records), 0) AS valid_records,
    COALESCE(SUM(rejected_records), 0) AS rejected_records,
    ROUND(
        100.0E0 * COALESCE(SUM(valid_records), 0)
        / NULLIF(SUM(total_records), 0),
        2
    ) AS dq_pass_rate_pct,
    (SELECT COUNT(DISTINCT rule_code)
     FROM rule_counts WHERE violations > 0) AS failed_rules,
    (SELECT COUNT(DISTINCT table_name)
     FROM rule_counts WHERE violations > 0) AS affected_tables
FROM records

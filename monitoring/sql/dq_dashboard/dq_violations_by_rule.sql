WITH rule_counts AS (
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
SELECT rule_name, SUM(violations) AS violation_count
FROM rule_counts
WHERE violations > 0
GROUP BY rule_name

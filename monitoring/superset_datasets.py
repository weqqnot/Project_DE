"""Định nghĩa SQL và schema của các Virtual Dataset dùng cho Ops Dashboard."""

DATASETS_SQL = {
    "mon_docker_containers": """
        SELECT DISTINCT ON (container_name)
            container_name AS service_container,
            health_status AS trang_thai_health,
            container_status AS trang_thai_docker,
            cpu_pct AS cpu_phan_tram,
            mem_used_mb AS ram_da_dung_mb,
            mem_limit_mb AS ram_gioi_han_mb,
            mem_pct AS ram_phan_tram,
            disk_size_mb AS disk_container_mb,
            collected_at AT TIME ZONE 'Asia/Ho_Chi_Minh' AS cap_nhat_luc,
            CASE WHEN health_status = 'HEALTHY' THEN 1 ELSE 0 END AS la_healthy,
            CASE WHEN health_status = 'UNHEALTHY' THEN 1 ELSE 0 END AS la_unhealthy
        FROM ops.docker_container_metrics
        ORDER BY container_name, collected_at DESC
    """,
    "mon_dag_summary": """
        SELECT
            d.dag_id,
            CASE WHEN d.is_paused THEN 'Paused' ELSE 'Active' END AS trang_thai_dag,
            COALESCE(d.schedule_interval, 'Manual') AS lich_chay,
            COUNT(r.run_id) AS tong_luot_chay,
            SUM(CASE WHEN r.state = 'success' THEN 1 ELSE 0 END) AS so_lan_success,
            SUM(CASE WHEN r.state = 'failed'  THEN 1 ELSE 0 END) AS so_lan_failed,
            SUM(CASE WHEN r.state = 'running' THEN 1 ELSE 0 END) AS dang_chay,
            ROUND(AVG(EXTRACT(EPOCH FROM (r.end_date - r.start_date)))::numeric, 1) AS thoi_gian_tb_giay,
            MAX(r.execution_date) AT TIME ZONE 'Asia/Ho_Chi_Minh' AS lan_chay_gan_nhat,
            CASE WHEN NOT d.is_paused THEN 1 ELSE 0 END AS la_active,
            CASE WHEN d.is_paused THEN 1 ELSE 0 END AS la_paused
        FROM public.dag d
        LEFT JOIN public.dag_run r ON d.dag_id = r.dag_id
        WHERE d.is_active = true
        GROUP BY d.dag_id, d.is_paused, d.schedule_interval
    """,
    "mon_dag_runs": """
        SELECT
            dag_id,
            run_id,
            state AS trang_thai,
            run_type AS loai_chay,
            execution_date AT TIME ZONE 'Asia/Ho_Chi_Minh' AS ngay_chay,
            start_date AT TIME ZONE 'Asia/Ho_Chi_Minh' AS bat_dau,
            end_date AT TIME ZONE 'Asia/Ho_Chi_Minh' AS ket_thuc,
            ROUND(COALESCE(EXTRACT(EPOCH FROM (end_date - start_date)), 0)::numeric, 1) AS thoi_gian_giay,
            CASE WHEN state = 'success' THEN 1 ELSE 0 END AS la_thanh_cong,
            CASE WHEN state = 'failed'  THEN 1 ELSE 0 END AS la_that_bai,
            CASE WHEN state = 'running' THEN 1 ELSE 0 END AS la_dang_chay
        FROM public.dag_run
        ORDER BY execution_date DESC NULLS LAST
        LIMIT 300
    """,
    "mon_task_status_summary": """
        WITH recent_tasks AS (
            -- Giữ cùng phạm vi 1,000 task mới nhất với dataset Task detail.
            SELECT state
            FROM public.task_instance
            ORDER BY COALESCE(start_date, queued_dttm) DESC NULLS LAST
            LIMIT 1000
        ),
        target_states AS (
            -- Luôn có đủ ba trạng thái trong biểu đồ, kể cả khi số lượng bằng 0.
            SELECT 'success'::text AS task_status
            UNION ALL SELECT 'failed'
            UNION ALL SELECT 'running'
        )
        SELECT
            target_states.task_status,
            COUNT(recent_tasks.state) AS task_count
        FROM target_states
        LEFT JOIN recent_tasks
            ON recent_tasks.state = target_states.task_status
        GROUP BY target_states.task_status
    """,
    "mon_tasks": """
        SELECT
            dag_id,
            task_id,
            run_id,
            COALESCE(state, 'scheduled') AS trang_thai,
            ROUND(COALESCE(duration, 0)::numeric, 1) AS thoi_gian_giay,
            try_number AS lan_thu,
            GREATEST(COALESCE(try_number, 1) - 1, 0) AS so_lan_retry,
            start_date AT TIME ZONE 'Asia/Ho_Chi_Minh' AS bat_dau,
            end_date AT TIME ZONE 'Asia/Ho_Chi_Minh' AS ket_thuc,
            CASE WHEN state = 'success' THEN 1 ELSE 0 END AS la_success,
            CASE WHEN state = 'failed'  THEN 1 ELSE 0 END AS la_failed,
            CASE WHEN state = 'running' THEN 1 ELSE 0 END AS la_running
        FROM public.task_instance
        ORDER BY COALESCE(start_date, queued_dttm) DESC NULLS LAST
        LIMIT 1000
    """,
}

DATASET_SCHEMAS = {
    "mon_docker_containers": "ops",
    "mon_dag_summary": "public",
    "mon_dag_runs": "public",
    "mon_task_status_summary": "public",
    "mon_tasks": "public",
}

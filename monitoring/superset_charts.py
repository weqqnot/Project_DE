"""Định nghĩa và tạo các Chart của Ops Dashboard trên Superset."""

from monitoring.superset_dashboard_setup import adhoc_metric, upsert_chart


def build_charts(client, existing: dict[str, int], ds: dict[str, int]) -> dict[str, int]:
    """Tạo/cập nhật chart cấu hình sẵn; trả về ánh xạ tên chart sang ID."""
    charts: dict[str, int] = {}

    # Tóm tắt tình trạng container bằng donut, bảng bên cạnh giữ thông tin từng service.
    if "Tổng quan trạng thái Container" not in existing and "Container Health Summary" in existing:
        existing["Tổng quan trạng thái Container"] = existing.pop("Container Health Summary")
    if "Tổng quan trạng thái Container" not in existing and "Container HEALTHY" in existing:
        existing["Tổng quan trạng thái Container"] = existing.pop("Container HEALTHY")
    container_count_metric = adhoc_metric("service_container", "COUNT", "Số Container")
    charts["Tổng quan trạng thái Container"] = upsert_chart(
        client,
        existing,
        "Tổng quan trạng thái Container",
        "pie",
        ds["mon_docker_containers"],
        {
            "groupby": ["trang_thai_health"],
            "metric": container_count_metric,
            "show_labels": True,
            "show_legend": True,
            "donut": True,
            "show_total": True,
            "label_colors": {
                "HEALTHY": "#008000",
                "UNHEALTHY": "#FF0000",
                "UNKNOWN": "#808080",
            },
        },
        {
            "groupby": ["trang_thai_health"],
            "metrics": [container_count_metric],
            "row_limit": 10,
        },
    )
    service_columns = [
        "service_container",
        "trang_thai_health",
        "trang_thai_docker",
        "cap_nhat_luc",
    ]
    charts["Trạng thái các Services Container"] = upsert_chart(
        client,
        existing,
        "Trạng thái các Services Container",
        "table",
        ds["mon_docker_containers"],
        {"query_mode": "raw", "all_columns": service_columns, "row_limit": 30},
        {"columns": service_columns, "row_limit": 30},
    )

    # KPI tổng hợp DAG, Run và các trạng thái pipeline.
    dag_count_metric = adhoc_metric("dag_id", "COUNT", "Tổng DAG")
    charts["Tổng số DAG"] = upsert_chart(
        client,
        existing,
        "Tổng số DAG",
        "big_number_total",
        ds["mon_dag_summary"],
        {
            "metric": dag_count_metric,
            "y_axis_format": "SMART_NUMBER",
            "subheader": "DAG đang kích hoạt trong Airflow",
        },
        {"metrics": [dag_count_metric]},
    )

    active_dag_metric = adhoc_metric("la_active", "SUM", "DAG Active")
    charts["DAG Active / Paused"] = upsert_chart(
        client,
        existing,
        "DAG Active / Paused",
        "big_number_total",
        ds["mon_dag_summary"],
        {
            "metric": active_dag_metric,
            "y_axis_format": "SMART_NUMBER",
            "subheader": "Số DAG đang bật (Unpaused)",
        },
        {"metrics": [active_dag_metric]},
    )

    dag_run_metric = adhoc_metric("run_id", "COUNT", "Tổng DAG Runs")
    charts["Tổng DAG Runs"] = upsert_chart(
        client,
        existing,
        "Tổng DAG Runs",
        "big_number_total",
        ds["mon_dag_runs"],
        {
            "metric": dag_run_metric,
            "y_axis_format": "SMART_NUMBER",
            "subheader": "Tổng lượt chạy pipeline",
        },
        {"metrics": [dag_run_metric]},
    )

    failed_dag_metric = adhoc_metric("la_that_bai", "SUM", "DAG Failed")
    charts["DAG Runs Failed"] = upsert_chart(
        client,
        existing,
        "DAG Runs Failed",
        "big_number_total",
        ds["mon_dag_runs"],
        {
            "metric": failed_dag_metric,
            "y_axis_format": "SMART_NUMBER",
            "subheader": "Số lượt chạy DAG thất bại",
        },
        {"metrics": [failed_dag_metric]},
    )

    # Dùng lại chart Task Success đã có để đổi thành biểu đồ donut trạng thái Task.
    if "Trạng thái Task" not in existing and "Task Success" in existing:
        existing["Trạng thái Task"] = existing.pop("Task Success")
    task_count_metric = adhoc_metric("task_count", "SUM", "Số Task")
    charts["Trạng thái Task"] = upsert_chart(
        client,
        existing,
        "Trạng thái Task",
        "pie",
        ds["mon_task_status_summary"],
        {
            "groupby": ["task_status"],
            "metric": task_count_metric,
            "show_labels": True,
            "show_legend": True,
            "donut": True,
            "show_total": True,
            "label_colors": {
                "success": "#008000",
                "failed": "#FF0000",
                "running": "#90EE90",
            },
        },
        {
            "groupby": ["task_status"],
            "metrics": [task_count_metric],
            "row_limit": 3,
        },
    )

    dag_summary_columns = [
        "dag_id",
        "trang_thai_dag",
        "lich_chay",
        "tong_luot_chay",
        "so_lan_success",
        "so_lan_failed",
        "dang_chay",
        "thoi_gian_tb_giay",
        "lan_chay_gan_nhat",
    ]
    charts["DAG Summary (Tổng hợp theo DAG)"] = upsert_chart(
        client,
        existing,
        "DAG Summary (Tổng hợp theo DAG)",
        "table",
        ds["mon_dag_summary"],
        {"query_mode": "raw", "all_columns": dag_summary_columns, "row_limit": 50},
        {"columns": dag_summary_columns, "row_limit": 50},
    )

    dag_run_columns = [
        "dag_id",
        "trang_thai",
        "loai_chay",
        "thoi_gian_giay",
        "bat_dau",
        "ket_thuc",
        "run_id",
    ]
    charts["DAG Detail (Chi tiết các DAG Runs)"] = upsert_chart(
        client,
        existing,
        "DAG Detail (Chi tiết các DAG Runs)",
        "table",
        ds["mon_dag_runs"],
        {
            "query_mode": "raw",
            "all_columns": dag_run_columns,
            "row_limit": 50,
            "order_by_cols": ['["bat_dau", false]'],
        },
        {
            "columns": dag_run_columns,
            "row_limit": 50,
            "orderby": [["bat_dau", False]],
        },
    )

    task_columns = [
        "dag_id",
        "task_id",
        "trang_thai",
        "thoi_gian_giay",
        "lan_thu",
        "so_lan_retry",
        "bat_dau",
        "ket_thuc",
    ]
    charts["Chi tiết Task & Thời gian thực thi"] = upsert_chart(
        client,
        existing,
        "Chi tiết Task & Thời gian thực thi",
        "table",
        ds["mon_tasks"],
        {
            "query_mode": "raw",
            "all_columns": task_columns,
            "row_limit": 100,
            "order_by_cols": ['["bat_dau", false]'],
        },
        {
            "columns": task_columns,
            "row_limit": 100,
            "orderby": [["bat_dau", False]],
        },
    )

    # Tài nguyên Docker hiện tại theo từng container.
    memory_metric = adhoc_metric("ram_da_dung_mb", "SUM", "Tổng RAM (MB)")
    charts["Tổng RAM đang dùng (MB)"] = upsert_chart(
        client,
        existing,
        "Tổng RAM đang dùng (MB)",
        "big_number_total",
        ds["mon_docker_containers"],
        {
            "metric": memory_metric,
            "y_axis_format": ",.0f",
            "subheader": "Tổng RAM tất cả container",
        },
        {"metrics": [memory_metric]},
    )

    cpu_metric = adhoc_metric("cpu_phan_tram", "AVG", "CPU TB (%)")
    charts["CPU trung bình (%)"] = upsert_chart(
        client,
        existing,
        "CPU trung bình (%)",
        "big_number_total",
        ds["mon_docker_containers"],
        {
            "metric": cpu_metric,
            "y_axis_format": ".2f",
            "subheader": "Mức CPU trung bình / container",
        },
        {"metrics": [cpu_metric]},
    )

    resource_columns = [
        "service_container",
        "trang_thai_health",
        "cpu_phan_tram",
        "ram_da_dung_mb",
        "ram_gioi_han_mb",
        "ram_phan_tram",
        "disk_container_mb",
        "cap_nhat_luc",
    ]
    charts["Tài nguyên CPU, RAM, Disk của Container"] = upsert_chart(
        client,
        existing,
        "Tài nguyên CPU, RAM, Disk của Container",
        "table",
        ds["mon_docker_containers"],
        {
            "query_mode": "raw",
            "all_columns": resource_columns,
            "row_limit": 30,
            "order_by_cols": ['["ram_da_dung_mb", false]'],
        },
        {
            "columns": resource_columns,
            "row_limit": 30,
            "orderby": [["ram_da_dung_mb", False]],
        },
    )

    return charts

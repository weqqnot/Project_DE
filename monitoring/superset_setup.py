"""Phần 1: Kết nối Superset, tạo Database Connection, Datasets và Charts.

File này chỉ phụ trách chuẩn bị dữ liệu (Datasets) và các biểu đồ (Charts).
Phần vẽ bố cục & tạo Dashboard nằm riêng ở `monitoring/draw_dashboard.py`.

Cách chạy riêng (nếu chỉ muốn tạo/cập nhật Datasets & Charts):
    python monitoring/superset_setup.py
"""

import http.cookiejar
import json
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

BASE_URL = "http://localhost:8088"
AIRFLOW_DB_CONN_NAME = "PostgreSQL - Airflow"
LEGACY_AIRFLOW_DB_CONN_NAME = "PostgreSQL - Ops Monitoring"

REPO_ROOT = Path(__file__).resolve().parents[1]
ENV_PATH = REPO_ROOT / ".env"


def load_env(path: Path = ENV_PATH) -> dict[str, str]:
    """Đọc các biến cấu hình từ file .env ở thư mục gốc dự án."""
    env: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    return env


class SupersetClient:
    """Client gọi Superset REST API (tự động giữ JWT token & CSRF token)."""

    def __init__(self, base_url: str, username: str, password: str):
        self.base_url = base_url.rstrip("/")
        self.opener = urllib.request.build_opener(
            urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar())
        )
        login = self.request(
            "POST",
            "/api/v1/security/login",
            {"username": username, "password": password, "provider": "db", "refresh": True},
        )
        self.token = login["access_token"]
        self.csrf = self.request("GET", "/api/v1/security/csrf_token/")["result"]

    def request(self, method: str, path: str, data: dict | None = None) -> dict:
        headers = {"Content-Type": "application/json", "Referer": self.base_url}
        if hasattr(self, "token"):
            headers["Authorization"] = f"Bearer {self.token}"
        if hasattr(self, "csrf"):
            headers["X-CSRFToken"] = self.csrf
        body = json.dumps(data).encode("utf-8") if data is not None else None
        req = urllib.request.Request(self.base_url + path, data=body, headers=headers, method=method)
        try:
            with self.opener.open(req, timeout=30) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            err = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"HTTP {exc.code} khi gọi {method} {path}: {err}") from exc


def ensure_airflow_database(client: SupersetClient, env: dict[str, str]) -> int:
    """Dùng lại connection tới PostgreSQL DB `airflow` hoặc tạo connection này."""
    dbs = {
        d["database_name"]: d["id"]
        for d in client.request("GET", "/api/v1/database/?q=(page_size:50)")["result"]
    }
    if "airflow_db" in dbs:
        print(f"Dùng lại Database sẵn có 'airflow_db' (id={dbs['airflow_db']})")
        return dbs["airflow_db"]
    if AIRFLOW_DB_CONN_NAME in dbs:
        print(f"Đã có Database '{AIRFLOW_DB_CONN_NAME}' (id={dbs[AIRFLOW_DB_CONN_NAME]})")
        return dbs[AIRFLOW_DB_CONN_NAME]
    if LEGACY_AIRFLOW_DB_CONN_NAME in dbs:
        print(
            f"Dùng lại Database cũ '{LEGACY_AIRFLOW_DB_CONN_NAME}' "
            f"(id={dbs[LEGACY_AIRFLOW_DB_CONN_NAME]})"
        )
        return dbs[LEGACY_AIRFLOW_DB_CONN_NAME]

    pg_pass = urllib.parse.quote_plus(env["AIRFLOW_DB_PASSWORD"])
    uri = f"postgresql+psycopg2://airflow:{pg_pass}@postgres:5432/airflow"
    res = client.request("POST", "/api/v1/database/", {
        "database_name": AIRFLOW_DB_CONN_NAME,
        "sqlalchemy_uri": uri,
        "expose_in_sqllab": True,
        "allow_run_async": False,
    })
    db_id = res["id"]
    print(f"Đã tạo Database '{AIRFLOW_DB_CONN_NAME}' (id={db_id})")
    return db_id


def upsert_dataset(
    client: SupersetClient,
    existing: dict[str, int],
    name: str,
    sql: str,
    db_id: int,
    schema: str,
) -> int:
    """Tạo mới hoặc cập nhật Virtual Dataset."""
    if name in existing:
        ds_id = existing[name]
        client.request("PUT", f"/api/v1/dataset/{ds_id}", {"table_name": name, "sql": sql, "schema": schema})
        print(f"Đã cập nhật Dataset '{name}' (id={ds_id})")
        return ds_id
    res = client.request("POST", "/api/v1/dataset/", {
        "database": db_id,
        "schema": schema,
        "table_name": name,
        "sql": sql,
    })
    ds_id = res["id"]
    existing[name] = ds_id
    print(f"Đã tạo Dataset '{name}' (id={ds_id})")
    return ds_id


def adhoc_metric(col: str, agg: str, label: str) -> dict:
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": col},
        "aggregate": agg,
        "label": label,
    }


def upsert_chart(
    client: SupersetClient,
    existing: dict[str, int],
    slice_name: str,
    viz_type: str,
    ds_id: int,
    params: dict,
    query_obj: dict,
) -> int:
    """Tạo mới hoặc cập nhật Chart trên Superset."""
    form_data = {**params, "viz_type": viz_type, "datasource": f"{ds_id}__table"}
    qc = {
        "datasource": {"id": ds_id, "type": "table"},
        "force": False,
        "queries": [query_obj],
        "form_data": form_data,
        "result_format": "json",
        "result_type": "full",
    }
    payload = {
        "slice_name": slice_name,
        "viz_type": viz_type,
        "datasource_id": ds_id,
        "datasource_type": "table",
        "params": json.dumps(form_data),
        "query_context": json.dumps(qc),
    }
    if slice_name in existing:
        cid = existing[slice_name]
        client.request("PUT", f"/api/v1/chart/{cid}", payload)
        print(f"Đã cập nhật Chart '{slice_name}' (id={cid})")
        return cid
    res = client.request("POST", "/api/v1/chart/", payload)
    cid = res["id"]
    existing[slice_name] = cid
    print(f"Đã tạo Chart '{slice_name}' (id={cid})")
    return cid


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
    "mon_tasks": "public",
}


def build_charts(client: SupersetClient, existing: dict[str, int], ds: dict[str, int]) -> dict[str, int]:
    """Tạo toàn bộ biểu đồ (trả về dict {tên_chart: chart_id})."""
    c: dict[str, int] = {}

    # 1. Services Container
    c["KPI - Container HEALTHY"] = upsert_chart(
        client, existing, "KPI - Container HEALTHY", "big_number_total", ds["mon_docker_containers"],
        {"metric": adhoc_metric("la_healthy", "SUM", "Healthy"), "y_axis_format": "SMART_NUMBER", "subheader": "Container đang hoạt động tốt"},
        {"metrics": [adhoc_metric("la_healthy", "SUM", "Healthy")]},
    )
    c["KPI - Container UNHEALTHY"] = upsert_chart(
        client, existing, "KPI - Container UNHEALTHY", "big_number_total", ds["mon_docker_containers"],
        {"metric": adhoc_metric("la_unhealthy", "SUM", "Unhealthy"), "y_axis_format": "SMART_NUMBER", "subheader": "Container lỗi / dừng"},
        {"metrics": [adhoc_metric("la_unhealthy", "SUM", "Unhealthy")]},
    )
    svc_cols = ["service_container", "trang_thai_health", "trang_thai_docker", "cap_nhat_luc"]
    c["Trạng thái các Services Container"] = upsert_chart(
        client, existing, "Trạng thái các Services Container", "table", ds["mon_docker_containers"],
        {"query_mode": "raw", "all_columns": svc_cols, "row_limit": 30},
        {"columns": svc_cols, "row_limit": 30},
    )

    # 2. Pipeline Airflow (DAG & Task)
    c["KPI - Tổng số DAG"] = upsert_chart(
        client, existing, "KPI - Tổng số DAG", "big_number_total", ds["mon_dag_summary"],
        {"metric": adhoc_metric("dag_id", "COUNT", "Tổng DAG"), "y_axis_format": "SMART_NUMBER", "subheader": "DAG đang kích hoạt trong Airflow"},
        {"metrics": [adhoc_metric("dag_id", "COUNT", "Tổng DAG")]},
    )
    c["KPI - DAG Active / Paused"] = upsert_chart(
        client, existing, "KPI - DAG Active / Paused", "big_number_total", ds["mon_dag_summary"],
        {"metric": adhoc_metric("la_active", "SUM", "DAG Active"), "y_axis_format": "SMART_NUMBER", "subheader": "Số DAG đang bật (Unpaused)"},
        {"metrics": [adhoc_metric("la_active", "SUM", "DAG Active")]},
    )
    c["KPI - Tổng DAG Runs"] = upsert_chart(
        client, existing, "KPI - Tổng DAG Runs", "big_number_total", ds["mon_dag_runs"],
        {"metric": adhoc_metric("run_id", "COUNT", "Tổng DAG Runs"), "y_axis_format": "SMART_NUMBER", "subheader": "Tổng lượt chạy pipeline"},
        {"metrics": [adhoc_metric("run_id", "COUNT", "Tổng DAG Runs")]},
    )
    c["KPI - DAG Runs Failed"] = upsert_chart(
        client, existing, "KPI - DAG Runs Failed", "big_number_total", ds["mon_dag_runs"],
        {"metric": adhoc_metric("la_that_bai", "SUM", "DAG Failed"), "y_axis_format": "SMART_NUMBER", "subheader": "Số lượt chạy DAG thất bại"},
        {"metrics": [adhoc_metric("la_that_bai", "SUM", "DAG Failed")]},
    )
    c["KPI - Task Success"] = upsert_chart(
        client, existing, "KPI - Task Success", "big_number_total", ds["mon_tasks"],
        {"metric": adhoc_metric("la_success", "SUM", "Task Success"), "y_axis_format": "SMART_NUMBER", "subheader": "Task hoàn thành"},
        {"metrics": [adhoc_metric("la_success", "SUM", "Task Success")]},
    )
    c["KPI - Task Failed"] = upsert_chart(
        client, existing, "KPI - Task Failed", "big_number_total", ds["mon_tasks"],
        {"metric": adhoc_metric("la_failed", "SUM", "Task Failed"), "y_axis_format": "SMART_NUMBER", "subheader": "Task thất bại"},
        {"metrics": [adhoc_metric("la_failed", "SUM", "Task Failed")]},
    )
    c["KPI - Task Running"] = upsert_chart(
        client, existing, "KPI - Task Running", "big_number_total", ds["mon_tasks"],
        {"metric": adhoc_metric("la_running", "SUM", "Task Running"), "y_axis_format": "SMART_NUMBER", "subheader": "Task đang chạy"},
        {"metrics": [adhoc_metric("la_running", "SUM", "Task Running")]},
    )

    dag_sum_cols = ["dag_id", "trang_thai_dag", "lich_chay", "tong_luot_chay", "so_lan_success", "so_lan_failed", "dang_chay", "thoi_gian_tb_giay", "lan_chay_gan_nhat"]
    c["DAG Summary (Tổng hợp theo DAG)"] = upsert_chart(
        client, existing, "DAG Summary (Tổng hợp theo DAG)", "table", ds["mon_dag_summary"],
        {"query_mode": "raw", "all_columns": dag_sum_cols, "row_limit": 50},
        {"columns": dag_sum_cols, "row_limit": 50},
    )
    dag_run_cols = ["dag_id", "trang_thai", "loai_chay", "thoi_gian_giay", "bat_dau", "ket_thuc", "run_id"]
    c["DAG Detail (Chi tiết các DAG Runs)"] = upsert_chart(
        client, existing, "DAG Detail (Chi tiết các DAG Runs)", "table", ds["mon_dag_runs"],
        {"query_mode": "raw", "all_columns": dag_run_cols, "row_limit": 50, "order_by_cols": ['["bat_dau", false]']},
        {"columns": dag_run_cols, "row_limit": 50, "orderby": [["bat_dau", False]]},
    )
    task_cols = ["dag_id", "task_id", "trang_thai", "thoi_gian_giay", "lan_thu", "so_lan_retry", "bat_dau", "ket_thuc"]
    c["Chi tiết Task & Thời gian thực thi"] = upsert_chart(
        client, existing, "Chi tiết Task & Thời gian thực thi", "table", ds["mon_tasks"],
        {"query_mode": "raw", "all_columns": task_cols, "row_limit": 100, "order_by_cols": ['["bat_dau", false]']},
        {"columns": task_cols, "row_limit": 100, "orderby": [["bat_dau", False]]},
    )

    # 3. Tài nguyên Container (CPU, RAM, Disk)
    c["KPI - Tổng RAM đang dùng (MB)"] = upsert_chart(
        client, existing, "KPI - Tổng RAM đang dùng (MB)", "big_number_total", ds["mon_docker_containers"],
        {"metric": adhoc_metric("ram_da_dung_mb", "SUM", "Tổng RAM (MB)"), "y_axis_format": ",.0f", "subheader": "Tổng RAM tất cả container"},
        {"metrics": [adhoc_metric("ram_da_dung_mb", "SUM", "Tổng RAM (MB)")]},
    )
    c["KPI - CPU trung bình (%)"] = upsert_chart(
        client, existing, "KPI - CPU trung bình (%)", "big_number_total", ds["mon_docker_containers"],
        {"metric": adhoc_metric("cpu_phan_tram", "AVG", "CPU TB (%)"), "y_axis_format": ".2f", "subheader": "Mức CPU trung bình / container"},
        {"metrics": [adhoc_metric("cpu_phan_tram", "AVG", "CPU TB (%)")]},
    )
    res_cols = ["service_container", "trang_thai_health", "cpu_phan_tram", "ram_da_dung_mb", "ram_gioi_han_mb", "ram_phan_tram", "disk_container_mb", "cap_nhat_luc"]
    c["Tài nguyên CPU, RAM, Disk của Container"] = upsert_chart(
        client, existing, "Tài nguyên CPU, RAM, Disk của Container", "table", ds["mon_docker_containers"],
        {"query_mode": "raw", "all_columns": res_cols, "row_limit": 30, "order_by_cols": ['["ram_da_dung_mb", false]']},
        {"columns": res_cols, "row_limit": 30, "orderby": [["ram_da_dung_mb", False]]},
    )

    return c


def setup_datasets_and_charts(client: SupersetClient, env: dict[str, str]) -> dict[str, int]:
    """Chạy tạo/cập nhật Database, Datasets và Charts; trả về dict {tên_chart: id}."""
    db_id = ensure_airflow_database(client, env)
    existing_ds = {
        d["table_name"]: d["id"]
        for d in client.request("GET", "/api/v1/dataset/?q=(page_size:200)")["result"]
    }
    existing_charts = {
        c["slice_name"]: c["id"]
        for c in client.request("GET", "/api/v1/chart/?q=(page_size:200)")["result"]
    }
    ds = {
        name: upsert_dataset(client, existing_ds, name, sql, db_id, DATASET_SCHEMAS[name])
        for name, sql in DATASETS_SQL.items()
    }
    return build_charts(client, existing_charts, ds)


if __name__ == "__main__":
    env = load_env()
    client = SupersetClient(BASE_URL, env["SUPERSET_ADMIN_USER"], env["SUPERSET_ADMIN_PASSWORD"])
    setup_datasets_and_charts(client, env)
    print("Hoàn tất tạo/cập nhật Datasets & Charts.")

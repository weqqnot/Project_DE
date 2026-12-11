"""Các tiện ích chung và điểm điều phối setup dashboard Superset.

SQL của dataset nằm trong `monitoring/superset_datasets.py`.
Cấu hình chart nằm trong `monitoring/superset_charts.py`.
Phần bố cục dashboard nằm trong `monitoring/draw_dashboard.py`.

Cấu hình chuyên biệt của DQ lấy SQL từ `monitoring/sql/dq_dashboard/` và
chart từ `monitoring/dq_dashboard_charts.py`.
"""

import http.cookiejar
import json
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from monitoring.superset_datasets import DATASET_SCHEMAS, DATASETS_SQL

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


def get_superset_base_url(env: dict[str, str]) -> str:
    """Lấy URL Superset local; mặc định dùng cổng Compose 8088."""
    return env.get("SUPERSET_BASE_URL", BASE_URL).rstrip("/")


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
            with self.opener.open(req, timeout=120) as resp:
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
    # Tái sử dụng chart đã tạo trước đây, chỉ bỏ tiền tố "KPI -",
    # để không tạo chart trùng khi cập nhật dashboard.
    legacy_name = f"KPI - {slice_name}"
    if legacy_name in existing:
        cid = existing.pop(legacy_name)
        client.request("PUT", f"/api/v1/chart/{cid}", payload)
        existing[slice_name] = cid
        print(f"Đã đổi tên Chart '{legacy_name}' thành '{slice_name}' (id={cid})")
        return cid
    res = client.request("POST", "/api/v1/chart/", payload)
    cid = res["id"]
    existing[slice_name] = cid
    print(f"Đã tạo Chart '{slice_name}' (id={cid})")
    return cid


def setup_datasets_and_charts(client: SupersetClient, env: dict[str, str]) -> dict[str, int]:
    """Gọi lần lượt phần dataset và chart, trả về {tên_chart: chart_id}."""
    from monitoring.superset_charts import build_charts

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
    # Dataset có thể đã tồn tại trước khi thêm các cột la_success/la_failed/la_running.
    # Đồng bộ lại metadata cột để Superset nhận diện các trường mới trong chart.
    for dataset_name in ("mon_tasks", "mon_task_status_summary"):
        client.request("PUT", f"/api/v1/dataset/{ds[dataset_name]}/refresh")
    return build_charts(client, existing_charts, ds)


def ensure_trino_database(client: SupersetClient) -> int:
    """Lấy database Trino đã cấu hình; không tự lưu thông tin xác thực."""
    databases = client.request("GET", "/api/v1/database/?q=(page_size:200)")["result"]
    by_name = {database["database_name"]: database["id"] for database in databases}
    for name in ("Trino", "Trino - Iceberg"):
        if name in by_name:
            return by_name[name]
    raise RuntimeError(
        "Superset chưa có kết nối Trino. Hãy cấu hình kết nối theo docs/01-cai-dat.md bước 8; "
        "script này không tạo hoặc lưu thông tin xác thực."
    )


def upsert_dashboard(
    client: SupersetClient,
    title: str,
    positions: dict,
    legacy_titles: tuple[str, ...] = (),
) -> int:
    """Tạo hoặc cập nhật dashboard theo tiêu đề, dùng chung cho Ops và DQ."""
    dashboards = {
        item["dashboard_title"]: item["id"]
        for item in client.request("GET", "/api/v1/dashboard/?q=(page_size:200)")["result"]
    }
    payload = {
        "dashboard_title": title,
        "position_json": json.dumps(positions),
        "json_metadata": json.dumps({"positions": positions}),
        "published": True,
    }
    dashboard_id = dashboards.get(title)
    if dashboard_id is None:
        dashboard_id = next(
            (dashboards[old_title] for old_title in legacy_titles if old_title in dashboards),
            None,
        )
    if dashboard_id is not None:
        client.request("PUT", f"/api/v1/dashboard/{dashboard_id}", payload)
        print(f"Đã cập nhật dashboard '{title}' (id={dashboard_id})")
    else:
        dashboard_id = client.request("POST", "/api/v1/dashboard/", payload)["id"]
        client.request("PUT", f"/api/v1/dashboard/{dashboard_id}", payload)
        print(f"Đã tạo dashboard '{title}' (id={dashboard_id})")
    print(f"Mở dashboard: {client.base_url}/superset/dashboard/{dashboard_id}/")
    return dashboard_id


def setup_dq_dashboard(client: SupersetClient) -> int:
    """Tạo/cập nhật datasets, charts và dashboard Data Quality."""
    from monitoring.dq_dashboard_charts import build_charts, dashboard_layout

    dashboard_title = "Tổng quan Chất lượng Dữ liệu"
    sql_dir = Path(__file__).resolve().parent / "sql" / "dq_dashboard"
    dataset_schemas = {
        "dq_overview": "audit",
        "dq_pass_rate_by_table": "audit",
        "dq_violations_by_rule": "audit",
        "dq_quality_trend": "audit",
    }
    dataset_sql = {
        name: (sql_dir / f"{name}.sql").read_text(encoding="utf-8")
        for name in dataset_schemas
    }

    database_id = ensure_trino_database(client)
    existing_datasets = {
        item["table_name"]: item["id"]
        for item in client.request("GET", "/api/v1/dataset/?q=(page_size:200)")["result"]
    }
    existing_charts = {
        item["slice_name"]: item["id"]
        for item in client.request("GET", "/api/v1/chart/?q=(page_size:200)")["result"]
    }
    datasets = {
        name: upsert_dataset(
            client,
            existing_datasets,
            name,
            dataset_sql[name],
            database_id,
            dataset_schemas[name],
        )
        for name in dataset_schemas
    }
    charts = build_charts(client, existing_charts, datasets)
    return upsert_dashboard(
        client,
        dashboard_title,
        dashboard_layout(charts, dashboard_title),
        legacy_titles=("Data Quality Overview",),
    )


def main() -> None:
    """Chạy setup Ops, DQ hoặc cả hai: python -m monitoring.superset_dashboard_setup [ops|dq|all]."""
    dashboard = sys.argv[1].lower() if len(sys.argv) > 1 else "ops"
    if dashboard not in {"ops", "dq", "all"}:
        raise ValueError("Đối số phải là một trong: ops, dq, all.")

    env = load_env()
    client = SupersetClient(
        get_superset_base_url(env),
        env["SUPERSET_ADMIN_USER"],
        env["SUPERSET_ADMIN_PASSWORD"],
    )
    if dashboard in {"ops", "all"}:
        charts = setup_datasets_and_charts(client, env)
        from monitoring.draw_dashboard import DASHBOARD_TITLE, build_layout

        upsert_dashboard(client, DASHBOARD_TITLE, build_layout(charts))
    if dashboard in {"dq", "all"}:
        setup_dq_dashboard(client)


if __name__ == "__main__":
    main()

"""Script dựng & cập nhật tự động Dashboard 'LAKEHOUSE OPERATIONS' trên Apache Superset qua REST API.

Cách chạy:
    python infrastructure/superset/ops_dashboard.py

Tùy chỉnh giao diện / bố cục:
    - Sửa SQL nguồn trong: tests/dataops_task2/sql/*.sql
    - Sửa biểu đồ / cột hiển thị trong: build_charts()
    - Sửa vị trí, kích thước (width <= 12 cột mỗi ROW) trong: build_layout()
"""

import http.cookiejar
import json
import urllib.error
import urllib.request
from pathlib import Path

BASE_URL = "http://localhost:8088"
DASHBOARD_TITLE = "LAKEHOUSE OPERATIONS"

REPO_ROOT = Path(__file__).resolve().parents[2]
ENV_PATH = REPO_ROOT / ".env"
SQL_DIR = REPO_ROOT / "tests" / "dataops_task2" / "sql"


def load_env(path: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    return env


class SupersetClient:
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
            raise RuntimeError(f"HTTP {exc.code} on {method} {path}: {err}") from exc


def read_sql(filename: str) -> str:
    raw = (SQL_DIR / filename).read_text(encoding="utf-8")
    lines = [ln for ln in raw.splitlines() if not ln.strip().startswith("--")]
    sql = "\n".join(lines).strip()
    return sql[:-1].strip() if sql.endswith(";") else sql


def adhoc_metric(col: str, agg: str, label: str) -> dict:
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": col},
        "aggregate": agg,
        "label": label,
    }


def upsert_dataset(
    client: SupersetClient, existing: dict[str, int], name: str, sql_file: str, db_id: int, schema: str
) -> int:
    sql = read_sql(sql_file)
    if name in existing:
        ds_id = existing[name]
        client.request("PUT", f"/api/v1/dataset/{ds_id}", {"table_name": name, "sql": sql, "schema": schema})
        print(f"Updated dataset {name} (id={ds_id})")
        return ds_id
    res = client.request("POST", "/api/v1/dataset/", {
        "database": db_id,
        "schema": schema,
        "table_name": name,
        "sql": sql,
    })
    ds_id = res["id"]
    existing[name] = ds_id
    print(f"Created dataset {name} (id={ds_id})")
    return ds_id


def upsert_chart(
    client: SupersetClient,
    existing: dict[str, int],
    slice_name: str,
    viz_type: str,
    ds_id: int,
    params: dict,
    query_obj: dict,
) -> int:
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
        print(f"Updated chart '{slice_name}' (id={cid})")
        return cid
    res = client.request("POST", "/api/v1/chart/", payload)
    cid = res["id"]
    existing[slice_name] = cid
    print(f"Created chart '{slice_name}' (id={cid})")
    return cid


def build_charts(client: SupersetClient, existing_charts: dict[str, int], ds: dict[str, int]) -> dict[str, int]:
    """Định nghĩa toàn bộ 13 charts trên Dashboard."""
    c: dict[str, int] = {}

    c["Ops - Pipeline Success Rate (%)"] = upsert_chart(
        client, existing_charts, "Ops - Pipeline Success Rate (%)", "big_number_total", ds["af_daily"],
        {"metric": adhoc_metric("success_rate_pct", "AVG", "Avg Success Rate (%)"), "y_axis_format": ".1f", "subheader": "Airflow DAGs (30 ngày)"},
        {"metrics": [adhoc_metric("success_rate_pct", "AVG", "Avg Success Rate (%)")]},
    )
    c["Ops - Failed & Delayed Pipelines"] = upsert_chart(
        client, existing_charts, "Ops - Failed & Delayed Pipelines", "big_number_total", ds["af_pipe"],
        {
            "metric": adhoc_metric("dag_id", "COUNT", "Failed / Delayed"),
            "adhoc_filters": [{"clause": "WHERE", "expressionType": "SQL", "sqlExpression": "pipeline_state IN ('Failed', 'Delayed')"}],
            "y_axis_format": "SMART_NUMBER",
            "subheader": "Active DAGs cần kiểm tra",
        },
        {"metrics": [adhoc_metric("dag_id", "COUNT", "Failed / Delayed")], "extras": {"where": "pipeline_state IN ('Failed', 'Delayed')"}},
    )
    c["Ops - Running Pipelines (Real-time)"] = upsert_chart(
        client, existing_charts, "Ops - Running Pipelines (Real-time)", "big_number_total", ds["af_pipe"],
        {
            "metric": adhoc_metric("dag_id", "COUNT", "Running"),
            "adhoc_filters": [{"clause": "WHERE", "expressionType": "SQL", "sqlExpression": "pipeline_state = 'Running'"}],
            "y_axis_format": "SMART_NUMBER",
            "subheader": "Đang chạy trên Airflow",
        },
        {"metrics": [adhoc_metric("dag_id", "COUNT", "Running")], "extras": {"where": "pipeline_state = 'Running'"}},
    )
    c["Ops - Data Quality Pass Rate (%)"] = upsert_chart(
        client, existing_charts, "Ops - Data Quality Pass Rate (%)", "big_number_total", ds["dq"],
        {"metric": adhoc_metric("pass_rate_pct", "AVG", "Quality Pass Rate (%)"), "y_axis_format": ".1f", "subheader": "Quality pass rate"},
        {"metrics": [adhoc_metric("pass_rate_pct", "AVG", "Quality Pass Rate (%)")]},
    )
    c["Ops - Overdue Tables (>24h / Failed)"] = upsert_chart(
        client, existing_charts, "Ops - Overdue Tables (>24h / Failed)", "big_number_total", ds["fresh"],
        {"metric": adhoc_metric("is_overdue", "SUM", "Overdue Tables"), "y_axis_format": "SMART_NUMBER", "subheader": "Chưa cập nhật đúng lịch"},
        {"metrics": [adhoc_metric("is_overdue", "SUM", "Overdue Tables")]},
    )

    c["Ops - Pipeline Execution (Success vs Failed)"] = upsert_chart(
        client, existing_charts, "Ops - Pipeline Execution (Success vs Failed)", "echarts_timeseries_bar", ds["af_daily"],
        {
            "x_axis": "run_date",
            "time_grain_sqla": "P1D",
            "metrics": [adhoc_metric("success_count", "SUM", "Success"), adhoc_metric("failed_count", "SUM", "Failed"), adhoc_metric("running_count", "SUM", "Running")],
            "show_legend": True,
            "y_axis_format": "SMART_NUMBER",
        },
        {"columns": ["run_date"], "metrics": [adhoc_metric("success_count", "SUM", "Success"), adhoc_metric("failed_count", "SUM", "Failed"), adhoc_metric("running_count", "SUM", "Running")], "orderby": [["run_date", True]]},
    )

    af_pipe_cols = ["dag_id", "is_paused", "schedule_interval", "pipeline_state", "last_duration_sec", "avg_duration_sec", "success_runs_30d", "failed_runs_30d", "last_run_vn"]
    c["Ops - Pipeline Status Detail"] = upsert_chart(
        client, existing_charts, "Ops - Pipeline Status Detail", "table", ds["af_pipe"],
        {"query_mode": "raw", "all_columns": af_pipe_cols, "row_limit": 50},
        {"columns": af_pipe_cols, "row_limit": 50},
    )

    ingest_cols = ["source_system", "source_object", "target_table", "new_rows_ingested", "failed_records_est", "ingest_success_rate_pct", "ingest_duration_sec", "sync_status", "started_at_vn"]
    c["Ops - Data Ingestion Monitoring"] = upsert_chart(
        client, existing_charts, "Ops - Data Ingestion Monitoring", "table", ds["ingest"],
        {"query_mode": "raw", "all_columns": ingest_cols, "row_limit": 50, "table_timestamp_format": "smart_date"},
        {"columns": ingest_cols, "row_limit": 50},
    )

    c["Ops - Data Quality Trend (%)"] = upsert_chart(
        client, existing_charts, "Ops - Data Quality Trend (%)", "echarts_timeseries_line", ds["dq"],
        {"x_axis": "check_date", "time_grain_sqla": "P1D", "metrics": [adhoc_metric("pass_rate_pct", "AVG", "Pass Rate (%)")], "show_legend": True, "y_axis_format": ".1f", "y_axis_bounds": [0, 100]},
        {"columns": ["check_date"], "metrics": [adhoc_metric("pass_rate_pct", "AVG", "Pass Rate (%)")], "orderby": [["check_date", True]]},
    )
    c["Ops - DQ Pass Rate by 6 Dimensions"] = upsert_chart(
        client, existing_charts, "Ops - DQ Pass Rate by 6 Dimensions", "echarts_timeseries_bar", ds["dq"],
        {"x_axis": "dq_dimension", "metrics": [adhoc_metric("pass_rate_pct", "AVG", "Avg Pass Rate (%)")], "show_legend": False, "y_axis_format": ".1f"},
        {"columns": ["dq_dimension"], "metrics": [adhoc_metric("pass_rate_pct", "AVG", "Avg Pass Rate (%)")]},
    )

    fresh_cols = ["target_table", "latest_status", "data_freshness", "freshness_age_minutes", "pipeline_latency_sec", "is_sla_compliant", "is_overdue", "last_updated_vn"]
    c["Ops - Data Freshness & SLA"] = upsert_chart(
        client, existing_charts, "Ops - Data Freshness & SLA", "table", ds["fresh"],
        {"query_mode": "raw", "all_columns": fresh_cols, "row_limit": 50},
        {"columns": fresh_cols, "row_limit": 50},
    )

    af_sla_cols = ["event_time_vn", "event_type", "severity", "dag_id", "task_id", "details"]
    c["Ops - Airflow SLA Misses & Task Failures"] = upsert_chart(
        client, existing_charts, "Ops - Airflow SLA Misses & Task Failures", "table", ds["af_sla"],
        {"query_mode": "raw", "all_columns": af_sla_cols, "row_limit": 50},
        {"columns": af_sla_cols, "row_limit": 50},
    )

    inc_cols = ["event_time_vn", "event", "severity", "dag_id", "status"]
    c["Ops - Recent Incidents"] = upsert_chart(
        client, existing_charts, "Ops - Recent Incidents", "table", ds["incidents"],
        {"query_mode": "raw", "all_columns": inc_cols, "row_limit": 50},
        {"columns": inc_cols, "row_limit": 50},
    )

    return c


def build_layout(charts: dict[str, int]) -> dict:
    """Bố cục lưới 12 cột chuẩn Superset (mỗi Row giữ <= 8 cột để chừa chỗ kéo thả)."""
    def chart_node(nid: str, name: str, width: int, height: int, row: str) -> dict:
        return {
            "type": "CHART",
            "id": nid,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID", row],
            "meta": {"width": width, "height": height, "chartId": charts[name], "sliceName": name},
        }

    def row_node(rid: str, children: list[str]) -> dict:
        return {
            "type": "ROW",
            "id": rid,
            "children": children,
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }

    def header_node(hid: str, text: str) -> dict:
        return {
            "type": "HEADER",
            "id": hid,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"text": text, "headerSize": "MEDIUM_HEADER", "background": "BACKGROUND_TRANSPARENT"},
        }

    return {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {
            "type": "GRID",
            "id": "GRID_ID",
            "children": [
                "HDR-OVERVIEW", "ROW-KPI-1", "ROW-KPI-2", "ROW-KPI-3",
                "HDR-01", "ROW-EXEC", "ROW-PIPE-TBL",
                "HDR-02", "ROW-INGEST",
                "HDR-03", "ROW-DQ",
                "HDR-04", "ROW-FRESH", "ROW-AF-SLA", "ROW-INC",
                "ROW-SPARE",
            ],
            "parents": ["ROOT_ID"],
        },
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": DASHBOARD_TITLE}},

        "HDR-OVERVIEW": header_node("HDR-OVERVIEW", "Tổng quan vận hành (Lakehouse Operations)"),
        "ROW-KPI-1": row_node("ROW-KPI-1", ["C-KPI-1", "C-KPI-2"]),
        "C-KPI-1": chart_node("C-KPI-1", "Ops - Pipeline Success Rate (%)", 4, 24, "ROW-KPI-1"),
        "C-KPI-2": chart_node("C-KPI-2", "Ops - Failed & Delayed Pipelines", 4, 24, "ROW-KPI-1"),
        "ROW-KPI-2": row_node("ROW-KPI-2", ["C-KPI-3", "C-KPI-4"]),
        "C-KPI-3": chart_node("C-KPI-3", "Ops - Running Pipelines (Real-time)", 4, 24, "ROW-KPI-2"),
        "C-KPI-4": chart_node("C-KPI-4", "Ops - Data Quality Pass Rate (%)", 4, 24, "ROW-KPI-2"),
        "ROW-KPI-3": row_node("ROW-KPI-3", ["C-KPI-5"]),
        "C-KPI-5": chart_node("C-KPI-5", "Ops - Overdue Tables (>24h / Failed)", 4, 24, "ROW-KPI-3"),

        "HDR-01": header_node("HDR-01", "01. Pipeline Monitoring (Airflow Live)"),
        "ROW-EXEC": row_node("ROW-EXEC", ["C-EXEC-BAR"]),
        "C-EXEC-BAR": chart_node("C-EXEC-BAR", "Ops - Pipeline Execution (Success vs Failed)", 8, 46, "ROW-EXEC"),
        "ROW-PIPE-TBL": row_node("ROW-PIPE-TBL", ["C-PIPE-TBL"]),
        "C-PIPE-TBL": chart_node("C-PIPE-TBL", "Ops - Pipeline Status Detail", 8, 46, "ROW-PIPE-TBL"),

        "HDR-02": header_node("HDR-02", "02. Data Ingestion Monitoring (Trino / Iceberg)"),
        "ROW-INGEST": row_node("ROW-INGEST", ["C-INGEST-TBL"]),
        "C-INGEST-TBL": chart_node("C-INGEST-TBL", "Ops - Data Ingestion Monitoring", 8, 48, "ROW-INGEST"),

        "HDR-03": header_node("HDR-03", "03. Data Quality Monitoring (6 Dimensions)"),
        "ROW-DQ": row_node("ROW-DQ", ["C-DQ-LINE", "C-DQ-DIM"]),
        "C-DQ-LINE": chart_node("C-DQ-LINE", "Ops - Data Quality Trend (%)", 4, 46, "ROW-DQ"),
        "C-DQ-DIM": chart_node("C-DQ-DIM", "Ops - DQ Pass Rate by 6 Dimensions", 4, 46, "ROW-DQ"),

        "HDR-04": header_node("HDR-04", "04. Data Freshness, SLA Misses & Incidents"),
        "ROW-FRESH": row_node("ROW-FRESH", ["C-FRESH-TBL"]),
        "C-FRESH-TBL": chart_node("C-FRESH-TBL", "Ops - Data Freshness & SLA", 8, 50, "ROW-FRESH"),
        "ROW-AF-SLA": row_node("ROW-AF-SLA", ["C-AF-SLA"]),
        "C-AF-SLA": chart_node("C-AF-SLA", "Ops - Airflow SLA Misses & Task Failures", 8, 50, "ROW-AF-SLA"),
        "ROW-INC": row_node("ROW-INC", ["C-INC-TBL"]),
        "C-INC-TBL": chart_node("C-INC-TBL", "Ops - Recent Incidents", 8, 46, "ROW-INC"),

        "ROW-SPARE": row_node("ROW-SPARE", []),
    }


def main() -> None:
    env = load_env(ENV_PATH)
    client = SupersetClient(BASE_URL, env["SUPERSET_ADMIN_USER"], env["SUPERSET_ADMIN_PASSWORD"])

    dbs = {d["database_name"]: d["id"] for d in client.request("GET", "/api/v1/database/?q=(page_size:50)")["result"]}
    trino_id = dbs.get("Trino", 1)
    airflow_db_id = next((did for name, did in dbs.items() if "airflow" in name.lower()), dbs.get("PostgreSQL"))

    existing_ds = {d["table_name"]: d["id"] for d in client.request("GET", "/api/v1/dataset/?q=(page_size:200)")["result"]}
    existing_charts = {c["slice_name"]: c["id"] for c in client.request("GET", "/api/v1/chart/?q=(page_size:200)")["result"]}
    existing_dashboards = {d["dashboard_title"]: d["id"] for d in client.request("GET", "/api/v1/dashboard/?q=(page_size:200)")["result"]}

    ds = {
        "af_pipe": upsert_dataset(client, existing_ds, "ops_airflow_01_pipeline_status", "airflow_01_pipeline_status.sql", airflow_db_id, "public"),
        "af_daily": upsert_dataset(client, existing_ds, "ops_airflow_01b_daily_trend", "airflow_01b_dag_daily_trend.sql", airflow_db_id, "public"),
        "af_sla": upsert_dataset(client, existing_ds, "ops_airflow_04_sla_failures", "airflow_04_sla_and_task_failures.sql", airflow_db_id, "public"),
        "ingest": upsert_dataset(client, existing_ds, "ops_02_ingestion", "02_ingestion_monitoring.sql", trino_id, "audit"),
        "dq": upsert_dataset(client, existing_ds, "ops_03_data_quality", "03_data_quality_monitoring.sql", trino_id, "audit"),
        "fresh": upsert_dataset(client, existing_ds, "ops_04_freshness_sla", "04_freshness_and_sla.sql", trino_id, "audit"),
        "incidents": upsert_dataset(client, existing_ds, "ops_05_incidents", "05_recent_incidents.sql", trino_id, "audit"),
    }

    charts = build_charts(client, existing_charts, ds)
    payload = {"dashboard_title": DASHBOARD_TITLE, "position_json": json.dumps(build_layout(charts)), "published": True}

    if DASHBOARD_TITLE in existing_dashboards:
        dash_id = existing_dashboards[DASHBOARD_TITLE]
        client.request("PUT", f"/api/v1/dashboard/{dash_id}", payload)
        print(f"Updated dashboard '{DASHBOARD_TITLE}' (id={dash_id})")
    else:
        dash_id = client.request("POST", "/api/v1/dashboard/", payload)["id"]
        print(f"Created dashboard '{DASHBOARD_TITLE}' (id={dash_id})")

    print(f"Dashboard URL: {BASE_URL}/superset/dashboard/{dash_id}/")


if __name__ == "__main__":
    main()

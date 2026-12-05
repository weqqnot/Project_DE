"""Luồng 3 — Tạo sẵn Superset Native Alerts & Reports (bắn Email CSV/Text qua Mailpit).

Chạy:
    python infrastructure/superset/setup_alerts_reports.py
"""

import json
from pathlib import Path

from ops_dashboard import BASE_URL, ENV_PATH, SupersetClient, load_env


def upsert_report(client: SupersetClient, existing: dict[str, int], payload: dict) -> int:
    name = payload["name"]
    if name in existing:
        rid = existing[name]
        client.request("PUT", f"/api/v1/report/{rid}", payload)
        print(f"Updated {payload['type']} '{name}' (id={rid})")
        return rid
    res = client.request("POST", "/api/v1/report/", payload)
    rid = res["id"]
    existing[name] = rid
    print(f"Created {payload['type']} '{name}' (id={rid})")
    return rid


def main() -> None:
    env = load_env(ENV_PATH)
    client = SupersetClient(BASE_URL, env["SUPERSET_ADMIN_USER"], env["SUPERSET_ADMIN_PASSWORD"])

    dbs = {d["database_name"]: d["id"] for d in client.request("GET", "/api/v1/database/?q=(page_size:50)")["result"]}
    trino_id = dbs.get("Trino", 1)

    charts = {c["slice_name"]: c["id"] for c in client.request("GET", "/api/v1/chart/?q=(page_size:200)")["result"]}
    existing_reports = {r["name"]: r["id"] for r in client.request("GET", "/api/v1/report/?q=(page_size:100)")["result"]}

    fresh_chart_id = charts["Ops - Data Freshness & SLA"]
    incidents_chart_id = charts["Ops - Recent Incidents"]
    pipeline_chart_id = charts["Ops - Pipeline Status Detail"]

    email_recipient = [{"type": "Email", "recipient_config_json": {"target": "dataops-team@lakehouse.local"}}]

    items = [
        {
            "name": "Alert_DQ_Quarantine_Detected",
            "type": "Alert",
            "active": True,
            "crontab": "0 7 * * *",
            "timezone": "Asia/Ho_Chi_Minh",
            "database": trino_id,
            "sql": (
                "SELECT COUNT(*) AS reject_count\n"
                "FROM iceberg.quarantine.sales_rejects\n"
                "WHERE _quarantined_at >= CURRENT_TIMESTAMP - INTERVAL '1' DAY"
            ),
            "validator_type": "operator",
            "validator_config_json": {"op": ">", "threshold": 0.0},
            "chart": incidents_chart_id,
            "report_format": "CSV",
            "recipients": email_recipient,
            "description": "Cảnh báo khi phát hiện bản ghi lỗi DQ rơi vào Quarantine trong 24h qua.",
            "grace_period": 3600,
            "working_timeout": 120,
        },
        {
            "name": "Alert_SLA_Overdue_Tables",
            "type": "Alert",
            "active": True,
            "crontab": "30 7 * * *",
            "timezone": "Asia/Ho_Chi_Minh",
            "database": trino_id,
            "sql": (
                "SELECT COUNT(*) AS overdue_count\n"
                "FROM (\n"
                "    SELECT target_table, MAX(ended_at) AS last_end\n"
                "    FROM iceberg.audit.etl_run_log\n"
                "    WHERE status != 'FAILED'\n"
                "    GROUP BY target_table\n"
                "    HAVING MAX(ended_at) < CURRENT_TIMESTAMP - INTERVAL '24' HOUR\n"
                ") t"
            ),
            "validator_type": "operator",
            "validator_config_json": {"op": ">", "threshold": 0.0},
            "chart": fresh_chart_id,
            "report_format": "CSV",
            "recipients": email_recipient,
            "description": "Cảnh báo khi có bảng Lakehouse quá 24h chưa được cập nhật thành công.",
            "grace_period": 3600,
            "working_timeout": 120,
        },
        {
            "name": "Report_Daily_Pipeline_Status_CSV",
            "type": "Report",
            "active": True,
            "crontab": "0 7 * * *",
            "timezone": "Asia/Ho_Chi_Minh",
            "chart": pipeline_chart_id,
            "report_format": "CSV",
            "recipients": email_recipient,
            "description": "Báo cáo CSV hàng ngày về trạng thái thực thi toàn bộ Pipeline / DAG.",
            "working_timeout": 120,
        },
    ]

    for item in items:
        upsert_report(client, existing_reports, item)

    print(f"Done! Check UI at: {BASE_URL}/alert/list/")


if __name__ == "__main__":
    main()

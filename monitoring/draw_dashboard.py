"""Phần 2: File riêng chỉ để VẼ BỐ CỤC (Layout) & TẠO DASHBOARD trên Superset.

Tùy chỉnh giao diện tại đây:
    - Sửa vị trí, chiều rộng (`width`, tổng mỗi ROW <= 12) hoặc chiều cao (`height`) trong `build_layout()`.
    - Có thể chạy độc lập để cập nhật lại bố cục Dashboard mà không cần sửa SQL/Charts.

Cách chạy:
    python monitoring/draw_dashboard.py
"""

import json
import sys
from pathlib import Path

# Đảm bảo import được `monitoring.superset_setup` dù chạy từ thư mục nào
REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from monitoring.superset_setup import BASE_URL, SupersetClient, load_env, setup_datasets_and_charts

DASHBOARD_TITLE = "Giám sát vận hành Lakehouse"


def build_layout(charts: dict[str, int]) -> dict:
    """Định nghĩa bố cục 3 phần trên Superset Grid (tổng width mỗi hàng = 12 cột)."""
    def chart_node(cid: str, name: str, width: int, height: int, parent: str) -> dict:
        return {
            "type": "CHART",
            "id": cid,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID", parent],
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
                "HDR-1", "ROW-SVC-KPI", "ROW-SVC-TBL",
                "HDR-2", "ROW-DAG-KPI", "ROW-TASK-KPI", "ROW-DAG-SUM", "ROW-DAG-RUN", "ROW-TASK-TBL",
                "HDR-3", "ROW-RES-KPI", "ROW-RES-TBL",
            ],
            "parents": ["ROOT_ID"],
        },
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": DASHBOARD_TITLE}},

        # Phần 1: Trạng thái Services Container
        "HDR-1": header_node("HDR-1", "1. Trạng thái Services Container (Docker)"),
        "ROW-SVC-KPI": row_node("ROW-SVC-KPI", ["C-SH1", "C-SH2"]),
        "C-SH1": chart_node("C-SH1", "KPI - Container HEALTHY", 6, 20, "ROW-SVC-KPI"),
        "C-SH2": chart_node("C-SH2", "KPI - Container UNHEALTHY", 6, 20, "ROW-SVC-KPI"),
        "ROW-SVC-TBL": row_node("ROW-SVC-TBL", ["C-SH-TBL"]),
        "C-SH-TBL": chart_node("C-SH-TBL", "Trạng thái các Services Container", 12, 42, "ROW-SVC-TBL"),

        # Phần 2: Tình trạng Pipeline (Airflow)
        "HDR-2": header_node("HDR-2", "2. Tình trạng Pipeline (Airflow DAG & Task)"),
        "ROW-DAG-KPI": row_node("ROW-DAG-KPI", ["C-DK1", "C-DK2", "C-DK3", "C-DK4"]),
        "C-DK1": chart_node("C-DK1", "KPI - Tổng số DAG", 3, 20, "ROW-DAG-KPI"),
        "C-DK2": chart_node("C-DK2", "KPI - DAG Active / Paused", 3, 20, "ROW-DAG-KPI"),
        "C-DK3": chart_node("C-DK3", "KPI - Tổng DAG Runs", 3, 20, "ROW-DAG-KPI"),
        "C-DK4": chart_node("C-DK4", "KPI - DAG Runs Failed", 3, 20, "ROW-DAG-KPI"),
        "ROW-TASK-KPI": row_node("ROW-TASK-KPI", ["C-TK1", "C-TK2", "C-TK3"]),
        "C-TK1": chart_node("C-TK1", "KPI - Task Success", 4, 20, "ROW-TASK-KPI"),
        "C-TK2": chart_node("C-TK2", "KPI - Task Failed", 4, 20, "ROW-TASK-KPI"),
        "C-TK3": chart_node("C-TK3", "KPI - Task Running", 4, 20, "ROW-TASK-KPI"),
        "ROW-DAG-SUM": row_node("ROW-DAG-SUM", ["C-DSUM"]),
        "C-DSUM": chart_node("C-DSUM", "DAG Summary (Tổng hợp theo DAG)", 12, 42, "ROW-DAG-SUM"),
        "ROW-DAG-RUN": row_node("ROW-DAG-RUN", ["C-DRUN"]),
        "C-DRUN": chart_node("C-DRUN", "DAG Detail (Chi tiết các DAG Runs)", 12, 46, "ROW-DAG-RUN"),
        "ROW-TASK-TBL": row_node("ROW-TASK-TBL", ["C-TTBL"]),
        "C-TTBL": chart_node("C-TTBL", "Chi tiết Task & Thời gian thực thi", 12, 46, "ROW-TASK-TBL"),

        # Phần 3: Tài nguyên Container Docker
        "HDR-3": header_node("HDR-3", "3. Tài nguyên Container Docker (CPU, RAM, Disk)"),
        "ROW-RES-KPI": row_node("ROW-RES-KPI", ["C-RK1", "C-RK2"]),
        "C-RK1": chart_node("C-RK1", "KPI - Tổng RAM đang dùng (MB)", 6, 20, "ROW-RES-KPI"),
        "C-RK2": chart_node("C-RK2", "KPI - CPU trung bình (%)", 6, 20, "ROW-RES-KPI"),
        "ROW-RES-TBL": row_node("ROW-RES-TBL", ["C-RTBL"]),
        "C-RTBL": chart_node("C-RTBL", "Tài nguyên CPU, RAM, Disk của Container", 12, 46, "ROW-RES-TBL"),
    }


def draw_dashboard(client: SupersetClient, charts: dict[str, int]) -> int:
    """Tạo mới hoặc cập nhật bố cục Dashboard trên Superset."""
    existing_dashboards = {
        d["dashboard_title"]: d["id"]
        for d in client.request("GET", "/api/v1/dashboard/?q=(page_size:200)")["result"]
    }
    payload = {
        "dashboard_title": DASHBOARD_TITLE,
        "position_json": json.dumps(build_layout(charts)),
        "published": True,
    }
    if DASHBOARD_TITLE in existing_dashboards:
        dash_id = existing_dashboards[DASHBOARD_TITLE]
        client.request("PUT", f"/api/v1/dashboard/{dash_id}", payload)
        print(f"Đã cập nhật Dashboard '{DASHBOARD_TITLE}' (id={dash_id})")
    else:
        dash_id = client.request("POST", "/api/v1/dashboard/", payload)["id"]
        print(f"Đã tạo Dashboard '{DASHBOARD_TITLE}' (id={dash_id})")

    print(f"Mở Dashboard tại: {BASE_URL}/superset/dashboard/{dash_id}/")
    return dash_id


def main() -> None:
    env = load_env()
    client = SupersetClient(BASE_URL, env["SUPERSET_ADMIN_USER"], env["SUPERSET_ADMIN_PASSWORD"])
    charts = setup_datasets_and_charts(client, env)
    draw_dashboard(client, charts)


if __name__ == "__main__":
    main()

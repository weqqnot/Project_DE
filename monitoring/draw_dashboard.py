"""Phần 2: File riêng chỉ để VẼ BỐ CỤC (Layout) & TẠO DASHBOARD trên Superset.

Tùy chỉnh giao diện tại đây:
    - Sửa vị trí, chiều rộng (`width`, tổng mỗi ROW <= 12) hoặc chiều cao (`height`) trong `build_layout()`.
    - Có thể chạy độc lập để cập nhật lại bố cục Dashboard mà không cần sửa SQL/Charts.

Cách chạy:
    python monitoring/draw_dashboard.py
"""

import sys
from pathlib import Path

# Đảm bảo import được package `monitoring` dù chạy từ thư mục nào.
REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from monitoring.superset_dashboard_setup import (
    SupersetClient,
    get_superset_base_url,
    load_env,
    setup_datasets_and_charts,
    upsert_dashboard,
)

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
                "HDR-1", "ROW-SVC-STATUS",
                "HDR-2", "ROW-DAG-KPI", "ROW-TASK-STATUS", "ROW-DAG-SUM", "ROW-DAG-RUN", "ROW-TASK-TBL",
                "HDR-3", "ROW-RES-KPI", "ROW-RES-TBL",
            ],
            "parents": ["ROOT_ID"],
        },
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": DASHBOARD_TITLE}},

        # Phần 1: Trạng thái Services Container
        "HDR-1": header_node("HDR-1", "1. Trạng thái Services Container (Docker)"),
        "ROW-SVC-STATUS": row_node("ROW-SVC-STATUS", ["C-SVC-PIE", "C-SVC-TBL"]),
        "C-SVC-PIE": chart_node("C-SVC-PIE", "Tổng quan trạng thái Container", 4, 42, "ROW-SVC-STATUS"),
        "C-SVC-TBL": chart_node("C-SVC-TBL", "Trạng thái các Services Container", 8, 42, "ROW-SVC-STATUS"),

        # Phần 2: Tình trạng Pipeline (Airflow)
        "HDR-2": header_node("HDR-2", "2. Tình trạng Pipeline (Airflow DAG & Task)"),
        "ROW-DAG-KPI": row_node("ROW-DAG-KPI", ["C-DK1", "C-DK2", "C-DK3", "C-DK4"]),
        "C-DK1": chart_node("C-DK1", "Tổng số DAG", 3, 20, "ROW-DAG-KPI"),
        "C-DK2": chart_node("C-DK2", "DAG Active / Paused", 3, 20, "ROW-DAG-KPI"),
        "C-DK3": chart_node("C-DK3", "Tổng DAG Runs", 3, 20, "ROW-DAG-KPI"),
        "C-DK4": chart_node("C-DK4", "DAG Runs Failed", 3, 20, "ROW-DAG-KPI"),
        "ROW-TASK-STATUS": row_node("ROW-TASK-STATUS", ["C-TASK-STATUS"]),
        "C-TASK-STATUS": chart_node("C-TASK-STATUS", "Trạng thái Task", 12, 36, "ROW-TASK-STATUS"),
        "ROW-DAG-SUM": row_node("ROW-DAG-SUM", ["C-DSUM"]),
        "C-DSUM": chart_node("C-DSUM", "DAG Summary (Tổng hợp theo DAG)", 12, 42, "ROW-DAG-SUM"),
        "ROW-DAG-RUN": row_node("ROW-DAG-RUN", ["C-DRUN"]),
        "C-DRUN": chart_node("C-DRUN", "DAG Detail (Chi tiết các DAG Runs)", 12, 46, "ROW-DAG-RUN"),
        "ROW-TASK-TBL": row_node("ROW-TASK-TBL", ["C-TTBL"]),
        "C-TTBL": chart_node("C-TTBL", "Chi tiết Task & Thời gian thực thi", 12, 46, "ROW-TASK-TBL"),

        # Phần 3: Tài nguyên Container Docker
        "HDR-3": header_node("HDR-3", "3. Tài nguyên Container Docker (CPU, RAM, Disk)"),
        "ROW-RES-KPI": row_node("ROW-RES-KPI", ["C-RK1", "C-RK2"]),
        "C-RK1": chart_node("C-RK1", "Tổng RAM đang dùng (MB)", 6, 20, "ROW-RES-KPI"),
        "C-RK2": chart_node("C-RK2", "CPU trung bình (%)", 6, 20, "ROW-RES-KPI"),
        "ROW-RES-TBL": row_node("ROW-RES-TBL", ["C-RTBL"]),
        "C-RTBL": chart_node("C-RTBL", "Tài nguyên CPU, RAM, Disk của Container", 12, 46, "ROW-RES-TBL"),
    }


def draw_dashboard(client: SupersetClient, charts: dict[str, int]) -> int:
    """Tạo mới hoặc cập nhật bố cục Dashboard trên Superset."""
    return upsert_dashboard(client, DASHBOARD_TITLE, build_layout(charts))


def main() -> None:
    env = load_env()
    client = SupersetClient(
        get_superset_base_url(env),
        env["SUPERSET_ADMIN_USER"],
        env["SUPERSET_ADMIN_PASSWORD"],
    )
    charts = setup_datasets_and_charts(client, env)
    draw_dashboard(client, charts)


if __name__ == "__main__":
    main()

"""Tạo các biểu đồ DQ và bố cục dashboard trên Superset."""

from monitoring.superset_dashboard_setup import SupersetClient, adhoc_metric, upsert_chart


def build_charts(
    client: SupersetClient,
    existing: dict[str, int],
    datasets: dict[str, int],
) -> dict[str, int]:
    charts: dict[str, int] = {}
    # Đổi tên các chart tiếng Anh đã tạo trước đây, đồng thời giữ nguyên ID chart.
    legacy_chart_names = {
        "Total Records": "Tổng số bản ghi",
        "Valid Records": "Bản ghi hợp lệ",
        "Rejected Records": "Bản ghi bị loại",
        "DQ Pass Rate": "Tỷ lệ đạt chất lượng",
        "Failed Rules": "Quy tắc có vi phạm",
        "Affected Tables": "Bảng bị ảnh hưởng",
        "DQ Pass Rate by Table": "Tỷ lệ đạt chất lượng theo bảng",
        "Rejected Records by DQ Rule": "Lượt vi phạm theo quy tắc",
        "Data Quality Trend": "Xu hướng chất lượng dữ liệu",
    }
    for old_name, new_name in legacy_chart_names.items():
        if new_name not in existing and old_name in existing:
            existing[new_name] = existing.pop(old_name)

    overview_metrics = (
        ("Tổng số bản ghi", "total_records", "Tổng số bản ghi", "Bản ghi được kiểm tra"),
        ("Bản ghi hợp lệ", "valid_records", "Bản ghi hợp lệ", "Bản ghi đạt kiểm tra chất lượng"),
        ("Bản ghi bị loại", "rejected_records", "Bản ghi bị loại", "Bản ghi trong vùng cách ly"),
        ("Tỷ lệ đạt chất lượng", "dq_pass_rate_pct", "Tỷ lệ đạt (%)", "Tỷ lệ bản ghi hợp lệ"),
        ("Quy tắc có vi phạm", "failed_rules", "Quy tắc có vi phạm", "Số quy tắc phát hiện lỗi"),
        ("Bảng bị ảnh hưởng", "affected_tables", "Bảng bị ảnh hưởng", "Số bảng có vi phạm"),
    )
    for chart_name, column, label, subtitle in overview_metrics:
        metric = adhoc_metric(column, "MAX", label)
        charts[chart_name] = upsert_chart(
            client,
            existing,
            chart_name,
            "big_number_total",
            datasets["dq_overview"],
            {
                "metric": metric,
                "subheader": subtitle,
                "y_axis_format": ".2f" if column == "dq_pass_rate_pct" else "SMART_NUMBER",
            },
            {"metrics": [metric]},
        )

    pass_rate_metric = adhoc_metric("dq_pass_rate_pct", "AVG", "Tỷ lệ đạt (%)")
    charts["Tỷ lệ đạt chất lượng theo bảng"] = upsert_chart(
        client,
        existing,
        "Tỷ lệ đạt chất lượng theo bảng",
        "dist_bar",
        datasets["dq_pass_rate_by_table"],
        {
            "metrics": [pass_rate_metric],
            "groupby": ["table_name"],
            "y_axis_format": ".2f",
            "show_legend": False,
        },
        {
            "metrics": [pass_rate_metric],
            "groupby": ["table_name"],
            "row_limit": 50,
        },
    )

    rule_metric = adhoc_metric("violation_count", "SUM", "Số lượt vi phạm")
    charts["Lượt vi phạm theo quy tắc"] = upsert_chart(
        client,
        existing,
        "Lượt vi phạm theo quy tắc",
        "pie",
        datasets["dq_violations_by_rule"],
        {
            "groupby": ["rule_name"],
            "metric": rule_metric,
            "show_labels": True,
            "show_legend": True,
        },
        {
            "metrics": [rule_metric],
            "groupby": ["rule_name"],
            "row_limit": 20,
        },
    )

    trend_metric = adhoc_metric("dq_pass_rate_pct", "AVG", "Tỷ lệ đạt (%)")
    charts["Xu hướng chất lượng dữ liệu"] = upsert_chart(
        client,
        existing,
        "Xu hướng chất lượng dữ liệu",
        "echarts_timeseries_line",
        datasets["dq_quality_trend"],
        {
            "granularity_sqla": "run_day",
            "time_grain_sqla": "P1D",
            "time_range": "No filter",
            "x_axis": "run_day",
            "metrics": [trend_metric],
            "show_legend": False,
            "y_axis_format": ".2f",
        },
        {
            "granularity": "run_day",
            "time_grain_sqla": "P1D",
            "time_range": "No filter",
            "metrics": [trend_metric],
            "is_timeseries": True,
            "row_limit": 1000,
        },
    )
    return charts


def dashboard_layout(charts: dict[str, int], title: str) -> dict:
    def chart_node(node_id: str, chart_name: str, width: int, height: int, row_id: str) -> dict:
        return {
            "type": "CHART",
            "id": node_id,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID", row_id],
            "meta": {
                "width": width,
                "height": height,
                "chartId": charts[chart_name],
                "sliceName": chart_name,
            },
        }

    def row_node(node_id: str, children: list[str]) -> dict:
        return {
            "type": "ROW",
            "id": node_id,
            "children": children,
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }

    grid_children = [
        "HDR-OVERVIEW", "ROW-KPI-1", "ROW-KPI-2",
        "HDR-TABLE", "ROW-TABLE",
        "HDR-RULE", "ROW-RULE",
        "HDR-TREND", "ROW-TREND",
    ]
    nodes = {
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {
            "type": "GRID",
            "id": "GRID_ID",
            "children": grid_children,
            "parents": ["ROOT_ID"],
        },
        "HEADER_ID": {
            "id": "HEADER_ID",
            "type": "HEADER",
            "meta": {"text": title},
        },
    }

    for header_id, header_text in (
        ("HDR-OVERVIEW", "1. Tổng quan - 30 ngày gần nhất"),
        ("HDR-TABLE", "2. Tỷ lệ đạt chất lượng theo bảng"),
        ("HDR-RULE", "3. Lượt vi phạm theo quy tắc"),
        ("HDR-TREND", "4. Xu hướng chất lượng dữ liệu"),
    ):
        nodes[header_id] = {
            "type": "HEADER",
            "id": header_id,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {
                "text": header_text,
                "headerSize": "MEDIUM_HEADER",
                "background": "BACKGROUND_TRANSPARENT",
            },
        }

    kpi_rows = [
        [
            ("Tổng số bản ghi", "total_records"),
            ("Bản ghi hợp lệ", "valid_records"),
            ("Bản ghi bị loại", "rejected_records"),
        ],
        [
            ("Tỷ lệ đạt chất lượng", "dq_pass_rate_pct"),
            ("Quy tắc có vi phạm", "failed_rules"),
            ("Bảng bị ảnh hưởng", "affected_tables"),
        ],
    ]
    for row_index, row in enumerate(kpi_rows, start=1):
        row_id = f"ROW-KPI-{row_index}"
        chart_ids = []
        for chart_index, (chart_name, _) in enumerate(row, start=1):
            chart_id = f"C-KPI-{row_index}-{chart_index}"
            chart_ids.append(chart_id)
            nodes[chart_id] = chart_node(chart_id, chart_name, 4, 20, row_id)
        nodes[row_id] = row_node(row_id, chart_ids)

    for row_id, chart_name, width, height in (
        ("ROW-TABLE", "Tỷ lệ đạt chất lượng theo bảng", 12, 42),
        ("ROW-RULE", "Lượt vi phạm theo quy tắc", 12, 42),
        ("ROW-TREND", "Xu hướng chất lượng dữ liệu", 12, 42),
    ):
        chart_id = f"C-{row_id}"
        nodes[chart_id] = chart_node(chart_id, chart_name, width, height, row_id)
        nodes[row_id] = row_node(row_id, [chart_id])

    return {"DASHBOARD_VERSION_KEY": "v2", **nodes}

# -*- coding: utf-8 -*-
"""Vẽ Hình 4.1 (Bronze), 4.2 (Silver), 4.3 (ERD Gold) cho chương 4. Chạy: python draw_ch4.py <thư mục ra>"""
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

plt.rcParams["font.family"] = "Arial"
OUT = Path(sys.argv[1])
OUT.mkdir(parents=True, exist_ok=True)

INK = "#1f2937"
C_SRC = "#e5e7eb"    # nguồn, cấu hình
C_STEP = "#dbeafe"   # bước xử lý
C_OUT = "#dcfce7"    # bảng đích
C_BAD = "#fee2e2"    # lỗi, cách ly
C_AUD = "#fef3c7"    # nhật ký


def box(ax, x, y, w, h, text, fc, fs=9, bold=False, ls="-"):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08",
                                fc=fc, ec=INK, lw=1.0, ls=ls))
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=fs, color=INK,
            fontweight="bold" if bold else "normal", linespacing=1.25)
    return (x, y, w, h)


def arrow(ax, p, q, label=None, dashed=False, lpos=0.5, loff=(0, 0.12), color=INK):
    ax.annotate("", xy=q, xytext=p, arrowprops=dict(arrowstyle="-|>", lw=1.1, color=color,
                ls="--" if dashed else "-", shrinkA=0, shrinkB=0))
    if label:
        mx, my = p[0] + (q[0] - p[0]) * lpos + loff[0], p[1] + (q[1] - p[1]) * lpos + loff[1]
        ax.text(mx, my, label, ha="center", va="center", fontsize=8, color=color, style="italic",
                bbox=dict(fc="white", ec="none", pad=0.5))


def canvas(w, h):
    fig, ax = plt.subplots(figsize=(w, h))
    ax.set_xlim(0, w)
    ax.set_ylim(0, h)
    ax.axis("off")
    return fig, ax


def save(fig, name):
    fig.savefig(OUT / name, dpi=200, bbox_inches="tight", pad_inches=0.05, facecolor="white")
    plt.close(fig)


# ---------------------------------------------------------------- Hình 4.1
def fig_bronze():
    fig, ax = canvas(11, 5.0)
    # Nguồn
    box(ax, 0.1, 3.0, 1.9, 0.9, "Oracle XE\nLAKEHOUSE.<BẢNG>\n(JDBC)", C_SRC, fs=8.5)
    box(ax, 0.1, 1.6, 1.9, 0.9, "Tệp CSV\ndata/<bảng>/\nYYYY-MM-DD.csv", C_SRC, fs=8.5)
    # Cấu hình
    box(ax, 2.6, 4.25, 2.3, 0.6, "bronze_tables.yaml\n(ánh xạ cột, cột mốc)", C_SRC, fs=8)
    box(ax, 5.3, 4.25, 2.3, 0.6, "sql/ddl/bronze/<bảng>.sql\n(cột, kiểu, phân vùng)", C_SRC, fs=8)
    # Các bước hàng trên
    s1 = box(ax, 2.6, 2.75, 2.3, 1.0, "1. Tạo bảng từ DDL\nnếu chưa có; kiểm tra\ncột khai báo", C_STEP)
    s2 = box(ax, 5.3, 2.75, 2.3, 1.0, "2. Tìm mốc của nguồn\n(MAX theo _source_system);\nkiểm tra khoảng xử lý lại", C_STEP, fs=8.5)
    s3 = box(ax, 8.0, 2.75, 2.3, 1.0, "3. Đọc phần mới\nOracle: WHERE cột mốc > mốc\nCSV: tệp có ngày > mốc", C_STEP, fs=8.5)
    # Hàng dưới
    s4 = box(ax, 8.0, 1.05, 2.3, 1.0, "4. Ánh xạ cột, ép kiểu\ntheo DDL, đếm lỗi ép kiểu,\nthêm 6 cột metadata", C_STEP, fs=8.5)
    s5 = box(ax, 5.3, 1.05, 2.3, 1.0, "5. Ghi Bronze\nlần đầu: ghi đè phần của nguồn\nsau đó: ghi thêm (append)", C_STEP, fs=8.5)
    s6 = box(ax, 2.6, 1.05, 2.3, 1.0, "6. Ghi nhật ký\naudit.etl_run_log\n(mốc, số dòng, snapshot)", C_AUD, fs=8.5)
    out = box(ax, 5.3, 0.0, 2.3, 0.62, "lakehouse.bronze.<bảng>", C_OUT, fs=9, bold=True)
    # Mũi tên
    arrow(ax, (2.0, 3.45), (2.6, 3.3))
    arrow(ax, (2.0, 2.05), (2.6, 3.0))
    arrow(ax, (3.75, 4.25), (3.75, 3.75))
    arrow(ax, (6.45, 4.25), (6.45, 3.75))
    arrow(ax, (4.9, 3.25), (5.3, 3.25))
    arrow(ax, (7.6, 3.25), (8.0, 3.25))
    arrow(ax, (9.15, 2.75), (9.15, 2.05))
    arrow(ax, (8.0, 1.55), (7.6, 1.55))
    arrow(ax, (5.3, 1.55), (4.9, 1.55))
    arrow(ax, (6.45, 1.05), (6.45, 0.62))
    ax.text(0.1, 0.25, "Mã thoát: 0 có dữ liệu mới · 99 không có gì mới (Skipped) · 1 có bảng lỗi",
            fontsize=8, color=INK, style="italic")
    save(fig, "hinh-4-1-bronze.png")


# ---------------------------------------------------------------- Hình 4.2
def fig_silver():
    fig, ax = canvas(11, 5.6)
    b0 = box(ax, 0.1, 3.9, 2.1, 1.0, "lakehouse.bronze.<thực thể>\n(_source_system =\noracle | csv)", C_SRC, fs=8.5)
    s2 = box(ax, 2.7, 3.9, 2.0, 1.0, "2. Đọc dòng mới\n_ingested_at > mốc\ncủa từng nguồn", C_STEP, fs=8.5)
    s3 = box(ax, 5.2, 3.9, 2.0, 1.0, "3. Làm sạch\ntransform() của bảng\nsinh khóa thay thế", C_STEP, fs=8.5)
    s4 = box(ax, 7.7, 3.9, 2.0, 1.0, "4. Tách theo luật\ntừng dòng\nDQ-01, 02, 03, 05", C_STEP, fs=8.5)
    m = box(ax, 5.2, 5.15, 2.0, 0.42, "silver danh mục (is_current)", C_SRC, fs=7.5)
    s5 = box(ax, 7.7, 2.2, 2.0, 0.9, "5. Loại trùng\ntheo khóa\n(SCD2: khóa + valid_from)", C_STEP, fs=8.5)
    s6 = box(ax, 5.2, 2.2, 2.0, 0.9, "6. MERGE INTO\nSCD1: sales\nSCD2: danh mục", C_STEP, fs=8.5)
    s7 = box(ax, 2.7, 2.2, 2.0, 0.9, "7. Kiểm tra mức bảng\nDQ-06, DQ-07, DQ-08", C_STEP, fs=8.5)
    out = box(ax, 0.1, 2.25, 2.1, 0.8, "lakehouse.silver.\n<thực thể>", C_OUT, fs=9, bold=True)
    q = box(ax, 7.7, 0.35, 2.0, 0.95, "8. Ghi vùng cách ly\nquarantine.\nsilver_rejects", C_BAD, fs=8.5)
    rb = box(ax, 2.7, 0.35, 2.0, 0.95, "Quay về snapshot\ntrước khi chạy;\nkhông ghi cách ly", C_BAD, fs=8.5)
    au = box(ax, 0.1, 0.45, 2.1, 0.75, "audit.dq_check_results\naudit.etl_run_log", C_AUD, fs=8)
    arrow(ax, (2.2, 4.4), (2.7, 4.4))
    arrow(ax, (4.7, 4.4), (5.2, 4.4))
    arrow(ax, (7.2, 4.4), (7.7, 4.4))
    arrow(ax, (6.2, 5.15), (6.2, 4.9), dashed=True)
    ax.text(7.3, 5.05, "tra khóa ngoại (sales)", fontsize=7.5, style="italic", color=INK)
    arrow(ax, (8.7, 3.9), (8.7, 3.1), "dòng đúng", loff=(0.55, 0))
    arrow(ax, (9.7, 4.2), (10.3, 4.2))
    ax.plot([10.3, 10.3], [4.2, 0.82], color=INK, lw=1.1)
    arrow(ax, (10.3, 0.82), (9.7, 0.82))
    ax.text(10.38, 2.6, "dòng lỗi\n(chờ bước 7)", fontsize=8, style="italic", color=INK, rotation=90, va="center")
    arrow(ax, (7.7, 2.65), (7.2, 2.65))
    arrow(ax, (5.2, 2.65), (4.7, 2.65))
    arrow(ax, (2.7, 2.65), (2.2, 2.65), "đạt", loff=(0, 0.15))
    arrow(ax, (4.7, 2.35), (7.7, 1.0), "đạt", lpos=0.55, loff=(0.1, 0.15))
    arrow(ax, (3.7, 2.2), (3.7, 1.3), "không đạt", loff=(0.55, 0))
    arrow(ax, (2.7, 2.4), (2.2, 1.0), dashed=True)
    save(fig, "hinh-4-3-silver.png")


# ---------------------------------------------------------------- Hình 4.3
def table_box(ax, x, y_top, w, title, rows, fc_head, fs=7.6, rh=0.235):
    """Vẽ một bảng ERD: tiêu đề + các dòng (tên cột, nhãn khóa). Trả về (x, y_dưới, w, y_trên)."""
    h = rh * (len(rows) + 1) + 0.08
    y = y_top - h
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.0,rounding_size=0.05",
                                fc="white", ec=INK, lw=1.0))
    ax.add_patch(FancyBboxPatch((x, y_top - rh - 0.04), w, rh + 0.04, boxstyle="round,pad=0.0,rounding_size=0.05",
                                fc=fc_head, ec=INK, lw=1.0))
    ax.text(x + w / 2, y_top - rh / 2 - 0.02, title, ha="center", va="center", fontsize=8.5, fontweight="bold", color=INK)
    for i, (name, tag) in enumerate(rows):
        yy = y_top - rh * (i + 1.5) - 0.06
        ax.text(x + 0.08, yy, name, ha="left", va="center", fontsize=fs, color=INK,
                fontweight="bold" if "PK" in tag else "normal")
        if tag:
            ax.text(x + w - 0.08, yy, tag, ha="right", va="center", fontsize=6.8, color="#6b7280")
    return x, y, w, y_top


def fig_erd():
    fig, ax = canvas(11.5, 8.2)
    fact = table_box(ax, 4.15, 7.9, 3.2, "fact_sales", [
        ("sales_line_id", "PK"), ("order_id", "DD"), ("order_number, line_item", "NK"),
        ("order_date_key", "FK"), ("delivery_date_key", "FK"), ("customer_id", "FK"),
        ("store_id", "FK"), ("product_id", "FK"), ("order_date", "PART"),
        ("effective_delivery_date", ""), ("sales_channel, delivery_status", ""),
        ("customer_code, store_code, product_code", ""), ("quantity", "M"),
        ("unit_price_usd, unit_cost_usd", "giá chụp"), ("gross_revenue_usd", "M"),
        ("total_cost_usd, gross_profit_usd", "M"), ("delivery_days", "M"),
        ("price_snapshot_at", ""), ("is_deleted", ""), ("_source_system", ""),
        ("_silver_updated_at", "mốc"), ("_gold_loaded_at", ""),
    ], "#bfdbfe")
    dd = table_box(ax, 0.1, 7.9, 3.0, "dim_date", [
        ("date_key (yyyyMMdd)", "PK"), ("full_date", ""), ("year, quarter, year_quarter", ""),
        ("month, month_name, year_month", ""), ("week_of_year", ""),
        ("day_of_month, day_of_week, day_name", ""), ("is_weekend", ""),
        ("is_month_start, is_month_end", ""),
    ], "#e5e7eb")
    dp = table_box(ax, 8.4, 7.9, 3.0, "dim_products", [
        ("product_id", "PK"), ("product_code", "NK"), ("product_name, brand, color", ""),
        ("category_key, category", ""), ("subcategory_key, subcategory", ""),
        ("unit_price_usd, unit_cost_usd", ""), ("unit_margin_usd, margin_pct", ""),
        ("price_tier", ""), ("is_deleted, _source_system", ""),
    ], "#e5e7eb")
    dc = table_box(ax, 0.1, 4.75, 3.0, "dim_customers", [
        ("customer_id", "PK"), ("customer_code", "NK"), ("name, gender, birthday", "PII"),
        ("age, age_group", ""), ("city, state_code, state", ""), ("zip_code", "PII"),
        ("country, continent", ""), ("is_deleted, _source_system", ""),
    ], "#e5e7eb")
    ds = table_box(ax, 8.4, 4.75, 3.0, "dim_stores", [
        ("store_id", "PK"), ("store_code (0 = Online)", "NK"), ("store_name, store_type", ""),
        ("is_online", ""), ("country, state", ""), ("square_meters, store_size_tier", ""),
        ("open_date, store_age_years", ""), ("is_default_open_date", ""),
        ("is_deleted, _source_system", ""),
    ], "#e5e7eb")
    ag = table_box(ax, 0.1, 2.25, 3.0, "agg_customer_segment", [
        ("customer_id", "PK, FK"), ("total_orders", ""), ("lifetime_revenue_usd", ""),
        ("first_order_date, last_order_date", ""), ("customer_segment", ""),
        ("_source_system", ""),
    ], "#fde68a")

    def link(p, q):
        ax.plot([p[0], q[0]], [p[1], q[1]], color=INK, lw=1.0)

    # fact (N) -> dim (1): từ cạnh bảng fact tới cạnh bảng dim
    link((4.15, 7.1), (3.1, 7.1))        # dim_date (order_date_key, delivery_date_key)
    link((7.35, 6.2), (8.4, 6.2))        # dim_products
    link((4.15, 6.5), (3.1, 4.0))        # dim_customers
    link((7.35, 5.7), (8.4, 4.2))        # dim_stores
    link((2.6, 2.25), (2.6, 2.555))      # agg 1-1 dim_customers
    ax.text(3.15, 6.98, "order_date_key\ndelivery_date_key", fontsize=6.8, color="#6b7280", va="top")
    ax.text(2.7, 2.33, "1 - 1", fontsize=7.5, color="#6b7280")
    ax.text(4.15, 2.0, "PK khóa chính · FK khóa ngoại · NK khóa nghiệp vụ · DD chiều suy biến\n"
            "PART cột phân vùng months(order_date) · M chỉ tiêu · PII dữ liệu cá nhân\n"
            "Quan hệ fact_sales - bảng chiều: nhiều - một",
            fontsize=7.5, color=INK, va="top")
    save(fig, "hinh-4-5-gold-erd.png")


def fig_arch():
    """Hình 2.1 – kiến trúc tổng thể."""
    fig, ax = canvas(12.2, 6.4)
    # Nguồn
    box(ax, 0.15, 4.55, 2.15, 1.45, "Nguồn dữ liệu\nOracle XE 21c\nCSV theo ngày", C_SRC, fs=8.5, bold=True)
    # Điều phối
    box(ax, 0.15, 2.45, 2.15, 1.55, "Điều phối\nApache Airflow\nscheduler + web\nMailpit (SMTP)", "#ede9fe", fs=8.5, bold=True)
    # Xử lý
    box(ax, 2.85, 3.35, 2.4, 2.05, "Xử lý\nApache Spark\nstandalone\ndriver trong Airflow\n1 master + 1 worker", C_STEP, fs=8.5, bold=True)
    # Catalog + store
    box(ax, 5.8, 4.55, 2.55, 1.45, "Metadata\nIceberg REST Catalog\nPostgreSQL", C_AUD, fs=8.5, bold=True)
    box(ax, 5.8, 2.45, 2.55, 1.7, "Lưu trữ\nMinIO\nbucket lakehouse\nParquet + metadata\nIceberg v2", C_OUT, fs=8.5, bold=True)
    # Query
    box(ax, 8.95, 4.35, 2.95, 1.65, "Truy vấn\nTrino (HTTPS)\ncatalog iceberg\n(+ oracle chỉ đọc)", C_STEP, fs=8.5, bold=True)
    box(ax, 8.95, 2.45, 2.95, 1.5, "Khai thác\nSuperset SQL Lab\ntài khoản chỉ đọc", "#fce7f3", fs=8.5, bold=True)
    # Namespace
    box(ax, 2.85, 0.25, 8.95, 1.55,
        "Catalog chung (Spark: lakehouse · Trino: iceberg)\n"
        "Namespace: bronze  ·  silver  ·  gold  ·  quarantine  ·  audit",
        "#f3f4f6", fs=9, bold=True)
    arrow(ax, (2.3, 5.1), (2.85, 4.6), "JDBC / file")
    arrow(ax, (2.3, 3.3), (2.85, 4.0), "spark-submit")
    arrow(ax, (5.25, 4.5), (5.8, 5.1), "commit")
    arrow(ax, (5.25, 3.8), (5.8, 3.4), "ghi Parquet")
    arrow(ax, (8.35, 5.2), (8.95, 5.2), "metadata")
    arrow(ax, (8.35, 3.3), (8.95, 4.5), "đọc tệp")
    arrow(ax, (10.4, 4.35), (10.4, 3.95))
    arrow(ax, (7.05, 2.45), (7.05, 1.8))
    ax.text(0.2, 0.55, "19 dịch vụ Docker Compose · không dbt / Polaris / PyIceberg",
            fontsize=8, color=INK, style="italic")
    save(fig, "hinh-2-1-kien-truc.png")


def fig_e2e():
    """Hình 2.2 – luồng Medallion end-to-end."""
    fig, ax = canvas(12.2, 5.2)
    box(ax, 0.15, 3.35, 1.7, 1.2, "Oracle\n+ CSV", C_SRC, fs=9, bold=True)
    box(ax, 2.3, 3.35, 2.0, 1.2, "Bronze\n4 bảng thô\nappend + metadata", C_STEP, fs=8.5, bold=True)
    box(ax, 4.8, 3.35, 2.15, 1.2, "Silver\nSCD2 danh mục\nSCD1 sales", C_STEP, fs=8.5, bold=True)
    box(ax, 7.4, 3.35, 2.15, 1.2, "Gold\nstar schema\n+ phân khúc", C_OUT, fs=8.5, bold=True)
    box(ax, 10.0, 3.55, 1.95, 0.85, "Trino", C_STEP, fs=9, bold=True)
    box(ax, 10.0, 2.35, 1.95, 0.85, "SQL Lab", "#fce7f3", fs=9, bold=True)
    box(ax, 4.8, 1.55, 2.15, 1.05, "Quarantine\nsilver_rejects", C_BAD, fs=8.5, bold=True)
    box(ax, 7.4, 1.55, 2.15, 1.05, "Audit\netl_run_log\ndq_check_results", C_AUD, fs=8, bold=True)
    box(ax, 0.15, 0.25, 11.8, 0.85,
        "Airflow full_pipeline_DAG: bronze  →  silver  →  gold   ·   mốc nạp lấy từ bảng đích",
        "#ede9fe", fs=8.5, bold=True)
    arrow(ax, (1.85, 3.95), (2.3, 3.95))
    arrow(ax, (4.3, 3.95), (4.8, 3.95))
    arrow(ax, (6.95, 3.95), (7.4, 3.95))
    arrow(ax, (9.55, 3.95), (10.0, 3.95))
    arrow(ax, (10.95, 3.55), (10.95, 3.2))
    arrow(ax, (5.85, 3.35), (5.85, 2.6), "dòng lỗi")
    arrow(ax, (8.45, 3.35), (8.45, 2.6), "nhật ký", loff=(0.45, 0))
    save(fig, "hinh-2-2-luong-e2e.png")


fig_arch()
fig_e2e()
fig_bronze()
fig_silver()
fig_erd()
print("ok")

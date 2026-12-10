"""Sinh 3 bộ dữ liệu thử pipeline (chuẩn bị ngày 10/12/2026). Chỉ ghi file, KHÔNG đụng Oracle / lakehouse.

Cách chạy (từ thư mục gốc repo, không cần Docker):
    python infrastructure/testdata/bo-thu-1210/sinh_du_lieu.py

Kết quả nằm trong infrastructure/testdata/bo-thu-1210/ket-qua/:
    bo1-day-du/        Bộ 1: dữ liệu sạch, kiểm tra tính đầy đủ     CSV ngày 2026-12-10, Oracle updated_at ngày 10/12
    bo2-quy-tac-dq/    Bộ 2: dòng vi phạm từng luật DQ, đủ nhiều để  CSV ngày 2026-12-11, Oracle updated_at ngày 11/12
                       cảnh báo 1 (tỉ lệ dòng lỗi) kêu
    bo3-loi-pipeline/  Bộ 3: file CSV sales thiếu cột quantity       CSV ngày 2026-12-12
    Mỗi bộ có:
        csv/<bảng>/<ngày>.csv   chép vào data/<bảng>/ trước khi chạy pipeline
        oracle.sql              chạy bằng sqlplus (bộ 1, 2)
        ky-vong.md              số dòng kỳ vọng ở từng tầng, để đối chiếu bằng SQL trên Trino

Cách nạp, thứ tự chạy và cách dọn: xem README.md cùng thư mục.

Các bước:
    1. Đọc dòng mẫu từ data/ (tên, địa chỉ khách hàng; hãng, nhóm hàng sản phẩm) để dữ liệu trông thật
    2. Sinh bộ 1
    3. Sinh bộ 2
    4. Sinh bộ 3
    5. Ghi file

Hạt giống ngẫu nhiên cố định (SEED): chạy lại ra đúng các file như cũ.

Dải mã dành riêng cho bộ thử (không trùng dữ liệu có sẵn, không trùng mã TEST >= 9.000.000 / 900.000):
                 CSV                       Oracle
    customers    8.100.001 - 8.100.253     8.200.001 - 8.200.252
    products     810.001 - 810.035         820.001 - 820.027
    stores       8.101 - 8.111             8.201 - 8.209
    sales (đơn)  81.000.001 - 81.200.xxx   82.000.001 - 82.100.xxx
"""

import csv
import random
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
DATA = HERE.parents[2] / "data"
OUT = HERE / "ket-qua"
SEED = 20261210

# Cột của file CSV nguồn (giống hệt file có sẵn trong data/). Oracle có thêm cột is_deleted.
COLUMNS = {
    "customers": ["customer_key", "gender", "name", "city", "state_code", "state", "zip_code", "country",
                  "continent", "birthday", "updated_at"],
    "products": ["product_key", "product_name", "brand", "color", "unit_cost_usd", "unit_price_usd",
                 "subcategory_key", "subcategory", "category_key", "category", "updated_at"],
    "stores": ["store_key", "country", "state", "square_meters", "open_date", "updated_at"],
    "sales": ["order_number", "line_item", "order_date", "delivery_date", "customer_key", "store_key",
              "product_key", "quantity", "updated_at"],
}
ADDRESS = ["city", "state_code", "state", "zip_code", "country", "continent"]

# Kiểu cột phía Oracle, để viết giá trị SQL đúng dạng
DATE_COLUMNS = {"birthday", "open_date", "order_date", "delivery_date"}
STRING_COLUMNS = {"order_number", "gender", "name", "city", "state_code", "state", "zip_code", "country",
                  "continent", "product_name", "brand", "color", "subcategory", "category"}

ONLINE_STORE = 0
FIRST_ORDER_DAY = date(2026, 12, 1)  # đơn hàng đặt trong 01/12 - 09/12
LAST_ORDER_DAY = date(2026, 12, 9)
ROWS_PER_INSERT = 200                 # số dòng mỗi câu INSERT ALL trong file SQL


# =====================================================================
# Một bộ dữ liệu = các file CSV + file SQL Oracle + bảng số kỳ vọng
# =====================================================================

@dataclass
class TestSet:
    folder: str                                             # vd "bo1-day-du"
    file_date: str                                          # tên file CSV, vd "2026-12-10"
    csv: dict[str, list[dict]] = field(default_factory=dict)   # {bảng: các dòng}
    oracle_sql: str | None = None
    expected: str = ""                                      # nội dung ky-vong.md


# =====================================================================
# Bước 1: dòng mẫu từ data/
# =====================================================================

def _read_csv(path: Path) -> list[dict]:
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def _is_clean(row: dict) -> bool:
    """Mọi ô có giá trị, chỉ ký tự ASCII, không có '&' (sqlplus hiểu & là biến thay thế)."""
    return all(v and v.strip() == v and v.isascii() and "&" not in v for v in row.values())


def load_templates() -> tuple[list[dict], list[dict]]:
    """Dòng mẫu sạch: (khách hàng, sản phẩm). Chỉ lấy dòng chắc chắn qua mọi luật DQ.

    Khách: mã bưu chính chỉ gồm chữ số, vì cột zip_code bên Oracle có thể là kiểu số.
    Sản phẩm: giá vốn >= 1, giá bán >= 1 và giá vốn <= giá bán, để sinh giá mới / tăng giá luôn hợp lệ và luôn đổi.
    """
    customers = [r for r in _read_csv(DATA / "customers" / "2026-11-23.csv")
                 if _is_clean(r) and r["zip_code"].isdigit()]
    products = [r for r in _read_csv(DATA / "products" / "2026-11-23.csv")
                if _is_clean(r) and 1 <= float(r["unit_cost_usd"]) <= float(r["unit_price_usd"])]
    return customers, products


# =====================================================================
# Hàm sinh từng loại dòng (dùng chung cho cả 3 bộ)
# =====================================================================

def moment(rng: random.Random, day: date) -> datetime:
    """Thời điểm ngẫu nhiên trong khoảng 00:00 - 05:59 của ngày `day` (giá trị updated_at)."""
    return datetime.combine(day, time()) + timedelta(seconds=rng.randrange(6 * 3600))


def address(template: dict) -> dict:
    return {c: template[c] for c in ADDRESS}


def new_customers(rng, templates, keys, day) -> list[dict]:
    """Khách mới: tên / giới tính / ngày sinh của 1 khách mẫu, địa chỉ của 1 khách mẫu khác."""
    rows = []
    for key in keys:
        person, home = rng.choice(templates), rng.choice(templates)
        rows.append({"customer_key": key, "gender": person["gender"], "name": person["name"], **address(home),
                     "birthday": date.fromisoformat(person["birthday"]), "updated_at": moment(rng, day)})
    return rows


def moved_customers(rng, templates, count, day) -> list[dict]:
    """Khách CSV có sẵn chuyển nhà: cùng mã, địa chỉ mới (khác thành phố), updated_at mới -> SCD2 sinh 1 phiên bản."""
    rows = []
    for old in rng.sample(templates, count):
        home = rng.choice([t for t in templates if t["city"] != old["city"]])
        rows.append({"customer_key": int(old["customer_key"]), "gender": old["gender"], "name": old["name"],
                     **address(home), "birthday": date.fromisoformat(old["birthday"]),
                     "updated_at": moment(rng, day)})
    return rows


def new_products(rng, templates, keys, day) -> list[dict]:
    """Sản phẩm mới theo hãng / nhóm hàng của 1 sản phẩm mẫu; giá vốn quanh giá mẫu, lời 20-100%."""
    rows = []
    for key in keys:
        model, paint = rng.choice(templates), rng.choice(templates)
        cost = round(float(model["unit_cost_usd"]) * rng.uniform(0.9, 1.1), 2)
        price = round(cost * rng.uniform(1.2, 2.0), 2)
        rows.append({"product_key": key,
                     "product_name": f"{model['brand']} {model['subcategory']} {paint['color']} M{key}",
                     "brand": model["brand"], "color": paint["color"],
                     "unit_cost_usd": cost, "unit_price_usd": price,
                     "subcategory_key": int(model["subcategory_key"]), "subcategory": model["subcategory"],
                     "category_key": int(model["category_key"]), "category": model["category"],
                     "updated_at": moment(rng, day)})
    return rows


def repriced_products(rng, templates, count, day) -> list[dict]:
    """Sản phẩm CSV có sẵn tăng giá bán 10% (giá vốn giữ nguyên) -> SCD2 sinh 1 phiên bản."""
    rows = []
    for old in rng.sample(templates, count):
        rows.append({"product_key": int(old["product_key"]), "product_name": old["product_name"],
                     "brand": old["brand"], "color": old["color"],
                     "unit_cost_usd": float(old["unit_cost_usd"]),
                     "unit_price_usd": round(float(old["unit_price_usd"]) * 1.10, 2),
                     "subcategory_key": int(old["subcategory_key"]), "subcategory": old["subcategory"],
                     "category_key": int(old["category_key"]), "category": old["category"],
                     "updated_at": moment(rng, day)})
    return rows


def new_stores(rng, templates, keys, day) -> list[dict]:
    """Cửa hàng mới (tại chỗ, không phải Online): quốc gia / bang lấy từ địa chỉ khách mẫu."""
    rows = []
    for key in keys:
        home = rng.choice(templates)
        rows.append({"store_key": key, "country": home["country"], "state": home["state"],
                     "square_meters": rng.randrange(300, 2500),
                     "open_date": date(2026, 6, 1) + timedelta(days=rng.randrange(180)),
                     "updated_at": moment(rng, day)})
    return rows


def new_sales(rng, first_order, line_count, customer_keys, store_keys, product_keys, day) -> list[dict]:
    """Đúng `line_count` dòng hàng, mỗi đơn 1-5 dòng, mã đơn tăng dần từ first_order.

    - 20% đơn là Online (store 0): có delivery_date = ngày đặt + 1..7 ngày nếu ngày đó <= 09/12,
      sau 09/12 thì để trống (đang giao -> Silver ghi PENDING). Đơn tại cửa hàng không có delivery_date.
    - Các dòng của 1 đơn dùng sản phẩm khác nhau, cùng khách, cùng cửa hàng, cùng updated_at.
    """
    rows, order = [], first_order
    while len(rows) < line_count:
        online = rng.random() < 0.2
        order_date = FIRST_ORDER_DAY + timedelta(days=rng.randrange((LAST_ORDER_DAY - FIRST_ORDER_DAY).days + 1))
        delivery = order_date + timedelta(days=rng.randint(1, 7)) if online else None
        if delivery and delivery > LAST_ORDER_DAY:
            delivery = None
        customer, updated = rng.choice(customer_keys), moment(rng, day)
        store = ONLINE_STORE if online else rng.choice(store_keys)

        lines = min(rng.randint(1, 5), line_count - len(rows))
        for line, product in enumerate(rng.sample(product_keys, lines), start=1):
            rows.append({"order_number": str(order), "line_item": line, "order_date": order_date,
                         "delivery_date": delivery, "customer_key": customer, "store_key": store,
                         "product_key": product, "quantity": rng.randint(1, 9), "updated_at": updated})
        order += 1
    return rows


@dataclass(frozen=True)
class Fault:
    """Một ca dòng hỏng trong sales: `count` dòng được sửa bằng `apply`.
    code = mã lỗi kỳ vọng trong quarantine; None = ca LỌT (pipeline chưa có luật chặn, dòng vẫn vào Silver)."""
    code: str | None
    description: str
    count: int
    apply: callable


def break_sales(rng, rows, faults: list[Fault], instore_keys) -> set[int]:
    """Sửa ngẫu nhiên các dòng sales theo danh sách ca hỏng. Trả về vị trí các dòng sẽ vào quarantine.

    Dòng bị sửa luôn chuyển thành đơn tại cửa hàng (store tốt, không delivery_date) để mỗi dòng
    chỉ vi phạm đúng 1 luật -> đếm quarantine theo mã lỗi ra đúng số của từng ca.
    """
    picked = iter(rng.sample(range(len(rows)), sum(f.count for f in faults)))
    rejected = set()
    for fault in faults:
        for _ in range(fault.count):
            i = next(picked)
            rows[i].update(store_key=rng.choice(instore_keys), delivery_date=None)
            fault.apply(rows[i])  # chạy sau, nên ca "store không hợp lệ" đè được store vừa gán
            if fault.code:
                rejected.add(i)
    return rejected


def set_value(**values):
    """Tạo hàm sửa dòng cho Fault, vd set_value(quantity=0)."""
    return lambda row: row.update(values)


# =====================================================================
# Viết file SQL cho Oracle
# =====================================================================

def sql_value(column: str, value) -> str:
    if value is None:
        return "NULL"
    if column in DATE_COLUMNS:
        return f"DATE '{value.isoformat()}'"
    if column == "updated_at":
        return f"TIMESTAMP '{value:%Y-%m-%d %H:%M:%S}'"
    if column in STRING_COLUMNS:
        return "'" + str(value).replace("'", "''") + "'"
    return str(value)


def sql_insert(table: str, rows: list[dict]) -> str:
    """Các câu INSERT ALL, mỗi câu ROWS_PER_INSERT dòng. Mọi dòng is_deleted = 0."""
    columns = COLUMNS[table] + ["is_deleted"]
    column_list = ", ".join(f'"{c}"' for c in columns)
    statements = []
    for start in range(0, len(rows), ROWS_PER_INSERT):
        lines = ["INSERT ALL"]
        for row in rows[start:start + ROWS_PER_INSERT]:
            values = ", ".join(sql_value(c, {**row, "is_deleted": 0}[c]) for c in columns)
            lines.append(f"  INTO {table.upper()} ({column_list}) VALUES ({values})")
        lines.append("SELECT 1 FROM dual;")
        statements.append("\n".join(lines))
    return f"-- {table.upper()}: {len(rows)} dòng mới\n" + "\n".join(statements) + "\n"


SQL_HEADER = """WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
SET DEFINE OFF
SET SERVEROUTPUT ON SIZE UNLIMITED
SET FEEDBACK OFF
SET LINESIZE 200

ALTER SESSION SET CONTAINER = XEPDB1;
ALTER SESSION SET CURRENT_SCHEMA = LAKEHOUSE;
"""


def sql_check_counts(day: date, expected: dict[str, int]) -> str:
    """Khối PL/SQL đếm số dòng có updated_at trong ngày `day` của từng bảng; lệch kỳ vọng -> báo lỗi
    -> WHENEVER SQLERROR làm ROLLBACK toàn bộ phần ghi, Oracle trở về như trước khi chạy file."""
    next_day = day + timedelta(days=1)
    calls = "\n".join(f"    kiem_tra('{t.upper()}', {n});" for t, n in expected.items())
    return f"""DECLARE
    PROCEDURE kiem_tra(p_bang VARCHAR2, p_ky_vong NUMBER) IS
        v_n NUMBER;
    BEGIN
        EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM ' || p_bang
            || ' WHERE "updated_at" >= TIMESTAMP ''{day} 00:00:00'' AND "updated_at" < TIMESTAMP ''{next_day} 00:00:00'''
            INTO v_n;
        IF v_n <> p_ky_vong THEN
            RAISE_APPLICATION_ERROR(-20003, p_bang || ': ' || v_n || ' dong, ky vong ' || p_ky_vong || ' -> huy toan bo');
        END IF;
        DBMS_OUTPUT.PUT_LINE(RPAD(p_bang, 10) || ': ' || v_n || ' dong co updated_at ngay {day} (dung ky vong)');
    END;
BEGIN
{calls}
END;
/
"""


# =====================================================================
# Bảng số kỳ vọng (ky-vong.md)
# =====================================================================

def fmt(n: int) -> str:
    """1234567 -> '1.234.567' (cách viết số của báo cáo)."""
    return f"{n:,}".replace(",", ".")


def md_table(header: list[str], rows: list[list]) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(fmt(c) if isinstance(c, int) else str(c) for c in row) + " |" for row in rows]
    return "\n".join(lines) + "\n"


def quantity_sum(rows: list[dict], skip: set[int] = frozenset()) -> int:
    return sum(int(r["quantity"]) for i, r in enumerate(rows) if i not in skip)


# =====================================================================
# Bước 2: Bộ 1 - dữ liệu sạch, kiểm tra tính đầy đủ
# =====================================================================

BO1_DAY = date(2026, 12, 10)
BO1_CSV = {"customers": range(8_100_001, 8_100_201), "products": range(810_001, 810_021),
           "stores": range(8_101, 8_106), "first_order": 81_000_001}
BO1_ORA = {"customers": range(8_200_001, 8_200_201), "products": range(820_001, 820_021),
           "stores": range(8_201, 8_206), "first_order": 82_000_001}
BO1_SALES_LINES = 10_000      # mỗi nguồn
BO1_CSV_DUPLICATES = 50       # dòng sales CSV lặp mã (bản sau mới hơn)
BO1_CSV_MOVED, BO1_CSV_REPRICED = 30, 10
BO1_ORA_MOVED, BO1_ORA_DELETED, BO1_ORA_REPRICED = 20, 5, 10
BO1_ORA_STORES_RESIZED, BO1_ORA_SALES_UPDATED = 2, 100


def build_bo1(rng, cust_templates, prod_templates) -> TestSet:
    bo = TestSet("bo1-day-du", BO1_DAY.isoformat())

    # --- CSV: master mới + master có sẵn bị đổi, rồi sales trỏ tới đúng các master đó ---
    customers = new_customers(rng, cust_templates, BO1_CSV["customers"], BO1_DAY)
    moved = moved_customers(rng, cust_templates, BO1_CSV_MOVED, BO1_DAY)
    products = new_products(rng, prod_templates, BO1_CSV["products"], BO1_DAY)
    repriced = repriced_products(rng, prod_templates, BO1_CSV_REPRICED, BO1_DAY)
    stores = new_stores(rng, cust_templates, BO1_CSV["stores"], BO1_DAY)
    sales = new_sales(rng, BO1_CSV["first_order"], BO1_SALES_LINES,
                      customer_keys=[r["customer_key"] for r in customers + moved],
                      store_keys=list(BO1_CSV["stores"]),
                      product_keys=[r["product_key"] for r in products + repriced], day=BO1_DAY)

    # 50 dòng gửi 2 lần: bản sau đổi quantity và updated_at muộn hơn 1 giờ -> Silver chỉ giữ bản sau
    duplicates = []
    for row in rng.sample(sales, BO1_CSV_DUPLICATES):
        duplicates.append({**row, "quantity": row["quantity"] % 9 + 1,
                           "updated_at": row["updated_at"] + timedelta(hours=1)})
    kept_duplicates = {(d["order_number"], d["line_item"]): d["quantity"] for d in duplicates}
    csv_silver_qty = sum(kept_duplicates.get((r["order_number"], r["line_item"]), r["quantity"]) for r in sales)
    csv_bronze_qty = quantity_sum(sales) + quantity_sum(duplicates)

    bo.csv = {"customers": customers + moved, "products": products + repriced,
              "stores": stores, "sales": sales + duplicates}

    # --- Oracle: dòng mới sinh ở đây; dòng có sẵn bị đổi thì chọn ngay trong Oracle (xem bo1_oracle_sql) ---
    ora_customers = new_customers(rng, cust_templates, BO1_ORA["customers"], BO1_DAY)
    ora_products = new_products(rng, prod_templates, BO1_ORA["products"], BO1_DAY)
    ora_stores = new_stores(rng, cust_templates, BO1_ORA["stores"], BO1_DAY)
    ora_sales = new_sales(rng, BO1_ORA["first_order"], BO1_SALES_LINES,
                          customer_keys=list(BO1_ORA["customers"]), store_keys=list(BO1_ORA["stores"]),
                          product_keys=list(BO1_ORA["products"]), day=BO1_DAY)
    # Địa chỉ cho khách Oracle chuyển nhà: 1 địa chỉ mẫu cho mỗi thành phố (dữ liệu nguồn chỉ có vài thành phố);
    # trong SQL mỗi khách được gán 1 địa chỉ ở thành phố KHÁC thành phố hiện tại
    by_city = {t["city"]: t for t in cust_templates}
    new_homes = [address(by_city[c]) for c in sorted(by_city)]
    bo.oracle_sql = bo1_oracle_sql(ora_customers, ora_products, ora_stores, ora_sales, new_homes)

    ora_new_qty = quantity_sum(ora_sales)
    bo.expected = bo1_expected(sales, duplicates, csv_bronze_qty, csv_silver_qty, ora_sales, ora_new_qty)
    return bo


def bo1_oracle_sql(customers, products, stores, sales, new_homes) -> str:
    homes = "\n        UNION ALL ".join(
        f"SELECT {i} AS rn, " + ", ".join(f"{sql_value(c, h[c])} AS {c}" for c in ADDRESS) + " FROM dual"
        for i, h in enumerate(new_homes, start=1))
    customer_cols = ", ".join(f'"{c}"' for c in COLUMNS["customers"] + ["is_deleted"])
    product_cols = ", ".join(f'"{c}"' for c in COLUMNS["products"] + ["is_deleted"])
    check = sql_check_counts(BO1_DAY, {
        "customers": len(customers) + BO1_ORA_MOVED + BO1_ORA_DELETED,
        "products": len(products) + BO1_ORA_REPRICED,
        "stores": len(stores) + BO1_ORA_STORES_RESIZED,
        "sales": len(sales) + BO1_ORA_SALES_UPDATED,
    })

    return f"""-- =====================================================================
-- BỘ 1 (DỮ LIỆU SẠCH) - PHẦN ORACLE. File sinh bởi sinh_du_lieu.py, đừng sửa tay.
-- =====================================================================
-- Mọi dòng thêm / sửa có updated_at trong ngày 2026-12-10 (00:00 - 05:59).
-- Cách chạy (Git Bash, từ thư mục gốc repo):
--   MSYS_NO_PATHCONV=1 docker exec -i oracle-db sqlplus -s "/ as sysdba" < infrastructure/testdata/bo-thu-1210/ket-qua/bo1-day-du/oracle.sql
-- Dọn: infrastructure/testdata/bo-thu-1210/99-don-dep.sql
--
--   Phần A  kiểm tra trước khi ghi (chưa ghi bộ 1, nguồn chưa có dòng nào từ ngày 10/12)
--   Phần B  chọn dòng có sẵn sẽ bị đổi, lưu bản gốc vào các bảng BT1210_* (99-don-dep.sql dùng để khôi phục)
--   Phần C  ghi: dòng mới + dòng có sẵn bị đổi
--   Phần D  đếm lại số dòng theo ngày, lệch kỳ vọng thì ROLLBACK hết; đúng thì COMMIT
-- =====================================================================
{SQL_HEADER}
-- =====================================================================
-- PHẦN A. KIỂM TRA TRƯỚC KHI GHI
-- =====================================================================
DECLARE
    v_n   NUMBER;
    v_max TIMESTAMP;
BEGIN
    SELECT COUNT(*) INTO v_n FROM SALES WHERE "order_number" = '{BO1_ORA["first_order"]}';
    IF v_n > 0 THEN
        RAISE_APPLICATION_ERROR(-20001, 'Bo 1 da ghi roi (co don {BO1_ORA["first_order"]}). Muon ghi lai: chay 99-don-dep.sql truoc.');
    END IF;
    -- Mốc Bronze của Oracle = max(updated_at) đã nạp. Dòng thử phải mới hơn mọi dòng đang có thì lần chạy sau mới nhận.
    SELECT GREATEST((SELECT MAX("updated_at") FROM CUSTOMERS), (SELECT MAX("updated_at") FROM PRODUCTS),
                    (SELECT MAX("updated_at") FROM STORES),    (SELECT MAX("updated_at") FROM SALES))
    INTO v_max FROM dual;
    IF v_max >= TIMESTAMP '2026-12-10 00:00:00' THEN
        RAISE_APPLICATION_ERROR(-20002, 'Nguon da co dong updated_at >= 2026-12-10 (' || TO_CHAR(v_max) || ').');
    END IF;
    -- Bảng BT1210_* còn sót từ lần chạy lỗi trước (Oracle chưa có dòng bộ 1 nên an toàn để xoá)
    FOR t IN (SELECT table_name FROM all_tables
              WHERE owner = 'LAKEHOUSE' AND table_name LIKE 'BT1210\\_%' ESCAPE '\\') LOOP
        EXECUTE IMMEDIATE 'DROP TABLE LAKEHOUSE.' || t.table_name || ' PURGE';
    END LOOP;
END;
/

-- =====================================================================
-- PHẦN B. CHỌN DÒNG CÓ SẴN SẼ BỊ ĐỔI (thứ tự cố định theo ORA_HASH, chạy lại chọn đúng các dòng đó)
-- =====================================================================
-- B1. 25 khách: phiên bản mới nhất, chưa xoá, có tên
--     rn 1..{BO1_ORA_MOVED} chuyển nhà, rn {BO1_ORA_MOVED + 1}..{BO1_ORA_MOVED + BO1_ORA_DELETED} xoá mềm
CREATE TABLE BT1210_KHACH_CHON AS
SELECT * FROM (
    SELECT {", ".join(f'x."{c}"' for c in COLUMNS["customers"] if c != "updated_at")}, x."updated_at" AS updated_at_goc,
           ROW_NUMBER() OVER (ORDER BY ORA_HASH(x."customer_key", 4294967295, 1210)) AS rn
    FROM (SELECT c.*, ROW_NUMBER() OVER (PARTITION BY "customer_key" ORDER BY "updated_at" DESC) AS v
          FROM CUSTOMERS c WHERE "customer_key" < 8000000) x
    WHERE x.v = 1 AND x."is_deleted" = 0 AND TRIM(x."name") IS NOT NULL
)
WHERE rn <= {BO1_ORA_MOVED + BO1_ORA_DELETED};

-- B2. 10 sản phẩm hợp lệ (qua mọi luật DQ), giá >= 1 để tăng 10% chắc chắn đổi giá
CREATE TABLE BT1210_SP_CHON AS
SELECT * FROM (
    SELECT {", ".join(f'x."{c}"' for c in COLUMNS["products"] if c != "updated_at")},
           ROW_NUMBER() OVER (ORDER BY ORA_HASH(x."product_key", 4294967295, 1210)) AS rn
    FROM (SELECT p.*, ROW_NUMBER() OVER (PARTITION BY "product_key" ORDER BY "updated_at" DESC) AS v
          FROM PRODUCTS p WHERE "product_key" < 800000) x
    WHERE x.v = 1 AND x."is_deleted" = 0 AND x."unit_cost_usd" >= 0 AND x."unit_price_usd" >= 1
      AND x."unit_cost_usd" <= x."unit_price_usd" AND TRIM(x."product_name") IS NOT NULL
      AND x."subcategory_key" IS NOT NULL AND x."subcategory" IS NOT NULL
      AND x."category_key" IS NOT NULL AND x."category" IS NOT NULL
)
WHERE rn <= {BO1_ORA_REPRICED};

-- B3. 2 cửa hàng tại chỗ hợp lệ (STORES có PK store_key nên đổi = UPDATE tại chỗ; lưu bản gốc để khôi phục)
CREATE TABLE BT1210_CH_GOC AS
SELECT * FROM (
    SELECT s.* FROM STORES s
    WHERE "store_key" BETWEEN 1 AND 899999 AND "is_deleted" = 0 AND "square_meters" > 0
      AND "country" IS NOT NULL AND "state" IS NOT NULL
    ORDER BY ORA_HASH("store_key", 4294967295, 1210)
)
WHERE ROWNUM <= {BO1_ORA_STORES_RESIZED};

-- B4. 100 dòng sales cũ (đơn số < 7.000.000 = dữ liệu gốc đã qua Silver), lưu bản gốc để khôi phục
CREATE TABLE BT1210_BAN_GOC AS
SELECT * FROM (
    SELECT s.* FROM SALES s
    -- CASE: Oracle không hứa chạy REGEXP_LIKE trước TO_NUMBER; đơn 'TEST-...' mà bị TO_NUMBER trước sẽ lỗi ORA-01722
    WHERE CASE WHEN REGEXP_LIKE("order_number", '^[0-9]+$') THEN TO_NUMBER("order_number") END < 7000000
      AND "is_deleted" = 0 AND "quantity" BETWEEN 1 AND 8
      AND "customer_key" IS NOT NULL AND "store_key" IS NOT NULL AND "product_key" IS NOT NULL
    ORDER BY ORA_HASH("order_number" || '-' || "line_item", 4294967295, 1210)
)
WHERE ROWNUM <= {BO1_ORA_SALES_UPDATED};

-- =====================================================================
-- PHẦN C. GHI (1 giao dịch: lỗi ở bất kỳ câu nào -> ROLLBACK hết)
-- =====================================================================
-- C1. Dòng mới
{sql_insert("customers", customers)}
{sql_insert("products", products)}
{sql_insert("stores", stores)}
{sql_insert("sales", sales)}
-- C2. {BO1_ORA_MOVED} khách chuyển nhà: thêm phiên bản mới (PK = customer_key + updated_at).
--     Mỗi khách lấy 1 địa chỉ ở thành phố khác thành phố hiện tại (chon = 1), nên chắc chắn sinh phiên bản SCD2.
INSERT INTO CUSTOMERS ({customer_cols})
SELECT ma, gioi_tinh, ten, city, state_code, state, zip_code, country, continent, ngay_sinh, cap_nhat, 0
FROM (
    SELECT k."customer_key" AS ma, k."gender" AS gioi_tinh, k."name" AS ten,
           d.city, d.state_code, d.state, d.zip_code, d.country, d.continent, k."birthday" AS ngay_sinh,
           TIMESTAMP '2026-12-10 03:00:00' + NUMTODSINTERVAL(k.rn, 'MINUTE') AS cap_nhat,
           ROW_NUMBER() OVER (PARTITION BY k.rn ORDER BY MOD(d.rn + k.rn, {len(new_homes)})) AS chon
    FROM BT1210_KHACH_CHON k
    JOIN (
        {homes}
    ) d ON d.city <> NVL(k."city", '-')
    WHERE k.rn <= {BO1_ORA_MOVED}
)
WHERE chon = 1;

-- C3. {BO1_ORA_DELETED} khách bị xoá mềm: phiên bản mới y hệt, is_deleted = 1
INSERT INTO CUSTOMERS ({customer_cols})
SELECT {", ".join(f'k."{c}"' for c in COLUMNS["customers"] if c != "updated_at")},
       TIMESTAMP '2026-12-10 04:00:00' + NUMTODSINTERVAL(k.rn, 'MINUTE'), 1
FROM BT1210_KHACH_CHON k WHERE k.rn > {BO1_ORA_MOVED};

-- C4. {BO1_ORA_REPRICED} sản phẩm tăng giá bán 10%: phiên bản mới (PK = product_key + updated_at)
INSERT INTO PRODUCTS ({product_cols})
SELECT p."product_key", p."product_name", p."brand", p."color", p."unit_cost_usd", ROUND(p."unit_price_usd" * 1.1, 2),
       p."subcategory_key", p."subcategory", p."category_key", p."category",
       TIMESTAMP '2026-12-10 03:30:00' + NUMTODSINTERVAL(p.rn, 'MINUTE'), 0
FROM BT1210_SP_CHON p;

-- C5. {BO1_ORA_STORES_RESIZED} cửa hàng nới thêm 200 m2
UPDATE STORES
SET "square_meters" = "square_meters" + 200, "updated_at" = TIMESTAMP '2026-12-10 04:30:00'
WHERE "store_key" IN (SELECT "store_key" FROM BT1210_CH_GOC);

-- C6. {BO1_ORA_SALES_UPDATED} dòng sales cũ: khách đổi số lượng (+1) -> Silver cập nhật tại chỗ, không thêm dòng
UPDATE SALES
SET "quantity" = "quantity" + 1, "updated_at" = TIMESTAMP '2026-12-10 05:00:00'
WHERE ("order_number", "line_item") IN (SELECT "order_number", "line_item" FROM BT1210_BAN_GOC);

-- =====================================================================
-- PHẦN D. ĐẾM LẠI RỒI COMMIT
-- =====================================================================
{check}
COMMIT;
PROMPT Bo 1 (Oracle): da ghi xong.
EXIT
"""


def bo1_expected(sales, duplicates, csv_bronze_qty, csv_silver_qty, ora_sales, ora_new_qty) -> str:
    csv_orders = len({r["order_number"] for r in sales})
    ora_orders = len({r["order_number"] for r in ora_sales})
    last_csv_order = max(int(r["order_number"]) for r in sales)
    last_ora_order = max(int(r["order_number"]) for r in ora_sales)
    n_cust_csv = len(BO1_CSV["customers"]) + BO1_CSV_MOVED
    n_cust_ora = len(BO1_ORA["customers"]) + BO1_ORA_MOVED + BO1_ORA_DELETED
    n_prod_csv = len(BO1_CSV["products"]) + BO1_CSV_REPRICED
    n_prod_ora = len(BO1_ORA["products"]) + BO1_ORA_REPRICED
    n_store_ora = len(BO1_ORA["stores"]) + BO1_ORA_STORES_RESIZED

    return f"""# Bộ 1: dữ liệu sạch, kiểm tra tính đầy đủ: số kỳ vọng

Chạy **1 lần** `full_pipeline_DAG` sau khi nạp bộ 1. Mọi số dưới đây là **phần tăng thêm** so với trước khi nạp
(ghi lại số dòng mỗi bảng trước khi chạy để trừ).

## 1. Nguồn đã ghi

| Bảng | CSV `data/<bảng>/2026-12-10.csv` | Oracle (`updated_at` ngày 10/12) |
|---|---|---|
| customers | {fmt(n_cust_csv)} dòng: {fmt(len(BO1_CSV['customers']))} khách mới (mã {fmt(BO1_CSV['customers'][0])}–{fmt(BO1_CSV['customers'][-1])}) + {BO1_CSV_MOVED} khách có sẵn chuyển nhà | {fmt(n_cust_ora)} dòng: {fmt(len(BO1_ORA['customers']))} khách mới (mã {fmt(BO1_ORA['customers'][0])}–{fmt(BO1_ORA['customers'][-1])}) + {BO1_ORA_MOVED} chuyển nhà + {BO1_ORA_DELETED} xoá mềm (mã ở bảng `BT1210_KHACH_CHON`) |
| products | {n_prod_csv} dòng: {len(BO1_CSV['products'])} mới ({fmt(BO1_CSV['products'][0])}–{fmt(BO1_CSV['products'][-1])}) + {BO1_CSV_REPRICED} có sẵn tăng giá 10% | {n_prod_ora} dòng: {len(BO1_ORA['products'])} mới ({fmt(BO1_ORA['products'][0])}–{fmt(BO1_ORA['products'][-1])}) + {BO1_ORA_REPRICED} tăng giá 10% (`BT1210_SP_CHON`) |
| stores | {len(BO1_CSV['stores'])} dòng mới ({fmt(BO1_CSV['stores'][0])}–{fmt(BO1_CSV['stores'][-1])}) | {len(BO1_ORA['stores'])} mới ({fmt(BO1_ORA['stores'][0])}–{fmt(BO1_ORA['stores'][-1])}) + {BO1_ORA_STORES_RESIZED} cửa hàng nới +200 m² (UPDATE tại chỗ, `BT1210_CH_GOC`) |
| sales | {fmt(len(sales) + len(duplicates))} dòng = {fmt(len(sales))} dòng hàng mới ({fmt(csv_orders)} đơn, {fmt(BO1_CSV['first_order'])}–{fmt(last_csv_order)}) + {len(duplicates)} dòng gửi lặp mã (bản sau mới hơn 1 giờ, quantity khác) | {fmt(len(ora_sales) + BO1_ORA_SALES_UPDATED)} dòng = {fmt(len(ora_sales))} dòng mới ({fmt(ora_orders)} đơn, {fmt(BO1_ORA['first_order'])}–{fmt(last_ora_order)}) + {BO1_ORA_SALES_UPDATED} dòng cũ sửa quantity +1 (UPDATE, `BT1210_BAN_GOC`) |

Tổng quantity sales: CSV trong file = **{fmt(csv_bronze_qty)}** (tính cả {len(duplicates)} dòng lặp); Oracle dòng mới = **{fmt(ora_new_qty)}**.

## 2. Bronze (chốt 1: nguồn → Bronze)

| Bảng | CSV | Oracle |
|---|---|---|
| customers | +{fmt(n_cust_csv)} | +{fmt(n_cust_ora)} |
| products | +{n_prod_csv} | +{n_prod_ora} |
| stores | +{len(BO1_CSV['stores'])} | +{n_store_ora} |
| sales | +{fmt(len(sales) + len(duplicates))}, tổng quantity {fmt(csv_bronze_qty)} | +{fmt(len(ora_sales) + BO1_ORA_SALES_UPDATED)}, tổng quantity = {fmt(ora_new_qty)} + (tổng quantity gốc của `BT1210_BAN_GOC` + {BO1_ORA_SALES_UPDATED}) |

`audit.etl_run_log` của lô Bronze: `rows_written` bằng đúng các số trên; CSV `source_file_count` = 1 mỗi bảng.

## 3. Silver (chốt 2: Bronze → Silver)

| Bảng | Dòng thêm | `is_current` thêm | Phiên bản bị đóng (`is_current` true → false) |
|---|---|---|---|
| customers | +{fmt(n_cust_csv + n_cust_ora)} | +{fmt(len(BO1_CSV['customers']) + len(BO1_ORA['customers']))} | {BO1_CSV_MOVED + BO1_ORA_MOVED + BO1_ORA_DELETED} (CSV {BO1_CSV_MOVED} + Oracle {BO1_ORA_MOVED + BO1_ORA_DELETED}) |
| products | +{n_prod_csv + n_prod_ora} | +{len(BO1_CSV['products']) + len(BO1_ORA['products'])} | {BO1_CSV_REPRICED + BO1_ORA_REPRICED} |
| stores | +{len(BO1_CSV['stores']) + n_store_ora} | +{len(BO1_CSV['stores']) + len(BO1_ORA['stores'])} | {BO1_ORA_STORES_RESIZED} |
| sales | +{fmt(len(sales) + len(ora_sales))} (CSV {fmt(len(sales))}, Oracle {fmt(len(ora_sales))}) | (SCD1) | {BO1_ORA_SALES_UPDATED} dòng cũ cập nhật tại chỗ |

- Tổng quantity Silver sales tăng: CSV **+{fmt(csv_silver_qty)}** (giữ bản sau của {len(duplicates)} dòng lặp), Oracle **+{fmt(ora_new_qty + BO1_ORA_SALES_UPDATED)}** ({fmt(ora_new_qty)} dòng mới + {BO1_ORA_SALES_UPDATED} của dòng sửa).
- {BO1_ORA_DELETED} khách xoá mềm: bản `is_current` mới có `is_deleted = true`.
- Phương trình: sales Bronze {fmt(len(sales) + len(duplicates) + len(ora_sales) + BO1_ORA_SALES_UPDATED)} = Silver mới {fmt(len(sales) + len(ora_sales))} + sửa {BO1_ORA_SALES_UPDATED} + lặp bị bỏ {len(duplicates)} + quarantine 0.
- `etl_run_log` lô Silver sales: `rows_read` = {fmt(len(sales) + len(duplicates) + len(ora_sales) + BO1_ORA_SALES_UPDATED)}, `rows_written` = {fmt(len(sales) + len(ora_sales) + BO1_ORA_SALES_UPDATED)}.
- **Quarantine: +0 dòng** ở cả 4 bảng.
- `dq_check_results` của lô: mọi kiểm tra PASS.

## 4. Gold (chốt 3: Silver → Gold)

| Bảng | Dòng thêm |
|---|---|
| dim_customers | +{fmt(len(BO1_CSV['customers']) + len(BO1_ORA['customers']))} ({BO1_CSV_MOVED + BO1_ORA_MOVED + BO1_ORA_DELETED} dòng có sẵn được cập nhật địa chỉ / is_deleted) |
| dim_products | +{len(BO1_CSV['products']) + len(BO1_ORA['products'])} ({BO1_CSV_REPRICED + BO1_ORA_REPRICED} dòng cập nhật giá) |
| dim_stores | +{len(BO1_CSV['stores']) + len(BO1_ORA['stores'])} ({BO1_ORA_STORES_RESIZED} dòng cập nhật diện tích) |
| fact_sales | +{fmt(len(sales) + len(ora_sales))}; tổng quantity CSV +{fmt(csv_silver_qty)}, Oracle +{fmt(ora_new_qty + BO1_ORA_SALES_UPDATED)} |
| agg_customer_segment | +{fmt(len(BO1_CSV['customers']) + len(BO1_ORA['customers']))} |

- Đơn mới đặt ngày 01/12–09/12; sản phẩm mới chưa có lịch sử giá trước ngày 10/12 nên fact lấy giá của phiên bản đầu (đúng thiết kế, `unit_price_usd` không NULL).
- {BO1_ORA_SALES_UPDATED} dòng cũ: fact cập nhật quantity, **giữ giá đã chụp** (BR-05).

## 5. Cảnh báo Superset

- Cảnh báo 1 (tỉ lệ dòng lỗi): không kêu (quarantine +0).
- Cảnh báo 3 (khối lượng bất thường): lô sales {fmt(len(sales) + len(duplicates))} / {fmt(len(ora_sales) + BO1_ORA_SALES_UPDATED)} dòng nhỏ hơn
  nhiều so với các lần nạp lớn trước đó → **có thể kêu** nếu nguồn đó đã có ≥ 3 lần nạp thường trong `etl_run_log`.
  Đây là hành vi đúng của luật (so với trung bình 7 lần trước), không phải lỗi dữ liệu.

## 6. Theo ngày nghiệp vụ

Đơn bộ 1 có `order_date` 01/12–09/12. So `oracle.lakehouse.sales` (đơn {fmt(BO1_ORA['first_order'])}–{fmt(last_ora_order)}) với `gold.fact_sales`
theo `order_date`: số dòng và tổng quantity từng ngày phải bằng nhau.
"""


# =====================================================================
# Bước 3: Bộ 2 - luật DQ và cảnh báo
# =====================================================================

BO2_DAY = date(2026, 12, 11)
FUTURE_DATE = date(2027, 1, 15)
MISSING = {"customer_csv": 8_199_999, "product_csv": 819_999, "store_csv": 8_199, "product_ora": 829_999}


def csv_sales_faults() -> list[Fault]:
    return [
        Fault("DQ-02", "quantity = 0", 200, set_value(quantity=0)),
        Fault("DQ-02", "quantity = -2", 200, set_value(quantity=-2)),
        Fault("DQ-01", "quantity = 'abc' (sai kiểu → NULL ở Bronze)", 100, set_value(quantity="abc")),
        Fault("DQ-01", "customer_key trống", 100, set_value(customer_key=None)),
        Fault("DQ-01", "order_date trống", 50, set_value(order_date=None)),
        Fault("DQ-01", "order_date = '2026-13-45' (sai kiểu → NULL ở Bronze)", 50, set_value(order_date="2026-13-45")),
        Fault("DQ-05", f"customer_key {fmt(MISSING['customer_csv'])} không tồn tại", 200,
              set_value(customer_key=MISSING["customer_csv"])),
        Fault("DQ-05", f"product_key {fmt(MISSING['product_csv'])} không tồn tại", 150,
              set_value(product_key=MISSING["product_csv"])),
        Fault("DQ-05", f"store_key {fmt(MISSING['store_csv'])} không tồn tại", 150,
              set_value(store_key=MISSING["store_csv"])),
        Fault(None, f"order_date = {FUTURE_DATE} (tương lai, DQ-04 chưa có luật)", 20,
              set_value(order_date=FUTURE_DATE)),
    ]


def ora_sales_faults(quarantined_store: int) -> list[Fault]:
    return [
        Fault("DQ-02", "quantity = 0", 150, set_value(quantity=0)),
        Fault("DQ-01", "customer_key NULL", 100, set_value(customer_key=None)),
        Fault("DQ-05", f"product_key {fmt(MISSING['product_ora'])} không tồn tại", 150,
              set_value(product_key=MISSING["product_ora"])),
        Fault("DQ-05", f"store_key {fmt(quarantined_store)} = cửa hàng vừa bị đưa vào quarantine cùng lô", 100,
              set_value(store_key=quarantined_store)),
        Fault(None, f"order_date = {FUTURE_DATE} (tương lai, DQ-04 chưa có luật)", 10,
              set_value(order_date=FUTURE_DATE)),
    ]


def build_bo2(rng, cust_templates, prod_templates) -> TestSet:
    bo = TestSet("bo2-quy-tac-dq", BO2_DAY.isoformat())

    # --- CSV master: dòng tốt + dòng lỗi từng luật + ca lọt (chuỗi toàn dấu cách) ---
    customers = new_customers(rng, cust_templates, range(8_100_201, 8_100_251), BO2_DAY)
    bad_customers = new_customers(rng, cust_templates, range(8_100_251, 8_100_255), BO2_DAY)
    for row in bad_customers[:3]:
        row["name"] = None                     # DQ-01 name is null
    bad_customers[3]["customer_key"] = "abc"   # sai kiểu -> NULL ở Bronze -> DQ-01 customer_code is null

    products = new_products(rng, prod_templates, range(810_021, 810_031), BO2_DAY)
    gap_product, *bad_products = new_products(rng, prod_templates, range(810_031, 810_036), BO2_DAY)
    gap_product["product_name"] = "   "        # LỌT: products chỉ TRIM, không đổi '' thành NULL
    bad_products[0]["category"] = None                                              # DQ-01
    bad_products[1].update(unit_cost_usd=0.0, unit_price_usd=0.0)                   # DQ-02 giá <= 0
    bad_products[2].update(unit_cost_usd=-5.0)                                      # DQ-02 giá vốn < 0
    bad_products[3].update(unit_cost_usd=bad_products[3]["unit_price_usd"] + 10)   # DQ-03 giá vốn > giá bán

    stores = new_stores(rng, cust_templates, range(8_106, 8_109), BO2_DAY)
    gap_store, *bad_stores = new_stores(rng, cust_templates, range(8_109, 8_112), BO2_DAY)
    gap_store["state"] = "   "                 # LỌT: stores chỉ TRIM, không đổi '' thành NULL
    bad_stores[0]["square_meters"] = 0         # DQ-02
    bad_stores[1]["state"] = None              # DQ-01

    # --- CSV sales: trỏ tới master tốt của bộ 1 + bộ 2 ---
    csv_stores = [*BO1_CSV["stores"], *[r["store_key"] for r in stores]]
    sales = new_sales(rng, 81_100_001, 3_000,
                      customer_keys=[*BO1_CSV["customers"], *[r["customer_key"] for r in customers]],
                      store_keys=csv_stores,
                      product_keys=[*BO1_CSV["products"], *[r["product_key"] for r in products]], day=BO2_DAY)
    csv_faults = csv_sales_faults()
    csv_rejected = break_sales(rng, sales, csv_faults, csv_stores)

    bo.csv = {"customers": customers + bad_customers, "products": products + [gap_product] + bad_products,
              "stores": stores + [gap_store] + bad_stores, "sales": sales}

    # --- Oracle ---
    ora_customers = new_customers(rng, cust_templates, range(8_200_201, 8_200_253), BO2_DAY)
    for row in ora_customers[-2:]:
        row["name"] = None                                                          # DQ-01
    ora_products = new_products(rng, prod_templates, range(820_021, 820_028), BO2_DAY)
    ora_products[-2].update(unit_cost_usd=ora_products[-2]["unit_price_usd"] + 10)  # DQ-03
    ora_products[-1].update(unit_cost_usd=-1.0)                                     # DQ-02
    ora_stores = new_stores(rng, cust_templates, range(8_206, 8_210), BO2_DAY)
    quarantined_store = ora_stores[-2]["store_key"]
    ora_stores[-2]["square_meters"] = None                                          # DQ-02
    ora_stores[-1]["country"] = None                                                # DQ-01

    ora_good_stores = [*BO1_ORA["stores"], *[r["store_key"] for r in ora_stores[:-2]]]
    ora_sales = new_sales(rng, 82_100_001, 2_000,
                          customer_keys=[*BO1_ORA["customers"], *[r["customer_key"] for r in ora_customers[:-2]]],
                          store_keys=ora_good_stores,
                          product_keys=[*BO1_ORA["products"], *[r["product_key"] for r in ora_products[:-2]]],
                          day=BO2_DAY)
    ora_faults = ora_sales_faults(quarantined_store)
    ora_rejected = break_sales(rng, ora_sales, ora_faults, ora_good_stores)

    bo.oracle_sql = bo2_oracle_sql(ora_customers, ora_products, ora_stores, ora_sales)
    bo.expected = bo2_expected(bo, sales, csv_faults, csv_rejected, ora_customers, ora_products, ora_stores,
                               ora_sales, ora_faults, ora_rejected)
    return bo


def bo2_oracle_sql(customers, products, stores, sales) -> str:
    check = sql_check_counts(BO2_DAY, {"customers": len(customers), "products": len(products),
                                       "stores": len(stores), "sales": len(sales)})
    return f"""-- =====================================================================
-- BỘ 2 (LUẬT DQ) - PHẦN ORACLE. File sinh bởi sinh_du_lieu.py, đừng sửa tay.
-- =====================================================================
-- Chạy SAU KHI bộ 1 đã ghi VÀ đã chạy pipeline (sales bộ 2 trỏ tới khách / sản phẩm / cửa hàng của bộ 1).
-- Mọi dòng có updated_at trong ngày 2026-12-11 (00:00 - 05:59). Chỉ thêm dòng mới, không sửa dòng có sẵn.
--   MSYS_NO_PATHCONV=1 docker exec -i oracle-db sqlplus -s "/ as sysdba" < infrastructure/testdata/bo-thu-1210/ket-qua/bo2-quy-tac-dq/oracle.sql
-- =====================================================================
{SQL_HEADER}
DECLARE
    v_n   NUMBER;
    v_max TIMESTAMP;
BEGIN
    SELECT COUNT(*) INTO v_n FROM SALES WHERE "order_number" = '{BO1_ORA["first_order"]}';
    IF v_n = 0 THEN
        RAISE_APPLICATION_ERROR(-20001, 'Chua co bo 1 (don {BO1_ORA["first_order"]}). Ghi va chay pipeline bo 1 truoc.');
    END IF;
    SELECT COUNT(*) INTO v_n FROM SALES WHERE "order_number" = '82100001';
    IF v_n > 0 THEN
        RAISE_APPLICATION_ERROR(-20001, 'Bo 2 da ghi roi (co don 82100001).');
    END IF;
    SELECT GREATEST((SELECT MAX("updated_at") FROM CUSTOMERS), (SELECT MAX("updated_at") FROM PRODUCTS),
                    (SELECT MAX("updated_at") FROM STORES),    (SELECT MAX("updated_at") FROM SALES))
    INTO v_max FROM dual;
    IF v_max >= TIMESTAMP '2026-12-11 00:00:00' THEN
        RAISE_APPLICATION_ERROR(-20002, 'Nguon da co dong updated_at >= 2026-12-11 (' || TO_CHAR(v_max) || ').');
    END IF;
END;
/

{sql_insert("customers", customers)}
{sql_insert("products", products)}
{sql_insert("stores", stores)}
{sql_insert("sales", sales)}
{check}
COMMIT;
PROMPT Bo 2 (Oracle): da ghi xong.
EXIT
"""


def _fault_rows(faults: list[Fault], source: str) -> list[list]:
    return [[source, f.code or "**không vào quarantine (lọt)**", f.description, f.count] for f in faults]


def bo2_expected(bo, sales, csv_faults, csv_rejected, ora_customers, ora_products, ora_stores,
                 ora_sales, ora_faults, ora_rejected) -> str:
    csv_good = len(sales) - len(csv_rejected)
    ora_good = len(ora_sales) - len(ora_rejected)
    csv_good_qty = quantity_sum(sales, skip=csv_rejected)   # dòng 'abc' đều nằm trong csv_rejected
    ora_good_qty = quantity_sum(ora_sales, skip=ora_rejected)
    future = sum(f.count for f in csv_faults + ora_faults if f.code is None)
    total_read = len(sales) + len(ora_sales)
    total_rejected = len(csv_rejected) + len(ora_rejected)

    master = md_table(
        ["Bảng", "Nguồn", "Dòng nguồn", "Vào Silver", "Quarantine (mã lỗi)", "Ca lọt"],
        [["customers", "csv", len(bo.csv["customers"]), 50, "4: DQ-01 ×3 (name trống), DQ-01 ×1 (customer_key 'abc' → customer_code NULL)", "—"],
         ["customers", "oracle", len(ora_customers), 50, "2: DQ-01 (name NULL)", "—"],
         ["products", "csv", len(bo.csv["products"]), 11, "4: DQ-01 (category), DQ-02 (giá bán 0), DQ-02 (giá vốn -5), DQ-03 (giá vốn > giá bán)", "1: product_name '   ' (mã 810.031) vào Silver"],
         ["products", "oracle", len(ora_products), 5, "2: DQ-03 (giá vốn > giá bán), DQ-02 (giá vốn -1)", "—"],
         ["stores", "csv", len(bo.csv["stores"]), 4, "2: DQ-02 (0 m², mã 8.110), DQ-01 (state trống, mã 8.111)", "1: state '   ' (mã 8.109) vào Silver"],
         ["stores", "oracle", len(ora_stores), 2, "2: DQ-02 (m² NULL, mã 8.208), DQ-01 (country NULL, mã 8.209)", "—"]])
    sales_table = md_table(["Nguồn", "Mã lỗi kỳ vọng", "Ca", "Số dòng"],
                           _fault_rows(csv_faults, "csv") + _fault_rows(ora_faults, "oracle"))

    return f"""# Bộ 2: luật dữ liệu và cảnh báo: số kỳ vọng

Chạy SAU bộ 1 (đã ghi và đã chạy pipeline bộ 1). Chạy **1 lần** `full_pipeline_DAG`. Mọi số là **phần tăng thêm**.

Mỗi dòng hỏng chỉ vi phạm **đúng 1 luật**, nên đếm quarantine theo `_error_code` ra đúng số từng ca.
Pipeline vẫn **SUCCESS**: dòng lỗi từng dòng (DQ-01..05) chỉ bị tách ra, không làm task Failed.

## 1. Bảng master

{master}
Gold: dim_customers +100, dim_products +16, dim_stores +6 (tính cả 2 dòng lọt), agg_customer_segment +100.

## 2. Sales

CSV `data/sales/2026-12-11.csv`: {fmt(len(sales))} dòng (đơn 81.100.001+). Oracle: {fmt(len(ora_sales))} dòng (đơn 82.100.001+, `updated_at` ngày 11/12).

{sales_table}
| | CSV | Oracle | Tổng |
|---|---|---|---|
| Bronze thêm | {fmt(len(sales))} | {fmt(len(ora_sales))} | {fmt(total_read)} |
| Quarantine thêm (`table_rejects = 'sales'`) | {fmt(len(csv_rejected))} | {fmt(len(ora_rejected))} | {fmt(total_rejected)} |
| Silver / fact_sales thêm | {fmt(csv_good)} | {fmt(ora_good)} | {fmt(csv_good + ora_good)} |
| Tổng quantity Silver / fact thêm | {fmt(csv_good_qty)} | {fmt(ora_good_qty)} | {fmt(csv_good_qty + ora_good_qty)} |

- Quarantine sales theo mã: DQ-01 = {fmt(sum(f.count for f in csv_faults + ora_faults if f.code == 'DQ-01'))}, DQ-02 = {fmt(sum(f.count for f in csv_faults + ora_faults if f.code == 'DQ-02'))}, DQ-05 = {fmt(sum(f.count for f in csv_faults + ora_faults if f.code == 'DQ-05'))}.
- 100 dòng `quantity = 'abc'` và 50 dòng `order_date = '2026-13-45'`: log Bronze CSV có cảnh báo "Giá trị bị NULL do sai kiểu"; `_raw_payload` trong quarantine **không còn giá trị gốc** (đã thành NULL từ Bronze).
- 100 dòng Oracle trỏ tới cửa hàng 8.208: cửa hàng này bị quarantine ở bước stores cùng lần chạy → sales bị DQ-05 (lỗi lan từ master sang giao dịch).

## 3. Ca lọt (pipeline chưa chặn): đây là phát hiện, không phải lỗi của bộ thử

- **DQ-04 (ngày ở tương lai)** có trong `dq_rules.yaml` nhưng chưa bảng nào khai báo luật: {future} dòng có `order_date = {FUTURE_DATE}`
  (CSV 20, Oracle 10) vào Silver và `gold.fact_sales`.
- **Chuỗi toàn dấu cách** ở products.product_name (810.031) và stores.state (8.109) qua được DQ-01 vì 2 bảng này chỉ
  `TRIM` (ra chuỗi rỗng, không phải NULL). customers dùng `NULLIF(TRIM(..), '')` nên không bị.

## 4. Cảnh báo

| Cảnh báo | Kỳ vọng sau lần chạy bộ 2 |
|---|---|
| 1. Tỉ lệ dòng lỗi | **KÊU**: lô Silver sales đọc {fmt(total_read)} dòng, lỗi {fmt(total_rejected)} ({100 * total_rejected / total_read:.0f}%) ≥ 1.000 dòng. customers / products / stores lỗi ít, lô < 1.000 dòng → `vi_pham = false` |
| 2. Độ tươi dữ liệu | Không kêu (sales cả 2 nguồn vừa có dòng mới) |
| 3. Khối lượng bất thường | **Tuỳ lịch sử `etl_run_log`**: nếu Bronze sales của một nguồn đã có ≥ 3 lần nạp thường trước đó (audit được giữ lại khi reset lakehouse, gồm cả các lần 557 nghìn / 442 nghìn dòng) thì lô {fmt(len(sales))} / {fmt(len(ora_sales))} dòng < 50% trung bình → **KÊU**; chưa đủ 3 lần thì không kêu. Chạy SQL `03_khoi_luong_bat_thuong.sql` trước khi nạp để biết trước |
| Email Airflow | Đúng 1 thư `[Lakehouse][SUCCESS] full_pipeline_DAG` (DAG con không gửi thư thành công); **không** có thư lỗi |
| `dq_check_results` | Mọi kiểm tra cả bảng (DQ-06/07/08) PASS: dòng lỗi đã bị tách trước khi ghi |
"""


# =====================================================================
# Bước 4: Bộ 3 - file CSV sai cấu trúc làm pipeline Failed
# =====================================================================

BO3_DAY = date(2026, 12, 12)


def build_bo3(rng) -> TestSet:
    bo = TestSet("bo3-loi-pipeline", BO3_DAY.isoformat())
    sales = new_sales(rng, 81_200_001, 100, customer_keys=list(BO1_CSV["customers"]),
                      store_keys=list(BO1_CSV["stores"]), product_keys=list(BO1_CSV["products"]), day=BO3_DAY)
    for row in sales:
        del row["quantity"]  # thiếu hẳn cột quantity (cột có ánh xạ trong bronze_tables.yaml)
    bo.csv = {"sales": sales}
    bo.expected = f"""# Bộ 3: pipeline bị Failed vì file nguồn sai cấu trúc

File `data/sales/2026-12-12.csv`: {len(sales)} dòng hợp lệ nhưng **thiếu cột `quantity`**. Chỉ dùng file CSV, không có phần Oracle.

## Kỳ vọng

| Bước | Kỳ vọng |
|---|---|
| `bronze` › `csv.sales` | Lần 1 Failed, job thoát mã 1 → Airflow **thử lại 1 lần sau 5 phút** → Failed (`try_number` = 2). Lỗi trong log: `AnalysisException ... UNRESOLVED_COLUMN ... quantity` (xem ghi chú dưới) |
| Các task Bronze khác | Oracle 4 bảng: Skipped (không có dữ liệu mới); CSV customers / products / stores: Skipped |
| `bronze` › `done` | upstream_failed → DAG `bronze` **failed** |
| `full_pipeline_DAG` | `run_bronze` failed → `run_silver`, `run_gold` **upstream_failed**: Silver / Gold không chạy |
| Email | 2 thư trong Mailpit (http://localhost:8025): `[Lakehouse][LỖI KỸ THUẬT] bronze › csv.sales: lakehouse.bronze.sales (nguồn csv)` (lần thử 2/2, Owner Data Engineer - Ingestion, link log của task) và `[Lakehouse][DỪNG] full_pipeline_DAG dừng ở tầng bronze` (tầng không chạy: silver, gold). Lần thử 1 không gửi thư |
| `audit.etl_run_log` | 2 dòng `target_table = 'lakehouse.bronze.sales'`, `source_system = 'csv'`, `status = 'FAILED'` (try 1 và 2), `error_message` nhắc cột quantity |
| Bronze sales | **Không thêm dòng nào**, mốc CSV giữ ở 2026-12-11 |

Ghi chú: `bronze_ingestor.py` có bước báo lỗi rõ ràng "Nguồn thiếu cột [...]" (`map_columns`), nhưng bước đếm giá trị
sai kiểu (`cast_failure_checks`) chạy trước và gọi `F.col('quantity')` nên Spark báo lỗi trước. Pipeline vẫn dừng đúng,
chỉ là thông báo lỗi khó đọc hơn thiết kế.

## Khôi phục

Xoá `data/sales/2026-12-12.csv` rồi chạy lại `full_pipeline_DAG`: Bronze CSV sales Skipped, DAG success.
(Hoặc sửa file cho đủ cột rồi chạy lại: 100 dòng vào đủ các tầng.)
"""
    return bo


# =====================================================================
# Bước 5: ghi file
# =====================================================================

def _csv_cell(value) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return f"{value:%Y-%m-%d %H:%M:%S}"
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float):
        return f"{value:.2f}"
    return str(value)


def write_set(bo: TestSet) -> None:
    folder = OUT / bo.folder
    for table, rows in bo.csv.items():
        path = folder / "csv" / table / f"{bo.file_date}.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        columns = [c for c in COLUMNS[table] if c in rows[0]]
        with path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(columns)
            writer.writerows([_csv_cell(r[c]) for c in columns] for r in rows)
    if bo.oracle_sql:
        (folder / "oracle.sql").write_text(bo.oracle_sql, encoding="utf-8")
    (folder / "ky-vong.md").write_text(bo.expected, encoding="utf-8")
    print(f"{bo.folder}: " + ", ".join(f"{t} {len(r)} dòng" for t, r in bo.csv.items())
          + (", oracle.sql" if bo.oracle_sql else ""))


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")  # console Windows mặc định cp1252, không in được tiếng Việt
    rng = random.Random(SEED)
    customer_templates, product_templates = load_templates()   # Bước 1
    for bo in (build_bo1(rng, customer_templates, product_templates),   # Bước 2
               build_bo2(rng, customer_templates, product_templates),   # Bước 3
               build_bo3(rng)):                                          # Bước 4
        write_set(bo)                                                    # Bước 5
    print(f"Xong. Kết quả trong {OUT}")


if __name__ == "__main__":
    main()

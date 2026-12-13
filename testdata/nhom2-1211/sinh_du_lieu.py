"""Sinh dữ liệu cho NHÓM 2 của file kiểm thử bao-cao/kich-ban-kiem-thu.xlsx (chuẩn bị ngày 11/12/2026).
Chỉ ghi file, KHÔNG đụng Oracle / lakehouse.

Cách chạy (từ thư mục gốc repo, không cần Docker):
    python testdata/nhom2-1211/sinh_du_lieu.py

Kết quả nằm trong testdata/nhom2-1211/ket-qua/:
    luot-a/oracle.sql                  Lượt A: dòng mới Oracle (updated_at ngày 12/12) + 5 sản phẩm đổi giá
    luot-a/csv/sales/2026-12-12.csv    Lượt A: 2.000 dòng sales CSV, có 3 dòng quantity = "abc"
    luot-c/thieu-cot/sales/2026-12-13.csv  Lượt C: 100 dòng, THIẾU cột quantity -> pipeline Failed
    luot-c/da-sua/sales/2026-12-13.csv     Lượt C: đúng 100 dòng đó, đủ cột -> dùng để sửa rồi chạy lại
    ky-vong.md                         số kỳ vọng từng lượt, theo mã ca trong file xlsx

Lượt B không cần dữ liệu: bấm chạy lại ngay sau lượt A.
Cách nạp, thứ tự chạy và cách dọn: README.md cùng thư mục.

Các bước:
    1. Mượn các hàm sinh dòng của bộ thử 10/12 (bo-thu-1210/sinh_du_lieu.py)
    2. Sinh lượt A (Oracle + CSV)
    3. Sinh lượt C (CSV thiếu cột + bản đã sửa)
    4. Ghi file + ky-vong.md

Dải mã dành riêng (đã kiểm tra trống trên Oracle ngày 11/12):
    Oracle  customers 8.300.001 - 8.300.020   products 830.001 - 830.003   store 8.301
            sales đơn 83.000.001 - ...        khách không tồn tại (ca DQ-05): 8.399.999
    CSV     sales đơn 84.000.001 - ... (lượt A), 84.100.001 - ... (lượt C)
Dòng có sẵn bị đổi: 5 sản phẩm Oracle 820.001 - 820.005 của bộ 1 tăng giá bán 10% (thêm phiên bản mới).
"""

import importlib.util
import random
import sys
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT = HERE / "ket-qua"
SEED = 20261211

# =====================================================================
# Bước 1: mượn hàm của bộ thử 10/12 (tên thư mục có dấu "-" nên phải nạp theo đường dẫn)
# =====================================================================
_spec = importlib.util.spec_from_file_location("bo1210", HERE.parent / "bo-thu-1210" / "sinh_du_lieu.py")
bo1210 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bo1210)

DAY_A = date(2026, 12, 12)   # updated_at của Oracle và tên file CSV lượt A
DAY_C = date(2026, 12, 13)   # tên file CSV lượt C

# Master có sẵn từ bộ 1 (đã sạch, đã vào Silver)
BO1_ORA_CUSTOMERS = list(range(8_200_001, 8_200_201))
BO1_ORA_STORES = list(range(8_201, 8_206))
BO1_ORA_PRODUCTS_KEPT = list(range(820_006, 820_021))      # giữ nguyên giá
BO1_CSV_CUSTOMERS = list(range(8_100_001, 8_100_201))
BO1_CSV_STORES = list(range(8_101, 8_106))
BO1_CSV_PRODUCTS = list(range(810_001, 810_021))

# 5 sản phẩm đổi giá: giá bán hiện tại đọc trên Oracle ngày 11/12 (oracle.sql kiểm lại, lệch thì huỷ)
REPRICED = {820_001: "1416.11", 820_002: "1096.61", 820_003: "1077.95", 820_004: "1272.25", 820_005: "1436.12"}
REPRICED_FACT_ROWS_BEFORE = 2_794   # số dòng fact_sales của 5 sản phẩm này trước lượt A (đọc trên Gold ngày 11/12)
REPRICED_LINES_PER_DAY = 100        # dòng mới trên 5 sản phẩm: 100 dòng đặt 11/12 (giá cũ) + 100 dòng đặt 12/12 (giá mới)

# Lượt A
NEW_ORA = {"customers": list(range(8_300_001, 8_300_021)), "products": list(range(830_001, 830_004)),
           "stores": [8_301], "first_order": 83_000_001}
ORA_BULK_LINES = 2_800              # + 200 dòng đổi giá = 3.000 dòng sales Oracle
CSV_A_LINES, CSV_A_FIRST_ORDER = 2_000, 84_000_001
CSV_BAD_QUANTITY = 3                # dòng quantity = "abc"
MISSING_CUSTOMER = 8_399_999

# Lượt C
CSV_C_LINES, CSV_C_FIRST_ORDER = 100, 84_100_001


def new_price(old: str) -> Decimal:
    """Giá mới = ROUND(giá cũ * 1.1, 2) như Oracle làm (làm tròn nửa lên). Vd 1077.95 -> 1185.75."""
    return (Decimal(old) * Decimal("1.1")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


@dataclass
class Plan:
    """Mọi thứ sinh ra, để ghi file và tính kỳ vọng."""
    ora_customers: list
    ora_products: list
    ora_stores: list
    ora_sales: list
    ora_rejected: dict          # mã lỗi -> số dòng
    csv_a: list
    csv_c: list


# =====================================================================
# Bước 2: lượt A
# =====================================================================

def repriced_lines(rng, first_order: int) -> list[dict]:
    """200 dòng tại cửa hàng trên 5 sản phẩm đổi giá: nửa đặt ngày 11/12 (trước khi đổi), nửa đặt 12/12 (sau khi đổi).
    Mỗi đơn 1 dòng để dễ đối chiếu."""
    rows, order = [], first_order
    for order_day in (date(2026, 12, 11), DAY_A):
        for i in range(REPRICED_LINES_PER_DAY):
            rows.append({"order_number": str(order), "line_item": 1, "order_date": order_day, "delivery_date": None,
                         "customer_key": rng.choice(BO1_ORA_CUSTOMERS), "store_key": rng.choice(BO1_ORA_STORES),
                         "product_key": list(REPRICED)[i % len(REPRICED)], "quantity": rng.randint(1, 9),
                         "updated_at": bo1210.moment(rng, DAY_A)})
            order += 1
    return rows


def build_luot_a(rng, cust_templates, prod_templates) -> Plan:
    # Master mới của Oracle
    customers = bo1210.new_customers(rng, cust_templates, NEW_ORA["customers"], DAY_A)
    products = bo1210.new_products(rng, prod_templates, NEW_ORA["products"], DAY_A)
    stores = bo1210.new_stores(rng, cust_templates, NEW_ORA["stores"], DAY_A)

    # Sales Oracle: 2.800 dòng thường (đơn 01-09/12) trên master bộ 1 + master mới, rồi 200 dòng đổi giá
    bulk = bo1210.new_sales(rng, NEW_ORA["first_order"], ORA_BULK_LINES,
                            customer_keys=BO1_ORA_CUSTOMERS + NEW_ORA["customers"],
                            store_keys=BO1_ORA_STORES + NEW_ORA["stores"],
                            product_keys=BO1_ORA_PRODUCTS_KEPT + NEW_ORA["products"], day=DAY_A)
    Fault = bo1210.Fault
    faults = [
        Fault("DQ-02", "quantity = 0", 100, bo1210.set_value(quantity=0)),
        Fault("DQ-05", f"customer_key {MISSING_CUSTOMER} không tồn tại", 30,
              bo1210.set_value(customer_key=MISSING_CUSTOMER)),
        Fault("DQ-02,DQ-05", "quantity = 0 VÀ khách không tồn tại", 10,
              bo1210.set_value(quantity=0, customer_key=MISSING_CUSTOMER)),
    ]
    bo1210.break_sales(rng, bulk, faults, instore_keys=BO1_ORA_STORES)
    last_order = max(int(r["order_number"]) for r in bulk)
    sales = bulk + repriced_lines(rng, last_order + 1)

    # Sales CSV ngày 12/12 trên master CSV của bộ 1; 3 dòng quantity không phải số
    csv_a = bo1210.new_sales(rng, CSV_A_FIRST_ORDER, CSV_A_LINES, customer_keys=BO1_CSV_CUSTOMERS,
                             store_keys=BO1_CSV_STORES, product_keys=BO1_CSV_PRODUCTS, day=DAY_A)
    for row in rng.sample(csv_a, CSV_BAD_QUANTITY):
        row["quantity"] = "abc"

    return Plan(customers, products, stores, sales, {f.code: f.count for f in faults}, csv_a, [])


def oracle_sql(plan: Plan) -> str:
    """File sqlplus: kiểm tra trước -> ghi -> đếm lại -> COMMIT (lệch thì ROLLBACK hết)."""
    product_cols = ", ".join(f'"{c}"' for c in bo1210.COLUMNS["products"] + ["is_deleted"])
    price_checks = "\n".join(
        f"    kiem_gia({key}, {price});" for key, price in REPRICED.items())
    check = bo1210.sql_check_counts(DAY_A, {
        "customers": len(plan.ora_customers),
        "products": len(plan.ora_products) + len(REPRICED),
        "stores": len(plan.ora_stores),
        "sales": len(plan.ora_sales),
    })
    return f"""-- =====================================================================
-- NHÓM 2 - LƯỢT A - PHẦN ORACLE. File sinh bởi sinh_du_lieu.py, đừng sửa tay.
-- =====================================================================
-- Mọi dòng thêm có updated_at trong ngày 2026-12-12.
-- Cách chạy (Git Bash, từ thư mục gốc repo):
--   MSYS_NO_PATHCONV=1 docker exec -i oracle-db sqlplus -s "/ as sysdba" < testdata/nhom2-1211/ket-qua/luot-a/oracle.sql
-- Dọn: testdata/nhom2-1211/99-don-dep.sql
-- =====================================================================
{bo1210.SQL_HEADER}
-- PHẦN A. KIỂM TRA TRƯỚC KHI GHI
DECLARE
    v_n   NUMBER;
    v_max TIMESTAMP;
    PROCEDURE kiem_gia(p_ma NUMBER, p_gia NUMBER) IS
        v_gia NUMBER;
        v_pb  NUMBER;
    BEGIN
        SELECT COUNT(*), MAX("unit_price_usd") INTO v_pb, v_gia FROM PRODUCTS WHERE "product_key" = p_ma;
        IF v_pb <> 1 OR v_gia <> p_gia THEN
            RAISE_APPLICATION_ERROR(-20004, 'San pham ' || p_ma || ': ' || v_pb || ' phien ban, gia ' || v_gia
                || ' (ky vong 1 phien ban, gia ' || p_gia || ')');
        END IF;
    END;
BEGIN
    SELECT COUNT(*) INTO v_n FROM SALES WHERE "order_number" = '{NEW_ORA["first_order"]}';
    IF v_n > 0 THEN
        RAISE_APPLICATION_ERROR(-20001, 'Luot A da ghi roi (co don {NEW_ORA["first_order"]}). Muon ghi lai: chay 99-don-dep.sql truoc.');
    END IF;
    SELECT GREATEST((SELECT MAX("updated_at") FROM CUSTOMERS), (SELECT MAX("updated_at") FROM PRODUCTS),
                    (SELECT MAX("updated_at") FROM STORES),    (SELECT MAX("updated_at") FROM SALES))
    INTO v_max FROM dual;
    IF v_max >= TIMESTAMP '{DAY_A} 00:00:00' THEN
        RAISE_APPLICATION_ERROR(-20002, 'Nguon da co dong updated_at >= {DAY_A} (' || TO_CHAR(v_max) || ').');
    END IF;
{price_checks}
END;
/

-- PHẦN B. GHI (1 giao dịch)
{bo1210.sql_insert("customers", plan.ora_customers)}
{bo1210.sql_insert("products", plan.ora_products)}
{bo1210.sql_insert("stores", plan.ora_stores)}
{bo1210.sql_insert("sales", plan.ora_sales)}
-- 5 sản phẩm của bộ 1 tăng giá bán 10%: thêm phiên bản mới (PK = product_key + updated_at), lúc 02:00 ngày 12/12
INSERT INTO PRODUCTS ({product_cols})
SELECT "product_key", "product_name", "brand", "color", "unit_cost_usd", ROUND("unit_price_usd" * 1.1, 2),
       "subcategory_key", "subcategory", "category_key", "category",
       TIMESTAMP '{DAY_A} 02:00:00' + NUMTODSINTERVAL("product_key" - 820000, 'MINUTE'), 0
FROM PRODUCTS WHERE "product_key" BETWEEN 820001 AND 820005;

-- PHẦN C. ĐẾM LẠI RỒI COMMIT
{check}
COMMIT;
PROMPT Nhom 2 luot A (Oracle): da ghi xong.
EXIT
"""


# =====================================================================
# Bước 3: lượt C
# =====================================================================

def build_luot_c(rng, plan: Plan) -> None:
    plan.csv_c = bo1210.new_sales(rng, CSV_C_FIRST_ORDER, CSV_C_LINES, customer_keys=BO1_CSV_CUSTOMERS,
                                  store_keys=BO1_CSV_STORES, product_keys=BO1_CSV_PRODUCTS, day=DAY_C)


# =====================================================================
# Bước 4: ghi file
# =====================================================================

def write_csv(path: Path, rows: list[dict], drop: str | None = None) -> None:
    import csv
    path.parent.mkdir(parents=True, exist_ok=True)
    columns = [c for c in bo1210.COLUMNS["sales"] if c != drop]
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(columns)
        writer.writerows([bo1210._csv_cell(r[c]) for c in columns] for r in rows)


def qty(rows, ok=lambda r: True) -> int:
    return sum(int(r["quantity"]) for r in rows if ok(r) and str(r["quantity"]).isdigit())


def expected(plan: Plan) -> str:
    fmt, table = bo1210.fmt, bo1210.md_table
    rejected_ora = sum(plan.ora_rejected.values())
    ora_ok = [r for r in plan.ora_sales if r["quantity"] != 0 and r["customer_key"] != MISSING_CUSTOMER]
    csv_ok = [r for r in plan.csv_a if r["quantity"] != "abc"]
    new_fact = len(ora_ok) + len(csv_ok)
    prices = [[k, old, str(new_price(old))] for k, old in REPRICED.items()]
    return f"""# Kỳ vọng nhóm 2 (dữ liệu sinh 11/12/2026)

Mã ca theo `bao-cao/kich-ban-kiem-thu.xlsx`. Đối chiếu bằng SQL trên Trino (bảng audit: `iceberg.audit.etl_run_log`,
`iceberg.audit.dq_check_results`).

## Lượt A: dữ liệu mới ngày 12/12 (trigger `full_pipeline_DAG` bằng tay)

Nguồn: Oracle `oracle.sql` + CSV `data/sales/2026-12-12.csv`.

### Bronze (DE-B01, DE-B02, DE-B06)

{table(["Task", "Kỳ vọng rows_read = rows_written", "Ghi chú"], [
    ["oracle.customers", len(plan.ora_customers), "chỉ dòng updated_at 12/12, không đọc lại dòng cũ"],
    ["oracle.products", len(plan.ora_products) + len(REPRICED), f"{len(plan.ora_products)} mới + {len(REPRICED)} phiên bản đổi giá"],
    ["oracle.stores", len(plan.ora_stores), ""],
    ["oracle.sales", len(plan.ora_sales), ""],
    ["csv.sales", len(plan.csv_a), "chỉ file 2026-12-12.csv; _file_date = '2026-12-12'"],
    ["csv.customers / products / stores", "Skipped", "không có file mới"],
])}
DE-B06: {CSV_BAD_QUANTITY} dòng CSV có `quantity = "abc"` → Bronze `quantity` NULL, log task `csv.sales` có cảnh báo
`Giá trị bị NULL do sai kiểu: {{'quantity': {CSV_BAD_QUANTITY}}}`. (Bronze không có `_raw_payload`; giá trị gốc "abc" không được giữ.)

### Silver + quarantine (DE-S05..S09)

{table(["Bảng", "Thêm vào Silver", "Vào quarantine", "Chi tiết"], [
    ["customers", len(plan.ora_customers), 0, "20 khách mới, is_current = true"],
    ["products", len(plan.ora_products) + len(REPRICED), 0, f"{len(plan.ora_products)} mới; 5 sản phẩm 820001-820005 có 2 phiên bản (bản cũ đóng valid_to)"],
    ["stores", len(plan.ora_stores), 0, ""],
    ["sales (oracle)", len(ora_ok), rejected_ora, ", ".join(f"{k}: {v}" for k, v in plan.ora_rejected.items())],
    ["sales (csv)", len(csv_ok), CSV_BAD_QUANTITY, "DQ-01: quantity is null"],
])}
DE-S09: 10 dòng `_error_code = 'DQ-02,DQ-05'`.

Tổng quantity Silver mới: oracle {fmt(qty(ora_ok))}, csv {fmt(qty(csv_ok))}.

### Gold (DE-G03, DO-18)

- `fact_sales` thêm **{fmt(new_fact)}** dòng; `dim_customers` +20; `dim_products` +3 (5 sản phẩm đổi giá cập nhật tại chỗ); `dim_stores` +1.
- DE-G03 giá chụp tại thời điểm đặt hàng, 5 sản phẩm đổi giá:

{table(["product_code", "Giá cũ", "Giá mới"], prices)}
  - {fmt(REPRICED_FACT_ROWS_BEFORE)} dòng fact có sẵn (đơn bộ 1) **vẫn giá cũ**.
  - 100 dòng mới đặt ngày 2026-12-11 → giá cũ; 100 dòng mới đặt ngày 2026-12-12 → giá mới.
- DO-18: orphan FK = 0.

### Vận hành (DO-03, DO-05, PL-06, PL-07)

- DO-05: chạy ngay khi bấm Trigger. DO-03: Mailpit có 1 thư `[Lakehouse][SUCCESS] full_pipeline_DAG`.
- PL-06: các task Spark (pool `spark`) không chạy chồng thời gian (kiểm sau bằng bảng task_instance của Airflow).
- PL-07: Claude ghi `docker stats` trong lúc chạy; không container nào OOMKilled, không vượt mem_limit.

### Cảnh báo Superset (DO-16, DO-19)

Cảnh báo đang để lịch **mỗi phút** và đang chờ (grace 23 giờ) tới khoảng **14:57 ngày 11/12 giờ VN**; sau đó:
- DO-16 `[DQ]`: lô Silver sales đọc {fmt(len(plan.ora_sales) + len(plan.csv_a))} dòng, {rejected_ora + CSV_BAD_QUANTITY} dòng lỗi
  ({(rejected_ora + CSV_BAD_QUANTITY) * 100 / (len(plan.ora_sales) + len(plan.csv_a)):.2f}% > 1%) → `vi_pham = true` → có email.
- DO-19 `[Volume]`: mọi lần nạp có dòng của lượt A đều < 50% trung bình 7 lần trước (lịch sử có lần nạp đầu 50.000 - 500.000 dòng)
  → các dòng oracle customers / products / stores / sales và csv sales `vi_pham = true` → có email.

## Lượt B: bấm Trigger lại ngay sau lượt A (không thêm dữ liệu)

- DE-B04: 8 task Bronze **Skipped** (màu hồng), không Failed.
- DE-S12 / DE-G04: task Silver / Gold chạy lại nhưng không ghi gì: `rows_written = 0`; số dòng Silver / Gold không đổi;
  `_gold_loaded_at` của `dim_stores` không đổi.

## Lượt C: file CSV sai cấu trúc rồi sửa (DO-04, DO-06)

1. Chép `luot-c/thieu-cot/sales/2026-12-13.csv` (thiếu cột quantity) → Trigger.
   - `bronze` › `csv.sales` Failed, Airflow thử lại 1 lần sau 5 phút, Failed lần 2; Silver / Gold không chạy.
   - DO-04: Mailpit có thư `[Lakehouse][LỖI KỸ THUẬT] bronze › csv.sales ...` (lần thử 2/2) và `[Lakehouse][DỪNG] full_pipeline_DAG ...`.
2. Chép đè `luot-c/da-sua/sales/2026-12-13.csv` (đủ cột, cùng {CSV_C_LINES} dòng) → Airflow: lượt `full_pipeline_DAG` bị Failed
   → task `run_bronze` → **Clear** (chọn Downstream).
   - DO-06: lượt đó thành công; Bronze / Silver / Gold mỗi tầng thêm đúng **{CSV_C_LINES}** dòng đơn 84100001 trở đi, không trùng.
   - Ghi chú: ca gốc DO-06 nói lỗi do mất kết nối Oracle; ở đây thay bằng lỗi file CSV (tắt Oracle thuộc nhóm 3).
"""


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")
    rng = random.Random(SEED)
    cust_templates, prod_templates = bo1210.load_templates()
    plan = build_luot_a(rng, cust_templates, prod_templates)      # Bước 2
    build_luot_c(rng, plan)                                       # Bước 3

    (OUT / "luot-a").mkdir(parents=True, exist_ok=True)           # Bước 4
    (OUT / "luot-a" / "oracle.sql").write_text(oracle_sql(plan), encoding="utf-8")
    write_csv(OUT / "luot-a" / "csv" / "sales" / f"{DAY_A}.csv", plan.csv_a)
    write_csv(OUT / "luot-c" / "thieu-cot" / "sales" / f"{DAY_C}.csv", plan.csv_c, drop="quantity")
    write_csv(OUT / "luot-c" / "da-sua" / "sales" / f"{DAY_C}.csv", plan.csv_c)
    (OUT / "ky-vong.md").write_text(expected(plan), encoding="utf-8")
    print(f"Lượt A: Oracle {len(plan.ora_customers)} khách, {len(plan.ora_products)}+{len(REPRICED)} sản phẩm, "
          f"{len(plan.ora_stores)} cửa hàng, {len(plan.ora_sales)} dòng sales; CSV {len(plan.csv_a)} dòng")
    print(f"Lượt C: CSV {len(plan.csv_c)} dòng (2 bản). Xong, kết quả trong {OUT}")


if __name__ == "__main__":
    main()

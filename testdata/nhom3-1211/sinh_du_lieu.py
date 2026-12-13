"""Sinh dữ liệu cho NHÓM 3 (ca phá dữ liệu / hạ tầng) của bao-cao/kich-ban-kiem-thu.xlsx, ngày 11/12/2026.
Chỉ ghi file, KHÔNG đụng Oracle / lakehouse.

Cách chạy (từ thư mục gốc repo):
    python testdata/nhom3-1211/sinh_du_lieu.py

Kết quả trong testdata/nhom3-1211/ket-qua/:
    luot-d/csv/sales/2026-12-14.csv   Lượt D: 50 dòng CSV mới (Oracle bị tắt trong lượt này)
    luot-e1/oracle.sql                Lượt E1: sửa cửa hàng Oracle 8201 (+100 m2, updated_at 13/12 01:00)
    luot-e1/chen_trung_silver.sql     Lượt E1: chép 1 bản trùng của cửa hàng 8201 vào silver.stores (Spark SQL)
    luot-e2/oracle.sql                Lượt E2: 20 dòng sales Oracle mới, 1 dòng đặt ngày 2029-01-15 (updated_at 13/12 02:00)
    luot-e2/chen_thua_gold.sql        Lượt E2: chép 1 dòng thừa vào gold.fact_sales (Spark SQL)
    luot-e2/oracle_sua.sql            Lượt E2: "file đúng" để chạy lại sau khi lùi lô: bỏ dòng 2029

Các bước:
    1. Mượn hàm sinh dòng của bộ thử 10/12
    2. Sinh từng lượt
    3. Ghi file

Dải mã: CSV đơn 84.200.001 - ...; Oracle đơn 83.100.001 - ...
"""

import importlib.util
import random
import sys
from datetime import date, datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT = HERE / "ket-qua"
SEED = 20261213

# Bước 1: mượn hàm của bộ thử 10/12
_spec = importlib.util.spec_from_file_location("bo1210", HERE.parent / "bo-thu-1210" / "sinh_du_lieu.py")
bo1210 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bo1210)

BO1_CSV = {"customers": list(range(8_100_001, 8_100_201)), "stores": list(range(8_101, 8_106)),
           "products": list(range(810_001, 810_021))}
BO1_ORA = {"customers": list(range(8_200_001, 8_200_201)), "stores": list(range(8_201, 8_206)),
           "products": list(range(820_006, 820_021))}
STORE_E1 = 8_201
FUTURE_ORDER = date(2029, 1, 15)
FUTURE_ORDER_NUMBER = 83_100_020


def csv_luot_d(rng) -> list[dict]:
    return bo1210.new_sales(rng, 84_200_001, 50, BO1_CSV["customers"], BO1_CSV["stores"], BO1_CSV["products"],
                            day=date(2026, 12, 14))


def oracle_e1() -> str:
    return f"""-- NHÓM 3 - LƯỢT E1: sửa cửa hàng {STORE_E1} (+100 m2). Lưu bản gốc vào NHOM3_CH_GOC để 99-don-dep.sql khôi phục.
{bo1210.SQL_HEADER}
BEGIN
    EXECUTE IMMEDIATE 'DROP TABLE NHOM3_CH_GOC PURGE';
EXCEPTION WHEN OTHERS THEN NULL;
END;
/
CREATE TABLE NHOM3_CH_GOC AS SELECT * FROM STORES WHERE "store_key" = {STORE_E1};
UPDATE STORES SET "square_meters" = "square_meters" + 100, "updated_at" = TIMESTAMP '2026-12-13 01:00:00'
WHERE "store_key" = {STORE_E1};
COMMIT;
PROMPT Nhom 3 luot E1 (Oracle): da sua cua hang {STORE_E1}.
EXIT
"""


def chen_trung_silver() -> str:
    return f"""-- Chép 1 bản trùng (cùng store_id, cùng khoá) của cửa hàng {STORE_E1} vào silver.stores -> DQ-06 / DQ-07 phải bắt
SELECT store_id, store_code, _source_system, is_current, square_meters FROM lakehouse.silver.stores WHERE store_code = {STORE_E1}
---
INSERT INTO lakehouse.silver.stores SELECT * FROM lakehouse.silver.stores WHERE store_code = {STORE_E1} AND is_current
---
SELECT store_id, store_code, _source_system, is_current, square_meters FROM lakehouse.silver.stores WHERE store_code = {STORE_E1}
"""


def oracle_e2(rng, with_future: bool) -> str:
    rows = bo1210.new_sales(rng, 83_100_001, 20, BO1_ORA["customers"], BO1_ORA["stores"], BO1_ORA["products"],
                            day=date(2026, 12, 13))
    for r in rows:
        r["updated_at"] = datetime(2026, 12, 13, 2, 0, 0)
    future = [r for r in rows if r["order_number"] == str(FUTURE_ORDER_NUMBER)] or [rows[-1]]
    for r in future:
        r.update(order_date=FUTURE_ORDER, delivery_date=None, store_key=BO1_ORA["stores"][0])
    if not with_future:
        rows = [r for r in rows if r not in future]
    note = "có 1 đơn đặt ngày 2029-01-15" if with_future else "BẢN ĐÚNG: bỏ đơn 2029"
    return f"""-- NHÓM 3 - LƯỢT E2: {len(rows)} dòng sales Oracle mới ({note}), updated_at 2026-12-13 02:00
{bo1210.SQL_HEADER}
{bo1210.sql_insert("sales", rows)}
COMMIT;
PROMPT Nhom 3 luot E2 (Oracle): da ghi {len(rows)} dong.
EXIT
"""


def chen_thua_gold() -> str:
    return """-- Chép 1 dòng thừa vào gold.fact_sales (đổi sales_line_id để không trùng khoá) -> lệch số dòng với Silver -> DQ-08 phải bắt
SELECT count(*) FROM lakehouse.gold.fact_sales
---
INSERT INTO lakehouse.gold.fact_sales
SELECT -1 AS sales_line_id, order_id, order_number, line_item, order_date_key, order_date, delivery_date_key, delivery_date,
       effective_delivery_date, customer_id, customer_code, store_id, store_code, product_id, product_code, sales_channel,
       delivery_status, quantity, unit_price_usd, unit_cost_usd, gross_revenue_usd, total_cost_usd, gross_profit_usd,
       delivery_days, price_snapshot_at, is_deleted, _source_system, _silver_updated_at, _gold_loaded_at
FROM lakehouse.gold.fact_sales WHERE order_number = '84000001' AND line_item = 1
---
SELECT count(*) FROM lakehouse.gold.fact_sales
"""


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")
    rng = random.Random(SEED)
    d = csv_luot_d(rng)
    path = OUT / "luot-d" / "csv" / "sales" / "2026-12-14.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    import csv
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(bo1210.COLUMNS["sales"])
        w.writerows([bo1210._csv_cell(r[c]) for c in bo1210.COLUMNS["sales"]] for r in d)
    (OUT / "luot-e1").mkdir(parents=True, exist_ok=True)
    (OUT / "luot-e1" / "oracle.sql").write_text(oracle_e1(), encoding="utf-8")
    (OUT / "luot-e1" / "chen_trung_silver.sql").write_text(chen_trung_silver(), encoding="utf-8")
    (OUT / "luot-e2").mkdir(parents=True, exist_ok=True)
    state = rng.getstate()
    (OUT / "luot-e2" / "oracle.sql").write_text(oracle_e2(rng, with_future=True), encoding="utf-8")
    rng.setstate(state)
    (OUT / "luot-e2" / "oracle_sua.sql").write_text(oracle_e2(rng, with_future=False), encoding="utf-8")
    (OUT / "luot-e2" / "chen_thua_gold.sql").write_text(chen_thua_gold(), encoding="utf-8")
    print(f"Xong: {OUT}")


if __name__ == "__main__":
    main()

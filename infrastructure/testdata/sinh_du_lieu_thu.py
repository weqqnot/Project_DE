"""
=====================================================================
SINH BỘ DỮ LIỆU THỬ CHO STACK KIỂM THỬ (không phải dữ liệu thật)
=====================================================================
Script này tạo ra dữ liệu GIẢ, lần nào chạy cũng ra đúng một kết quả
(cố định "hạt giống" ngẫu nhiên), để kiểm thử pipeline Bronze -> Silver -> Gold
trên stack thử mà không đụng tới dữ liệu thật.

Sinh ra 3 thứ trong thư mục --ra (mặc định infrastructure/testdata/sinh-ra):
  1. oracle-init/01-nguon-thu.sql : tạo 4 bảng LAKEHOUSE.* trên Oracle và nạp đợt 1.
     Thư mục này được mount vào /container-entrypoint-initdb.d của Oracle
     CHỈ TRONG STACK THỬ (docker-compose.test.yml). Stack chính không dùng.
  2. data/<bảng>/2026-12-01.csv    : file CSV đợt 1 cho 4 bảng.
  3. ky_vong.json                  : số dòng KỲ VỌNG ở từng tầng, để đối soát.

Thêm --dot2 để sinh thêm "đợt 2" (kiểm tra nạp tăng dần):
  - data/sales/2026-12-02.csv       : đơn hàng CSV mới
  - oracle-dot2.sql                 : đơn hàng Oracle mới (chạy tay bằng sqlplus)

Trong dữ liệu có CỐ Ý cài các dòng lỗi, mỗi dòng vi phạm đúng 1 luật DQ,
để kiểm tra dòng lỗi bị đưa vào quarantine đúng mã lỗi:
  DQ-01 thiếu giá trị bắt buộc | DQ-02 giá trị sai | DQ-03 giá vốn > giá bán
  DQ-05 khoá ngoại không tồn tại | dòng trùng khoá (bị loại ở bước dedup)

Cách chạy (từ thư mục gốc repo):
    python infrastructure/testdata/sinh_du_lieu_thu.py
    python infrastructure/testdata/sinh_du_lieu_thu.py --dot2
=====================================================================
"""
import argparse
import csv
import json
import os
import random

# ---------------------------------------------------------------
# Quy mô bộ dữ liệu (số dòng TỐT, chưa tính dòng lỗi cài thêm)
# ---------------------------------------------------------------
SO_KHACH = {"oracle": 300, "csv": 200}
SO_CUA_HANG = {"oracle": 20, "csv": 15}      # chưa tính cửa hàng 0 (Online) chỉ có ở CSV
SO_SAN_PHAM = {"oracle": 100, "csv": 80}
SO_DONG_BAN = {"oracle": 3000, "csv": 2000}
SO_DONG_BAN_DOT2 = {"oracle": 200, "csv": 150}

NGAY_DOT1 = "2026-12-01"
NGAY_DOT2 = "2026-12-02"

# Dải khoá riêng cho từng nguồn, để nhìn khoá là biết nguồn nào
KHOA_DAU = {"oracle": 1, "csv": 5001}

QUOC_GIA = [
    ("United States", "North America", "TX", "Texas", "Austin", "78701"),
    ("United States", "North America", "NY", "New York", "New York", "10001"),
    ("Germany", "Europe", "BE", "Berlin", "Berlin", "10115"),
    ("France", "Europe", "IDF", "Ile-de-France", "Paris", "75001"),
    ("Australia", "Australia", "NSW", "New South Wales", "Sydney", "2000"),
]
NGANH_HANG = [
    (1, "Computers", 11, "Laptops"),
    (1, "Computers", 12, "Monitors"),
    (2, "Audio", 21, "Headphones"),
    (3, "Home Appliances", 31, "Refrigerators"),
]
THUONG_HIEU = ["Contoso", "Fabrikam", "Litware", "Northwind", "Tailspin"]
MAU = ["Black", "White", "Blue", "Red", "Silver"]


def sinh_mot_nguon(nguon, rnd):
    """Sinh 4 bảng của một nguồn. Trả về dict: tên bảng -> danh sách dòng (dict)."""
    dau = KHOA_DAU[nguon]
    cap_nhat = f"{NGAY_DOT1} 08:00:00"

    # ---- Khách hàng ----
    khach = []
    for i in range(SO_KHACH[nguon]):
        qg = QUOC_GIA[i % len(QUOC_GIA)]
        khach.append({
            "customer_key": dau + i, "gender": "Male" if i % 2 == 0 else "Female",
            "name": f"Khach Thu {nguon} {i}", "city": qg[4], "state_code": qg[2], "state": qg[3],
            "zip_code": qg[5], "country": qg[0], "continent": qg[1],
            "birthday": f"19{60 + i % 40}-0{1 + i % 9}-1{i % 9}", "is_deleted": 0, "updated_at": cap_nhat,
        })

    # ---- Cửa hàng ----
    cua_hang = []
    if nguon == "csv":
        # Cửa hàng 0 = kênh Online, dùng chung id cho mọi nguồn (xem store_id_expr).
        # Chỉ đặt ở CSV để không có 2 dòng cùng id từ 2 nguồn.
        cua_hang.append({"store_key": 0, "country": "Online", "state": "Online", "square_meters": 0,
                         "open_date": "2010-01-01", "is_deleted": 0, "updated_at": cap_nhat})
    for i in range(SO_CUA_HANG[nguon]):
        qg = QUOC_GIA[i % len(QUOC_GIA)]
        cua_hang.append({"store_key": dau + i, "country": qg[0], "state": qg[3],
                         "square_meters": 300 + 100 * i, "open_date": "2015-01-01",
                         "is_deleted": 0, "updated_at": cap_nhat})

    # ---- Sản phẩm ----
    san_pham = []
    for i in range(SO_SAN_PHAM[nguon]):
        nh = NGANH_HANG[i % len(NGANH_HANG)]
        gia_von = round(10 + rnd.random() * 400, 2)
        gia_ban = round(gia_von * 1.5, 2)
        san_pham.append({"product_key": dau + i, "product_name": f"San Pham Thu {nguon} {i}",
                         "brand": THUONG_HIEU[i % len(THUONG_HIEU)], "color": MAU[i % len(MAU)],
                         "unit_cost_usd": gia_von, "unit_price_usd": gia_ban,
                         "subcategory_key": nh[2], "subcategory": nh[3],
                         "category_key": nh[0], "category": nh[1], "is_deleted": 0, "updated_at": cap_nhat})

    return {"customers": khach, "stores": cua_hang, "products": san_pham}


def sinh_ban_hang(nguon, rnd, so_dong, so_don_dau, ngay, ma_cua_hang):
    """Sinh dòng bán hàng hợp lệ: mọi khoá ngoại trỏ tới khách/cửa hàng/sản phẩm TỐT của cùng nguồn."""
    dau = KHOA_DAU[nguon]
    dong = []
    so_don = so_don_dau
    while len(dong) < so_dong:
        so_don += 1
        cua_hang = rnd.choice(ma_cua_hang)
        khach = dau + rnd.randrange(SO_KHACH[nguon])
        so_dong_trong_don = 1 + rnd.randrange(3)
        for line in range(1, so_dong_trong_don + 1):
            if len(dong) >= so_dong:
                break
            dong.append({
                "order_number": f"{nguon[0].upper()}{so_don}", "line_item": line,
                "order_date": ngay,
                # Đơn Online (cửa hàng 0) mới có ngày giao
                "delivery_date": ngay if cua_hang == 0 else "",
                "customer_key": khach, "store_key": cua_hang,
                "product_key": dau + rnd.randrange(SO_SAN_PHAM[nguon]),
                "quantity": 1 + rnd.randrange(5), "is_deleted": 0, "updated_at": f"{ngay} 09:00:00",
            })
    return dong, so_don


def cai_dong_loi(nguon, bang):
    """Thêm các dòng lỗi CỐ Ý. Trả về danh sách (bảng, mã DQ, mô tả) để ghi vào kỳ vọng."""
    cap_nhat = f"{NGAY_DOT1} 08:00:00"
    loi = []
    if nguon == "oracle":
        bang["customers"].append({"customer_key": 9001, "gender": "Male", "name": None, "city": "Austin",
                                  "state_code": "TX", "state": "Texas", "zip_code": "78701",
                                  "country": "United States", "continent": "North America",
                                  "birthday": "1990-01-01", "is_deleted": 0, "updated_at": cap_nhat})
        loi.append(("customers", "DQ-01", "name NULL"))
        bang["stores"].append({"store_key": 9003, "country": "Germany", "state": "Berlin", "square_meters": 0,
                               "open_date": "2015-01-01", "is_deleted": 0, "updated_at": cap_nhat})
        loi.append(("stores", "DQ-02", "cua hang IN_STORE co square_meters = 0"))
        mau_sp = dict(bang["products"][0])
        bang["products"].append({**mau_sp, "product_key": 9005, "unit_price_usd": 0})
        # Giá bán 0 < giá vốn -> vi phạm CẢ DQ-02 (giá <= 0) LẪN DQ-03 (giá vốn > giá bán):
        # silver ghi 1 dòng quarantine với mã "DQ-02,DQ-03" (kiểm tra luôn ca nhiều luật cùng lúc)
        loi.append(("products", "DQ-02,DQ-03", "unit_price_usd = 0 (dong thoi gia von > gia ban)"))
        bang["products"].append({**mau_sp, "product_key": 9006, "unit_cost_usd": 500, "unit_price_usd": 100})
        loi.append(("products", "DQ-03", "unit_cost_usd > unit_price_usd"))
    else:
        bang["customers"].append({**bang["customers"][0], "customer_key": 9002, "name": None})
        loi.append(("customers", "DQ-01", "name rong"))
        # Dòng TRÙNG khoá: cùng customer_key 5001, cập nhật sau -> dedup giữ bản mới nhất
        bang["customers"].append({**bang["customers"][0], "name": "Khach Thu csv 0 (ban moi)",
                                  "updated_at": f"{NGAY_DOT1} 10:00:00"})
        loi.append(("customers", "TRUNG", "customer_key 5001 xuat hien 2 lan"))
        bang["stores"].append({"store_key": 9004, "country": "France", "state": None, "square_meters": 500,
                               "open_date": "2015-01-01", "is_deleted": 0, "updated_at": cap_nhat})
        loi.append(("stores", "DQ-01", "state rong"))
        bang["products"].append({**bang["products"][0], "product_key": 9007, "category": None})
        loi.append(("products", "DQ-01", "category rong"))
    return loi


def cai_dong_ban_loi(nguon, ban):
    """Dòng bán hàng lỗi cố ý (đợt 1)."""
    mau = dict(ban[0])
    loi = []
    if nguon == "oracle":
        ban.append({**mau, "order_number": "OLOI1", "line_item": 1, "quantity": 0})
        loi.append(("sales", "DQ-02", "quantity = 0"))
        ban.append({**mau, "order_number": "OLOI2", "line_item": 1, "customer_key": 99999})
        loi.append(("sales", "DQ-05", "customer_key khong ton tai"))
        ban.append({**mau, "order_number": "OLOI3", "line_item": 1, "product_key": 9005})
        loi.append(("sales", "DQ-05", "product_key tro toi san pham bi quarantine"))
    else:
        ban.append({**mau, "order_number": "CLOI1", "line_item": 1, "order_date": None})
        loi.append(("sales", "DQ-01", "order_date rong"))
        ban.append({**mau, "order_number": "CLOI2", "line_item": 1, "store_key": 88888})
        loi.append(("sales", "DQ-05", "store_key khong ton tai"))
    return loi


# ---------------------------------------------------------------
# Ghi file
# ---------------------------------------------------------------
COT = {
    "customers": ["customer_key", "gender", "name", "city", "state_code", "state", "zip_code",
                  "country", "continent", "birthday", "is_deleted", "updated_at"],
    "stores": ["store_key", "country", "state", "square_meters", "open_date", "is_deleted", "updated_at"],
    "products": ["product_key", "product_name", "brand", "color", "unit_cost_usd", "unit_price_usd",
                 "subcategory_key", "subcategory", "category_key", "category", "is_deleted", "updated_at"],
    "sales": ["order_number", "line_item", "order_date", "delivery_date", "customer_key", "store_key",
              "product_key", "quantity", "is_deleted", "updated_at"],
}
COT_NGAY = {"birthday", "open_date", "order_date", "delivery_date"}
COT_CHU = {"gender", "name", "city", "state_code", "state", "zip_code", "country", "continent",
           "product_name", "brand", "color", "subcategory", "category", "order_number"}

DDL_ORACLE = """
CREATE TABLE customers (
    "customer_key" NUMBER(10) PRIMARY KEY, "gender" VARCHAR2(20), "name" VARCHAR2(100),
    "city" VARCHAR2(80), "state_code" VARCHAR2(8), "state" VARCHAR2(80),
    "zip_code" VARCHAR2(16), "country" VARCHAR2(80), "continent" VARCHAR2(80),
    "birthday" DATE, "is_deleted" NUMBER(1), "updated_at" TIMESTAMP(6)
);
CREATE TABLE stores (
    "store_key" NUMBER(10) PRIMARY KEY, "country" VARCHAR2(80), "state" VARCHAR2(80),
    "square_meters" NUMBER(10,2), "open_date" DATE, "is_deleted" NUMBER(1),
    "updated_at" TIMESTAMP(6)
);
CREATE TABLE products (
    "product_key" NUMBER(10) PRIMARY KEY, "product_name" VARCHAR2(100), "brand" VARCHAR2(80),
    "color" VARCHAR2(40), "unit_cost_usd" NUMBER(18,2), "unit_price_usd" NUMBER(18,2),
    "subcategory_key" NUMBER(10), "subcategory" VARCHAR2(80), "category_key" NUMBER(10),
    "category" VARCHAR2(80), "is_deleted" NUMBER(1), "updated_at" TIMESTAMP(6)
);
CREATE TABLE sales (
    "order_number" VARCHAR2(30), "line_item" NUMBER(10), "order_date" DATE,
    "delivery_date" DATE, "customer_key" NUMBER(10), "store_key" NUMBER(10),
    "product_key" NUMBER(10), "quantity" NUMBER(10), "is_deleted" NUMBER(1),
    "updated_at" TIMESTAMP(6), PRIMARY KEY ("order_number", "line_item")
);
"""


def gia_tri_sql(cot, v):
    """Đổi 1 giá trị Python thành chữ SQL Oracle."""
    if v is None or v == "":
        return "NULL"
    if cot == "updated_at":
        return f"TIMESTAMP '{v}'"
    if cot in COT_NGAY:
        return f"DATE '{v}'"
    if cot in COT_CHU:
        return "'" + str(v).replace("'", "''") + "'"
    return str(v)


def ghi_sql_insert(f, bang, dong_list):
    for d in dong_list:
        gia_tri = ", ".join(gia_tri_sql(c, d[c]) for c in COT[bang])
        f.write(f"INSERT INTO {bang} VALUES ({gia_tri});\n")


def ghi_csv(duong_dan, bang, dong_list):
    """CSV không có cột is_deleted (giống nguồn CSV thật: bronze tự gán is_deleted = false)."""
    os.makedirs(os.path.dirname(duong_dan), exist_ok=True)
    cot = [c for c in COT[bang] if c != "is_deleted"]
    with open(duong_dan, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(cot)
        for d in dong_list:
            w.writerow(["" if d[c] is None else d[c] for c in cot])


def main():
    p = argparse.ArgumentParser(description="Sinh bo du lieu thu cho stack kiem thu")
    p.add_argument("--ra", default="infrastructure/testdata/sinh-ra", help="thu muc ghi ket qua")
    p.add_argument("--dot2", action="store_true", help="sinh them dot 2 (kiem tra nap tang dan)")
    tham_so = p.parse_args()

    rnd = random.Random(20261201)  # hạt giống cố định -> lần nào chạy cũng ra cùng dữ liệu
    ky_vong = {"ngay_dot1": NGAY_DOT1, "bang": {}, "dong_loi": []}
    du_lieu = {}
    so_don_cuoi = {}

    for nguon in ("oracle", "csv"):
        bang = sinh_mot_nguon(nguon, rnd)
        ma_cua_hang = [c["store_key"] for c in bang["stores"]]
        if nguon == "oracle":
            ma_cua_hang.append(0)  # Oracle cũng bán Online, trỏ tới cửa hàng 0 của CSV (id dùng chung)
        ban, so_don_cuoi[nguon] = sinh_ban_hang(nguon, rnd, SO_DONG_BAN[nguon], 100000, NGAY_DOT1, ma_cua_hang)
        bang["sales"] = ban

        # Lưu số dòng TỐT và tổng quantity trước khi cài dòng lỗi
        for ten, dong_list in bang.items():
            muc = ky_vong["bang"].setdefault(ten, {})
            muc[nguon] = {"silver_tot": len(dong_list)}
        ky_vong["bang"]["sales"][nguon]["tong_quantity_tot"] = sum(d["quantity"] for d in ban)

        loi = cai_dong_loi(nguon, bang) + cai_dong_ban_loi(nguon, bang["sales"])
        for ten_bang, ma, mo_ta in loi:
            ky_vong["dong_loi"].append({"bang": ten_bang, "nguon": nguon, "ma": ma, "mo_ta": mo_ta})
        for ten, dong_list in bang.items():
            muc = ky_vong["bang"][ten][nguon]
            muc["bronze"] = len(dong_list)
            muc["quarantine"] = sum(1 for x in loi if x[0] == ten and x[1] != "TRUNG")
            muc["bi_loai_do_trung"] = sum(1 for x in loi if x[0] == ten and x[1] == "TRUNG")
        du_lieu[nguon] = bang

    # ---- Ghi Oracle seed (đợt 1) ----
    thu_muc_oracle = os.path.join(tham_so.ra, "oracle-init")
    os.makedirs(thu_muc_oracle, exist_ok=True)
    with open(os.path.join(thu_muc_oracle, "01-nguon-thu.sql"), "w", encoding="utf-8") as f:
        f.write("-- SINH TU DONG boi infrastructure/testdata/sinh_du_lieu_thu.py. DU LIEU GIA, CHI DUNG CHO STACK THU.\n")
        f.write("WHENEVER SQLERROR EXIT SQL.SQLCODE\n")
        f.write("ALTER SESSION SET CONTAINER = XEPDB1;\n")
        f.write("ALTER SESSION SET CURRENT_SCHEMA = LAKEHOUSE;\n")
        f.write(DDL_ORACLE)
        for ten in ("customers", "stores", "products", "sales"):
            ghi_sql_insert(f, ten, du_lieu["oracle"][ten])
        f.write("COMMIT;\n")

    # ---- Ghi CSV (đợt 1) ----
    for ten in ("customers", "stores", "products", "sales"):
        ghi_csv(os.path.join(tham_so.ra, "data", ten, f"{NGAY_DOT1}.csv"), ten, du_lieu["csv"][ten])

    # ---- Đợt 2: chỉ thêm đơn hàng mới (kiểm tra nạp tăng dần) ----
    if tham_so.dot2:
        ky_vong["ngay_dot2"] = NGAY_DOT2
        ky_vong["dot2"] = {}
        for nguon in ("oracle", "csv"):
            ma_cua_hang = [c["store_key"] for c in du_lieu[nguon]["stores"] if c["store_key"] < 9000]
            ban2, _ = sinh_ban_hang(nguon, rnd, SO_DONG_BAN_DOT2[nguon], so_don_cuoi[nguon], NGAY_DOT2, ma_cua_hang)
            ky_vong["dot2"][nguon] = {"sales_moi": len(ban2), "tong_quantity": sum(d["quantity"] for d in ban2)}
            if nguon == "oracle":
                with open(os.path.join(tham_so.ra, "oracle-dot2.sql"), "w", encoding="utf-8") as f:
                    f.write("WHENEVER SQLERROR EXIT SQL.SQLCODE\n")
                    f.write("ALTER SESSION SET CONTAINER = XEPDB1;\n")
                    f.write("ALTER SESSION SET CURRENT_SCHEMA = LAKEHOUSE;\n")
                    ghi_sql_insert(f, "sales", ban2)
                    f.write("COMMIT;\nEXIT SUCCESS\n")
            else:
                ghi_csv(os.path.join(tham_so.ra, "data", "sales", f"{NGAY_DOT2}.csv"), "sales", ban2)

    with open(os.path.join(tham_so.ra, "ky_vong.json"), "w", encoding="utf-8") as f:
        json.dump(ky_vong, f, ensure_ascii=False, indent=2)
    print(json.dumps(ky_vong, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

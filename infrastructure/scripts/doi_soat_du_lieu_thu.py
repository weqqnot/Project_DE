"""
=====================================================================
ĐỐI SOÁT DỮ LIỆU THỬ: KẾT QUẢ THẬT TRONG LAKEHOUSE vs KỲ VỌNG (CHỈ ĐỌC)
=====================================================================
So số liệu Bronze / Silver / Quarantine / Gold trên stack thử với file
ky_vong.json do infrastructure/testdata/sinh_du_lieu_thu.py sinh ra.

Kiểm tra cho từng bảng, từng nguồn (oracle / csv):
  - Số dòng Bronze, Silver (bản hiện hành), Quarantine đúng kỳ vọng
  - Đầy đủ: Bronze = Silver + Quarantine + số dòng bị loại do trùng
  - Mã lỗi DQ trong Quarantine đúng loại đã cài
  - Không trùng khoá ở Silver và Gold; cột bắt buộc ở Silver không NULL
  - Gold = Silver (số dòng theo nguồn, tổng quantity của fact_sales)

Cách chạy (trong thư mục worktree của stack thử):
    python infrastructure/scripts/doi_soat_du_lieu_thu.py --project lakehouse_test
    python infrastructure/scripts/doi_soat_du_lieu_thu.py --project lakehouse_test --dot2   # sau khi nạp đợt 2
Mã thoát: 0 = mọi mục khớp, 1 = có mục lệch.
=====================================================================
"""
import argparse
import json
import subprocess
import sys

# Cột khoá và cột bắt buộc ở Silver, theo src/transform/tables/*.py (luật not_null)
KHOA_SILVER = {"customers": "customer_id", "stores": "store_id", "products": "product_id", "sales": "sales_line_id"}
BAT_BUOC = {
    "customers": ["customer_code", "name"],
    "stores": ["store_code", "country", "state"],
    "products": ["product_code", "product_name", "unit_cost_usd", "unit_price_usd", "category"],
    "sales": ["order_number", "line_item", "order_date", "quantity", "customer_id", "store_id", "product_id"],
}
SCD2 = {"customers", "stores", "products"}  # bảng có nhiều phiên bản -> chỉ đếm dòng is_current
GOLD_CUA = {"customers": "dim_customers", "stores": "dim_stores", "products": "dim_products", "sales": "fact_sales"}

# Đoạn Python chạy trong airflow-scheduler: HTTPS + airflow_service (chỉ đọc) + CA
TRINO_TRONG_CONTAINER = r'''
import json, os, sys
import trino
k = json.loads(os.environ["AIRFLOW_CONN_TRINO_DEFAULT"])
conn = trino.dbapi.connect(host=k["host"], port=k["port"], user=k["login"], http_scheme="https",
    auth=trino.auth.BasicAuthentication(k["login"], k["password"]),
    verify=os.environ["TRINO_CA_CERT"], request_timeout=120)
ra = []
for cau in json.loads(sys.stdin.read()):
    try:
        cur = conn.cursor()
        cur.execute(cau)
        ra.append(cur.fetchall())
    except Exception as loi:  # 1 câu lỗi (vd bảng không tồn tại) không làm dừng cả lượt đối soát
        ra.append({"loi": str(loi)[:200]})
print(json.dumps(ra, default=str))
'''

ket_qua = []


def ghi(ten, dat, ghi_chu):
    ket_qua.append((ten, dat))
    print(f"[{'KHOP' if dat else 'LECH'}] {ten}: {ghi_chu}", flush=True)


def hoi(project, danh_sach_sql):
    """Gửi nhiều câu SELECT 1 lần (qua stdin), trả về danh sách kết quả."""
    kq = subprocess.run(["docker", "compose", "-p", project, "exec", "-T", "airflow-scheduler",
                         "python", "-c", TRINO_TRONG_CONTAINER],
                        input=json.dumps(danh_sach_sql), capture_output=True, text=True,
                        encoding="utf-8", timeout=600)
    if kq.returncode != 0:
        print(kq.stdout[-500:], kq.stderr[-1500:])
        sys.exit(2)
    return json.loads(kq.stdout.strip().splitlines()[-1])


def main():
    p = argparse.ArgumentParser(description="Doi soat du lieu thu voi ky vong")
    p.add_argument("--project", required=True)
    p.add_argument("--ky-vong", default="infrastructure/testdata/sinh-ra/ky_vong.json")
    p.add_argument("--dot2", action="store_true", help="da nap dot 2 (cong them don hang moi vao ky vong)")
    tham_so = p.parse_args()
    kv = json.load(open(tham_so.ky_vong, encoding="utf-8"))

    # Kỳ vọng cho sales sau đợt 2: cộng thêm đơn hàng mới (đều là dòng tốt)
    if tham_so.dot2:
        for nguon, them in kv["dot2"].items():
            muc = kv["bang"]["sales"][nguon]
            muc["bronze"] += them["sales_moi"]
            muc["silver_tot"] += them["sales_moi"]
            muc["tong_quantity_tot"] += them["tong_quantity"]

    # ---- Gom mọi câu SQL, gửi 1 lần ----
    cau = []
    for bang in KHOA_SILVER:
        loc = " WHERE is_current" if bang in SCD2 else ""
        khoa = KHOA_SILVER[bang]
        cau.append(f"SELECT _source_system, count(*) FROM iceberg.bronze.{bang} GROUP BY 1")
        cau.append(f"SELECT _source_system, count(*) FROM iceberg.silver.{bang}{loc} GROUP BY 1")
        cau.append(f"SELECT _source_system, _error_code, count(*) FROM iceberg.quarantine.silver_rejects "
                   f"WHERE table_rejects = '{bang}' GROUP BY 1, 2")
        cau.append(f"SELECT count(*) FROM (SELECT {khoa} FROM iceberg.silver.{bang}{loc} "
                   f"GROUP BY {khoa} HAVING count(*) > 1)")
        dk_null = " OR ".join(f"{c} IS NULL" for c in BAT_BUOC[bang])
        cau.append(f"SELECT count(*) FROM iceberg.silver.{bang}{loc} {'AND' if loc else 'WHERE'} ({dk_null})")
        gold = GOLD_CUA[bang]
        cau.append(f"SELECT _source_system, count(*) FROM iceberg.gold.{gold} GROUP BY 1")
        cau.append(f"SELECT count(*) FROM (SELECT {khoa} FROM iceberg.gold.{gold} GROUP BY {khoa} HAVING count(*) > 1)")
    cau.append("SELECT _source_system, sum(quantity) FROM iceberg.silver.sales GROUP BY 1")
    cau.append("SELECT _source_system, sum(quantity) FROM iceberg.gold.fact_sales GROUP BY 1")
    kq = hoi(tham_so.project, cau)

    # ---- So sánh ----
    i = 0
    for bang in KHOA_SILVER:
        bronze, silver, quarantine, trung_silver, so_null, gold, trung_gold = kq[i:i + 7]
        i += 7
        # Câu nào lỗi (trả về {"loi": ...}) thì in lý do và coi như không có dữ liệu -> mục đó LỆCH
        for ten_cau, gia_tri in (("bronze", bronze), ("silver", silver), ("quarantine", quarantine),
                                 ("trung silver", trung_silver), ("null", so_null),
                                 (GOLD_CUA[bang], gold), ("trung gold", trung_gold)):
            if isinstance(gia_tri, dict):
                print(f"      (truy van {bang}/{ten_cau} loi: {gia_tri['loi'][:150]})")
        rong = lambda x, mac_dinh: mac_dinh if isinstance(x, dict) else x
        bronze, silver, gold = dict(rong(bronze, [])), dict(rong(silver, [])), dict(rong(gold, []))
        quarantine = rong(quarantine, [])
        trung_silver, so_null, trung_gold = rong(trung_silver, [[-1]]), rong(so_null, [[-1]]), rong(trung_gold, [[-1]])
        q_theo_nguon = {}
        ma_loi = {}
        for nguon, ma, so in quarantine:
            q_theo_nguon[nguon] = q_theo_nguon.get(nguon, 0) + so
            ma_loi.setdefault(nguon, []).extend([ma] * so)  # mỗi dòng lỗi tính 1 lần

        for nguon in ("oracle", "csv"):
            k = kv["bang"][bang][nguon]
            b, s, q = bronze.get(nguon, 0), silver.get(nguon, 0), q_theo_nguon.get(nguon, 0)
            ghi(f"{bang}/{nguon} so dong", b == k["bronze"] and s == k["silver_tot"] and q == k["quarantine"],
                f"bronze {b}/{k['bronze']}, silver {s}/{k['silver_tot']}, quarantine {q}/{k['quarantine']} (thuc/ky vong)")
            ghi(f"{bang}/{nguon} day du", b == s + q + k["bi_loai_do_trung"],
                f"bronze {b} = silver {s} + quarantine {q} + trung {k['bi_loai_do_trung']}")
            ma_ky_vong = sorted(x["ma"] for x in kv["dong_loi"]
                                if x["bang"] == bang and x["nguon"] == nguon and x["ma"] != "TRUNG")
            ma_thuc = sorted(ma_loi.get(nguon, []))
            ghi(f"{bang}/{nguon} ma loi DQ", ma_thuc == ma_ky_vong, f"thuc {ma_thuc}, ky vong {ma_ky_vong}")
            ghi(f"{bang}/{nguon} gold = silver", gold.get(nguon, 0) == s,
                f"{GOLD_CUA[bang]} {gold.get(nguon, 0)} vs silver {s}")
        ghi(f"{bang} khong trung khoa", trung_silver[0][0] == 0 and trung_gold[0][0] == 0,
            f"silver trung {trung_silver[0][0]}, gold trung {trung_gold[0][0]}")
        ghi(f"{bang} cot bat buoc khong NULL", so_null[0][0] == 0, f"{so_null[0][0]} dong NULL o {BAT_BUOC[bang]}")

    tong_silver = dict(kq[i]) if not isinstance(kq[i], dict) else {}
    tong_gold = dict(kq[i + 1]) if not isinstance(kq[i + 1], dict) else {}
    for nguon in ("oracle", "csv"):
        ky_vong = kv["bang"]["sales"][nguon]["tong_quantity_tot"]
        ghi(f"sales/{nguon} tong quantity", tong_silver.get(nguon) == ky_vong == tong_gold.get(nguon),
            f"silver {tong_silver.get(nguon)}, gold {tong_gold.get(nguon)}, ky vong {ky_vong}")

    so_khop = sum(1 for _, dat in ket_qua if dat)
    print(f"\nKET QUA DOI SOAT: {so_khop}/{len(ket_qua)} khop")
    sys.exit(0 if so_khop == len(ket_qua) else 1)


if __name__ == "__main__":
    main()

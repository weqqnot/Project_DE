"""
=====================================================================
NGHIỆM THU HẠ TẦNG DATA PLATFORM BẰNG MỘT LỆNH (CHỈ ĐỌC)
=====================================================================
Cách chạy (từ thư mục gốc repo, stack đang chạy):

    python infrastructure/scripts/platform_check.py
    python infrastructure/scripts/platform_check.py --project lakehouse_test   # stack thử

Script CHỈ ĐỌC: chỉ chạy SELECT / SHOW / GET, không tạo, sửa hay xoá dữ liệu.
(Các phép thử có GHI hoặc cố ý gây lỗi nằm ở platform_check_ephemeral.py,
 chỉ được chạy trên stack thử.)

Mỗi mục in ra một trong 3 kết quả:
  PASS : đạt
  FAIL : hệ thống KHÔNG đạt (đã đo được và sai)
  LOI  : không đo được (hết thời gian, thiếu công cụ...) -> phải xem lại, KHÔNG coi là đạt
Mã thoát: 0 = mọi mục PASS | 1 = có mục FAIL | 2 = không có FAIL nhưng có mục LOI.

Các mục kiểm tra (theo checklist đề bài trang 13):
  1. Đủ service; service chạy dài đều healthy; service chạy 1 lần thoát mã 0
  2. MinIO có bucket lakehouse + bật versioning
  3. Iceberg REST catalog trả lời và có namespace gold
  4. Spark có worker ALIVE
  5. Trino: HTTPS + CA đọc được 5 bảng gold (số dòng > 0)
  6. Trino: tài khoản dịch vụ airflow_service bị chặn catalog oracle
  7. Trino: thiếu CA thì bị từ chối (TLS thật sự được kiểm)
  8. Superset SQL Lab chạy được truy vấn gold; superset_service bị chặn oracle
  9. Bản sao lưu Postgres mới nhất chưa quá 36 giờ
 10. Chứng chỉ TLS của Trino (server + CA) còn hạn > 30 ngày
 11. Docker được cấp đủ RAM (>= 7.5 GB)
 12. Log Airflow chưa phình (< 1 GB)
 13. Oracle nguồn: user ứng dụng đăng nhập được và có đủ 4 bảng nguồn
=====================================================================
"""
import argparse
import http.cookiejar
import json
import random
import string
import subprocess
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone

# Service chạy 1 lần rồi thoát (thoát mã 0 là đúng)
SERVICE_CHAY_MOT_LAN = {"trino-auth-init", "minio-init", "airflow-init", "superset-init", "airflow-log-cleanup"}
BANG_GOLD = ["fact_sales", "dim_customers", "dim_products", "dim_stores", "dim_date"]
THOI_GIAN_CHO = 60  # giây tối đa cho mỗi lệnh (đổi bằng --timeout)

ket_qua = []  # danh sách (tên mục, PASS/FAIL/LOI, ghi chú)


# ---------------------------------------------------------------
# Hàm tiện ích
# ---------------------------------------------------------------
def ghi(ten, trang_thai, ghi_chu):
    ket_qua.append((ten, trang_thai, ghi_chu))
    print(f"[{trang_thai}] {ten}: {ghi_chu}", flush=True)


def chay(lenh, gioi_han=None):
    """Chạy một lệnh, trả về (mã thoát, nội dung in ra). Hết giờ -> mã None."""
    try:
        kq = subprocess.run(lenh, capture_output=True, text=True, encoding="utf-8",
                            errors="replace", timeout=gioi_han or THOI_GIAN_CHO)
        return kq.returncode, (kq.stdout + kq.stderr).strip()
    except subprocess.TimeoutExpired:
        return None, f"het thoi gian sau {gioi_han or THOI_GIAN_CHO} giay"


def compose(*doi_so, gioi_han=None):
    """Gọi docker compose cho đúng project đang kiểm."""
    return chay(["docker", "compose", "-p", PROJECT, *doi_so], gioi_han)


def trong_container(service, lenh, gioi_han=None):
    """Chạy lệnh bên trong 1 service của project (không cần biết tên container)."""
    return compose("exec", "-T", service, *lenh, gioi_han=gioi_han)


def doc_env(duong_dan):
    """Đọc file .env thành dict (chỉ dùng nội bộ, KHÔNG in ra)."""
    bien = {}
    try:
        with open(duong_dan, encoding="utf-8") as f:
            for dong in f:
                dong = dong.strip()
                if dong and not dong.startswith("#") and "=" in dong:
                    ten, gia_tri = dong.split("=", 1)
                    bien[ten.strip()] = gia_tri.strip().strip('"').strip("'")
    except OSError:
        pass
    return bien


def la_loi_phan_quyen(thong_bao):
    """True chỉ khi Trino CHẶN do phân quyền (rules.json), không phải do đăng nhập sai.
    Lưu ý: lỗi sai mật khẩu cũng có chữ "Access Denied: Invalid credentials" (HTTP 401),
    nên phải loại trừ trường hợp đó, nếu không mục kiểm tra sẽ PASS giả."""
    if "Invalid credentials" in thong_bao or "401" in thong_bao:
        return False
    return "Access Denied" in thong_bao and ("Cannot access catalog" in thong_bao or "Cannot " in thong_bao)


# Đoạn Python chạy BÊN TRONG airflow-scheduler, gọi Trino bằng lối chuẩn:
# HTTPS 8443 + tài khoản airflow_service (Connection trino_default) + CA ở TRINO_CA_CERT.
# Đầu vào: danh sách câu SQL (JSON) và cách xác minh chứng chỉ ("ca" hoặc "khong_ca").
# Đầu ra: 1 dòng JSON [{"ok": true, "dong": [...]} | {"ok": false, "loi": "..."}]
# Không in mật khẩu. DAG nào cần đọc Trino có thể chép cách gọi này.
TRINO_TRONG_CONTAINER = r'''
import json, os, sys
import trino
ket_noi = json.loads(os.environ["AIRFLOW_CONN_TRINO_DEFAULT"])
cach_xac_minh = os.environ["TRINO_CA_CERT"] if sys.argv[2] == "ca" else True
conn = trino.dbapi.connect(
    host=ket_noi["host"], port=ket_noi["port"], user=ket_noi["login"],
    http_scheme="https",
    auth=trino.auth.BasicAuthentication(ket_noi["login"], ket_noi["password"]),
    verify=cach_xac_minh, request_timeout=60,
)
ra = []
for cau in json.loads(sys.argv[1]):
    try:
        cur = conn.cursor()
        cur.execute(cau)
        ra.append({"ok": True, "dong": cur.fetchall()})
    except Exception as loi:
        ra.append({"ok": False, "loi": type(loi).__name__ + ": " + str(loi)[:300]})
print(json.dumps(ra, default=str))
'''


def hoi_trino(danh_sach_sql, cach_xac_minh="ca"):
    """Trả về danh sách kết quả cho từng câu, hoặc None nếu không gọi được."""
    ma, out = trong_container("airflow-scheduler",
                              ["python", "-c", TRINO_TRONG_CONTAINER, json.dumps(danh_sach_sql), cach_xac_minh],
                              gioi_han=THOI_GIAN_CHO * 3)
    dong_cuoi = out.splitlines()[-1] if out else ""
    try:
        return json.loads(dong_cuoi)
    except ValueError:
        print(f"      (khong goi duoc Trino: {out[-200:]})")
        return None


# ---------------------------------------------------------------
# Các mục kiểm tra
# ---------------------------------------------------------------
def kiem_container():
    ten = "1. Service"
    ma, out = compose("config", "--services")
    if ma != 0:
        ghi(ten, "LOI", f"khong doc duoc docker-compose.yml: {out[-150:]}")
        return
    can_co = set(out.split())
    ma, out = compose("ps", "-a", "--format", "json")
    if ma != 0:
        ghi(ten, "LOI", out[-150:])
        return
    # Tuỳ phiên bản Compose: in 1 mảng JSON, hoặc mỗi dòng 1 object JSON
    if out.startswith("["):
        danh_sach = json.loads(out)
    else:
        danh_sach = [json.loads(dong) for dong in out.splitlines() if dong.startswith("{")]
    dang_co = {c["Service"]: c for c in danh_sach}
    loi = []
    for service in sorted(can_co):
        c = dang_co.get(service)
        if c is None:
            loi.append(f"{service} (khong co container)")
        elif service in SERVICE_CHAY_MOT_LAN:
            if not (c["State"] == "exited" and c["ExitCode"] == 0):
                loi.append(f"{service} ({c['Status']})")
        elif not (c["State"] == "running" and c.get("Health") == "healthy"):
            loi.append(f"{service} ({c['Status']})")
    so_khoe = len(can_co) - len(loi)
    ghi(ten, "PASS" if not loi else "FAIL",
        f"{so_khoe}/{len(can_co)} dung trang thai" + (f"; sai: {', '.join(loi)}" if loi else ""))


def kiem_minio():
    ten = "2. MinIO bucket lakehouse"
    lenh = ('mc --config-dir /tmp/mcs-check alias set c http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null'
            ' && mc --config-dir /tmp/mcs-check version info c/lakehouse; ma=$?; rm -rf /tmp/mcs-check; exit $ma')
    ma, out = trong_container("minio", ["sh", "-c", lenh])
    if ma is None:
        ghi(ten, "LOI", out)
    elif ma == 0 and "versioning is enabled" in out:
        ghi(ten, "PASS", "co bucket, versioning bat")
    else:
        ghi(ten, "FAIL", out[-150:])


def kiem_iceberg_rest():
    ten = "3. Iceberg REST catalog"
    ma, out = trong_container("airflow-scheduler",
                              ["curl", "-s", "-m", "10", "http://iceberg-rest:8181/v1/namespaces"])
    if ma is None:
        ghi(ten, "LOI", out)
        return
    try:
        namespaces = [n[0] for n in json.loads(out)["namespaces"]]
        ghi(ten, "PASS" if "gold" in namespaces else "FAIL", f"namespace: {', '.join(sorted(namespaces))}")
    except (ValueError, KeyError):
        ghi(ten, "FAIL", f"tra loi la: {out[-150:]}")


def kiem_spark():
    ten = "4. Spark worker"
    ma, out = trong_container("airflow-scheduler", ["curl", "-s", "-m", "10", "http://spark-master:8080/json/"])
    if ma is None:
        ghi(ten, "LOI", out)
        return
    try:
        workers = [w for w in json.loads(out).get("workers", []) if w.get("state") == "ALIVE"]
        ghi(ten, "PASS" if workers else "FAIL", f"{len(workers)} worker ALIVE")
    except ValueError:
        ghi(ten, "FAIL", "khong doc duoc trang thai Spark master")


def kiem_trino():
    # 5. Đọc 5 bảng gold qua HTTPS + CA
    ten = "5. Trino doc gold (HTTPS + CA)"
    cau_dem = [f"SELECT count(*) FROM iceberg.gold.{b}" for b in BANG_GOLD]
    kq = hoi_trino(cau_dem + ["SELECT 1 FROM oracle.information_schema.schemata LIMIT 1"], "ca")
    if kq is None:
        ghi(ten, "LOI", "khong goi duoc Trino tu airflow-scheduler")
    else:
        so_dong, loi = {}, []
        for bang, r in zip(BANG_GOLD, kq):
            if r["ok"]:
                so_dong[bang] = r["dong"][0][0]
                if so_dong[bang] <= 0:
                    loi.append(f"{bang} rong")
            else:
                loi.append(f"{bang}: {r['loi'][:80]}")
        ghi(ten, "PASS" if not loi else "FAIL",
            ", ".join(f"{b}={n}" for b, n in so_dong.items()) + (f"; loi: {'; '.join(loi)}" if loi else ""))

        # 7. Tài khoản dịch vụ không được đọc Oracle
        ten7 = "6. Trino chan airflow_service doc oracle"
        r = kq[-1]
        bi_chan = (not r["ok"]) and la_loi_phan_quyen(r["loi"])
        ghi(ten7, "PASS" if bi_chan else "FAIL",
            "bi chan dung (Access Denied)" if bi_chan else f"KHONG bi chan: {str(r)[:120]}")

    # 6. Không có CA -> phải bị từ chối vì chứng chỉ (chứng tỏ client thật sự xác minh TLS)
    ten6 = "7. Trino tu choi khi thieu CA"
    kq = hoi_trino(["SELECT 1"], "khong_ca")
    if kq is None:
        ghi(ten6, "LOI", "khong goi duoc Trino tu airflow-scheduler")
    else:
        r = kq[0]
        loi_tls = (not r["ok"]) and ("CERTIFICATE_VERIFY_FAILED" in r["loi"] or "SSLError" in r["loi"])
        ghi(ten6, "PASS" if loi_tls else "FAIL",
            "bi tu choi do chung chi (dung)" if loi_tls else f"khong bi tu choi: {str(r)[:120]}")


def kiem_superset(env):
    ten = "8. Superset SQL Lab"
    nguoi_dung = env.get("SUPERSET_ADMIN_USER")
    mat_khau = env.get("SUPERSET_ADMIN_PASSWORD")
    if not nguoi_dung or not mat_khau:
        ghi(ten, "LOI", "thieu SUPERSET_ADMIN_USER / SUPERSET_ADMIN_PASSWORD trong file env")
        return
    ma, out = compose("port", "superset", "8088")
    if ma != 0 or ":" not in out:
        ghi(ten, "LOI", f"khong tim thay cong Superset: {out[-100:]}")
        return
    goc = "http://127.0.0.1:" + out.strip().rsplit(":", 1)[1]

    # Trình duyệt mini: giữ cookie phiên (Superset cần cookie + CSRF token cho lệnh POST)
    trinh_duyet = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def goi(phuong_thuc, duong, du_lieu=None, them_header=None):
        header = {"Content-Type": "application/json", "Referer": goc}
        header.update(them_header or {})
        noi_dung = json.dumps(du_lieu).encode() if du_lieu is not None else None
        yeu_cau = urllib.request.Request(goc + duong, data=noi_dung, headers=header, method=phuong_thuc)
        try:
            with trinh_duyet.open(yeu_cau, timeout=THOI_GIAN_CHO) as tra_loi:
                return tra_loi.status, json.loads(tra_loi.read() or b"{}")
        except urllib.error.HTTPError as loi:
            try:
                return loi.code, json.loads(loi.read() or b"{}")
            except ValueError:
                return loi.code, {}

    try:
        ma_http, kq = goi("POST", "/api/v1/security/login",
                          {"username": nguoi_dung, "password": mat_khau, "provider": "db", "refresh": False})
        if ma_http != 200:
            ghi(ten, "FAIL", f"dang nhap Superset that bai (HTTP {ma_http})")
            return
        xac_thuc = {"Authorization": "Bearer " + kq["access_token"]}
        _, kq = goi("GET", "/api/v1/security/csrf_token/", them_header=xac_thuc)
        xac_thuc["X-CSRFToken"] = kq["result"]

        _, kq = goi("GET", "/api/v1/database/?q=(page_size:100)", them_header=xac_thuc)
        csdl_trino = [d for d in kq.get("result", []) if d.get("backend") == "trino"]
        if not csdl_trino:
            ghi(ten, "FAIL", "Superset chua co ket noi Trino (xem docs/dung-may-moi.md buoc 8)")
            return
        ma_csdl = csdl_trino[0]["id"]

        def sql_lab(cau):
            ma_phien = "".join(random.choice(string.ascii_lowercase) for _ in range(10))
            return goi("POST", "/api/v1/sqllab/execute/", {
                "database_id": ma_csdl, "sql": cau, "runAsync": False, "schema": "gold",
                "tab": "platform_check", "client_id": ma_phien, "queryLimit": 10,
                "select_as_cta": False, "ctas_method": "TABLE", "json": True,
            }, them_header=xac_thuc)

        # Lưu ý: Trino không cho current_user đứng chung câu với count(*) -> tách 2 câu
        _, kq_ai = sql_lab("SELECT current_user AS nguoi_dung")
        ai = (kq_ai.get("data") or [{}])[0].get("nguoi_dung", "?")
        ma_http, kq = sql_lab("SELECT count(*) AS so_dong FROM iceberg.gold.fact_sales")
        dong = kq.get("data") or []
        doc_duoc = ma_http == 200 and dong and dong[0].get("so_dong", 0) > 0
        ma_http2, kq2 = sql_lab("SELECT 1 FROM oracle.information_schema.schemata LIMIT 1")
        bi_chan = ma_http2 != 200 and la_loi_phan_quyen(json.dumps(kq2))
        if doc_duoc and bi_chan:
            ghi(ten, "PASS", f"{ai} doc fact_sales={dong[0]['so_dong']}; bi chan oracle (dung)")
        else:
            ghi(ten, "FAIL", f"doc gold: HTTP {ma_http} {str(dong or kq)[:100]} | oracle: HTTP {ma_http2} "
                             f"{'bi chan' if bi_chan else 'KHONG bi chan'}")
    except (urllib.error.URLError, OSError, KeyError, ValueError) as loi:
        ghi(ten, "LOI", f"{type(loi).__name__}: {str(loi)[:150]}")


def kiem_sao_luu():
    ten = "9. Sao luu Postgres < 36h"
    # Tìm thư mục sao lưu tự động (tên bắt đầu bằng năm, vd 20261208T010941Z) mới hơn 2160 phút
    lenh = ("ls -1t /backups | grep -E '^[0-9]{8}T[0-9]{6}Z$' | head -1;"
            " find /backups -maxdepth 1 -type d -name '2*Z' -mmin -2160 | wc -l")
    ma, out = trong_container("pg-backup", ["sh", "-c", lenh])
    if ma is None:
        ghi(ten, "LOI", out)
        return
    dong = out.splitlines()
    moi_nhat = dong[0] if len(dong) == 2 else "?"
    so_moi = int(dong[-1]) if dong and dong[-1].strip().isdigit() else 0
    ghi(ten, "PASS" if so_moi > 0 else "FAIL", f"ban moi nhat: {moi_nhat} ({so_moi} ban trong 36h)")


def doc_ngay_het_han(duong_dan_pem):
    """Đọc ngày hết hạn chứng chỉ bằng keytool (có sẵn trong image Trino). Trả về datetime hoặc chuỗi lỗi."""
    lenh = (f'awk "/BEGIN CERT/,/END CERT/{{print; if (/END CERT/) exit}}" {duong_dan_pem} > /tmp/c.pem'
            ' && keytool -printcert -file /tmp/c.pem | grep -i until; rm -f /tmp/c.pem')
    ma, out = trong_container("trino", ["sh", "-c", lenh])
    try:
        chuoi_ngay = out.split("until:")[-1].strip()            # "Thu Dec 02 21:38:11 GMT 2027"
        return datetime.strptime(chuoi_ngay, "%a %b %d %H:%M:%S %Z %Y")
    except ValueError:
        return f"khong doc duoc: {out[-100:]}"


def kiem_chung_chi():
    ten = "10. Chung chi TLS Trino"
    bay_gio = datetime.now(timezone.utc).replace(tzinfo=None)
    ghi_chu, con_lai_it_nhat = [], None
    for nhan, tep in (("server", "/run/trino-auth/tls/trino.pem"), ("CA", "/run/trino-auth/tls/ca.crt")):
        het_han = doc_ngay_het_han(tep)
        if isinstance(het_han, str):
            ghi(ten, "LOI", f"{nhan}: {het_han}")
            return
        con_lai = (het_han - bay_gio).days
        con_lai_it_nhat = con_lai if con_lai_it_nhat is None else min(con_lai_it_nhat, con_lai)
        ghi_chu.append(f"{nhan} con {con_lai} ngay (het han {het_han:%d/%m/%Y})")
    ghi(ten, "PASS" if con_lai_it_nhat > 30 else "FAIL", "; ".join(ghi_chu))


def kiem_ram():
    ten = "11. RAM cho Docker"
    ma, out = chay(["docker", "info", "--format", "{{.MemTotal}}"])
    if not out.isdigit():
        ghi(ten, "LOI", out[-100:])
        return
    gb = int(out) / 1024 ** 3
    ghi(ten, "PASS" if gb >= 7.5 else "FAIL",
        f"{gb:.1f} GB (toi thieu 7.5 GB, xem docs/platform/van-hanh-platform.md muc 2)")


def kiem_log_airflow():
    ten = "12. Dung luong log Airflow"
    ma, out = trong_container("airflow-scheduler", ["du", "-sm", "/opt/airflow/logs"])
    mb = int(out.split()[0]) if out and out.split()[0].isdigit() else -1
    if mb < 0:
        ghi(ten, "LOI", out[-100:])
    else:
        ghi(ten, "PASS" if mb < 1024 else "FAIL",
            f"{mb} MB (nguong 1024 MB; vuot thi chay: docker compose run --rm airflow-log-cleanup)")


def kiem_oracle():
    ten = "13. Oracle nguon"
    # Đăng nhập bằng user ứng dụng (biến APP_USER có sẵn trong container). Lệnh connect đi qua stdin
    # của sqlplus (printf là lệnh có sẵn của shell) -> mật khẩu không hiện trên danh sách tiến trình.
    # Bắt được ca "Oracle healthy nhưng khởi tạo hỏng, chưa có user ứng dụng".
    # Mật khẩu đặt trong ngoặc kép: mật khẩu có "@" (hợp lệ với Oracle) làm sqlplus tách sai chuỗi connect
    # -> ORA-12154 dù user vẫn đăng nhập được (gặp trên stack chính 08/12).
    lenh = ("printf 'connect %s/\"%s\"@//localhost/XEPDB1\n"
            "select %s||count(*) from user_tables where table_name in (%s);\nexit\n'"
            " \"$APP_USER\" \"$APP_USER_PASSWORD\" \"'SO_BANG='\" \"'CUSTOMERS','STORES','PRODUCTS','SALES'\""
            " | sqlplus -s -L /nolog")
    ma, out = trong_container("oracle-db", ["sh", "-c", lenh])
    if ma is None:
        ghi(ten, "LOI", out)
    elif "SO_BANG=4" in out:
        ghi(ten, "PASS", "user ung dung dang nhap duoc, du 4 bang nguon")
    elif "SO_BANG=" in out:
        ghi(ten, "FAIL", "user ung dung dang nhap duoc nhung thieu bang nguon: " + out.split("SO_BANG=")[1][:5].strip())
    else:
        loi = [d for d in out.splitlines() if "ORA-" in d]
        ghi(ten, "FAIL", "khong dang nhap duoc bang user ung dung: " + (loi[0][:120] if loi else out[-120:]))


# ---------------------------------------------------------------
# Chương trình chính
# ---------------------------------------------------------------
def main():
    global PROJECT, THOI_GIAN_CHO
    p = argparse.ArgumentParser(description="Nghiem thu ha tang (chi doc)")
    p.add_argument("--env-file", default=".env", help="file env cua stack (mac dinh .env)")
    p.add_argument("--project", help="ten project compose (mac dinh: COMPOSE_PROJECT_NAME trong file env)")
    p.add_argument("--timeout", type=int, default=60, help="so giay toi da cho moi lenh (mac dinh 60)")
    tham_so = p.parse_args()

    env = doc_env(tham_so.env_file)
    PROJECT = tham_so.project or env.get("COMPOSE_PROJECT_NAME") or "lakehouse"
    THOI_GIAN_CHO = tham_so.timeout
    print(f"Kiem tra project: {PROJECT}  (luc {datetime.now():%Y-%m-%d %H:%M:%S})\n")

    kiem_container()
    kiem_minio()
    kiem_iceberg_rest()
    kiem_spark()
    kiem_trino()
    kiem_superset(env)
    kiem_sao_luu()
    kiem_chung_chi()
    kiem_ram()
    kiem_log_airflow()
    kiem_oracle()

    so_pass = sum(1 for _, t, _ in ket_qua if t == "PASS")
    so_fail = sum(1 for _, t, _ in ket_qua if t == "FAIL")
    so_loi = sum(1 for _, t, _ in ket_qua if t == "LOI")
    print(f"\nKET QUA: {so_pass}/{len(ket_qua)} PASS, {so_fail} FAIL, {so_loi} LOI")
    if so_fail:
        sys.exit(1)
    sys.exit(2 if so_loi else 0)


PROJECT = "lakehouse"

if __name__ == "__main__":
    main()

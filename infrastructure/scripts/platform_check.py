"""
=====================================================================
NGHIỆM THU HẠ TẦNG DATA PLATFORM BẰNG MỘT LỆNH
=====================================================================
Cách chạy (từ thư mục gốc repo, stack đang chạy):

    python infrastructure/scripts/platform_check.py

Script CHỈ ĐỌC: không tạo, sửa hay xoá gì. Mỗi mục kiểm tra in ra
PASS hoặc FAIL kèm giải thích. Tất cả PASS thì thoát với mã 0.

Các mục kiểm tra (theo checklist đề bài trang 13):
  1. Mọi container đang khoẻ                (checklist 1)
  2. MinIO có bucket lakehouse + versioning  (checklist 2)
  3. Iceberg REST catalog trả lời            (checklist 4)
  4. Spark có worker đang sống               (checklist 5)
  5. Trino truy vấn được bảng Iceberg        (checklist 6)
  6. Trino chặn đúng quyền                   (bảo mật)
  7. Có bản sao lưu Postgres trong 36 giờ    (vận hành)
  8. Chứng chỉ TLS của Trino còn hạn > 30 ngày
  9. Docker được cấp đủ RAM (>= 7.5 GB)
 10. Log Airflow chưa phình (< 1 GB)
=====================================================================
"""
import json
import subprocess
import sys
from datetime import datetime, timezone

ket_qua = []  # danh sách (tên mục, đạt hay không, ghi chú)


def chay(lenh):
    """Chạy một lệnh, trả về (mã thoát, nội dung in ra)."""
    kq = subprocess.run(lenh, capture_output=True, text=True, encoding="utf-8", errors="replace")
    return kq.returncode, (kq.stdout + kq.stderr).strip()


def ghi(ten, dat, ghi_chu):
    ket_qua.append((ten, dat, ghi_chu))
    print(f"[{'PASS' if dat else 'FAIL'}] {ten}: {ghi_chu}")


# Đoạn Python nhỏ chạy BÊN TRONG container airflow-scheduler để gọi Trino
# bằng lối chuẩn: HTTPS 8443 + mật khẩu tài khoản airflow_service (chỉ đọc).
# Tài khoản lấy từ Airflow Connection trino_default (biến AIRFLOW_CONN_TRINO_DEFAULT),
# chứng chỉ lấy từ TRINO_CA_CERT. Không in mật khẩu ra màn hình.
# DAG nào cần đọc Trino có thể chép cách gọi này.
TRINO_TRONG_CONTAINER = r'''
import json, os, sys
import trino
ket_noi = json.loads(os.environ["AIRFLOW_CONN_TRINO_DEFAULT"])
conn = trino.dbapi.connect(
    host=ket_noi["host"], port=ket_noi["port"], user=ket_noi["login"],
    http_scheme="https",
    auth=trino.auth.BasicAuthentication(ket_noi["login"], ket_noi["password"]),
    verify=os.environ["TRINO_CA_CERT"],
)
try:
    cur = conn.cursor()
    cur.execute(sys.argv[1])
    print(json.dumps(cur.fetchall(), default=str))
except Exception as loi:
    print("LOI:" + str(loi)[:300])
'''


def hoi_trino(cau_sql):
    _, out = chay(["docker", "exec", "airflow-scheduler", "python", "-c", TRINO_TRONG_CONTAINER, cau_sql])
    return out


# ---------- 1. Container ----------
ma, out = chay(["docker", "compose", "ps", "-a", "--format", "{{.Service}}|{{.Status}}"])
hong = []
for dong in out.splitlines():
    if "|" not in dong:
        continue
    ten, trang_thai = dong.split("|", 1)
    khoe = "(healthy)" in trang_thai or trang_thai.startswith("Exited (0)")
    if not khoe:
        hong.append(f"{ten} ({trang_thai})")
tong = len([d for d in out.splitlines() if "|" in d])
ghi("1. Container", ma == 0 and tong > 0 and not hong,
    f"{tong - len(hong)}/{tong} khoe" + (f"; loi: {', '.join(hong)}" if hong else ""))

# ---------- 2. MinIO ----------
lenh_minio = ('mc --config-dir /tmp/mcs alias set c http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null'
              ' && mc --config-dir /tmp/mcs version info c/lakehouse')
ma, out = chay(["docker", "exec", "minio", "sh", "-c", lenh_minio])
ghi("2. MinIO bucket lakehouse", ma == 0 and "enabled" in out.lower(),
    "co bucket, versioning bat" if ma == 0 and "enabled" in out.lower() else out[-150:])

# ---------- 3. Iceberg REST catalog ----------
ma, out = chay(["docker", "exec", "airflow-scheduler", "curl", "-s", "-o", "/dev/null", "-w", "%{http_code}",
                "http://iceberg-rest:8181/v1/config"])
ghi("3. Iceberg REST catalog", out.endswith("200"), f"HTTP {out[-3:]}")

# ---------- 4. Spark ----------
ma, out = chay(["docker", "exec", "airflow-scheduler", "curl", "-s", "http://spark-master:8080/json/"])
try:
    workers = [w for w in json.loads(out).get("workers", []) if w.get("state") == "ALIVE"]
    ghi("4. Spark worker", len(workers) >= 1, f"{len(workers)} worker ALIVE")
except ValueError:
    ghi("4. Spark worker", False, "khong doc duoc trang thai Spark master")

# ---------- 5. Trino đọc Iceberg ----------
out = hoi_trino("SELECT count(*) FROM iceberg.gold.fact_sales")
ghi("5. Trino doc Iceberg", out.startswith("[["), f"gold.fact_sales = {out}")

# ---------- 6. Trino phân quyền ----------
out_oracle = hoi_trino("SELECT 1 FROM oracle.information_schema.schemata LIMIT 1")
out_ghi = hoi_trino("CREATE TABLE iceberg.audit.zz_platform_check (id int)")
chan_dung = "Access Denied" in out_oracle and "Access Denied" in out_ghi
ghi("6. Trino phan quyen", chan_dung,
    "tai khoan dich vu bi chan doc Oracle va bi chan ghi Iceberg" if chan_dung else f"{out_oracle[:80]} | {out_ghi[:80]}")

# ---------- 7. Sao lưu ----------
ma, out = chay(["docker", "inspect", "-f", "{{.State.Health.Status}}", "pg-backup"])
ghi("7. Sao luu Postgres < 36h", out == "healthy", f"pg-backup: {out}")

# ---------- 8. Chứng chỉ Trino ----------
# Tách phần chứng chỉ ra file tạm trong /tmp của container rồi dùng keytool (có sẵn trong image Trino)
# đọc ngày hết hạn, dạng: "until: Thu Dec 02 21:38:11 GMT 2027"
lenh_cert = ('awk "/BEGIN CERT/,/END CERT/" /run/trino-auth/tls/trino.pem > /tmp/c.pem'
             ' && keytool -printcert -file /tmp/c.pem | grep -i until; rm -f /tmp/c.pem')
ma, out = chay(["docker", "exec", "trino", "sh", "-c", lenh_cert])
try:
    chuoi_ngay = out.split("until:")[-1].strip()                       # "Thu Dec 02 21:38:11 GMT 2027"
    het_han = datetime.strptime(chuoi_ngay, "%a %b %d %H:%M:%S %Z %Y")
    bay_gio = datetime.now(timezone.utc).replace(tzinfo=None)  # gio UTC hien tai
    con_lai = (het_han - bay_gio).days
    ghi("8. Chung chi TLS Trino", con_lai > 30, f"con {con_lai} ngay (het han {het_han:%d/%m/%Y})")
except ValueError:
    ghi("8. Chung chi TLS Trino", False, f"khong doc duoc ngay het han: {out[-100:]}")

# ---------- 9. RAM cho Docker ----------
ma, out = chay(["docker", "info", "--format", "{{.MemTotal}}"])
gb = int(out) / 1024 ** 3 if out.isdigit() else 0
ghi("9. RAM cho Docker", gb >= 7.5, f"{gb:.1f} GB (toi thieu 7.5 GB, xem docs/platform/van-hanh-platform.md muc 2)")

# ---------- 10. Log Airflow không phình ----------
# du -sm: dung lượng tính bằng MB. Ngưỡng 1 GB (hiện ~70 MB, tăng ~7 MB/ngày).
ma, out = chay(["docker", "exec", "airflow-scheduler", "du", "-sm", "/opt/airflow/logs"])
mb = int(out.split()[0]) if out and out.split()[0].isdigit() else -1
ghi("10. Dung luong log Airflow", 0 <= mb < 1024,
    f"{mb} MB (nguong 1024 MB; vuot thi chay: docker compose run --rm airflow-log-cleanup)")

# ---------- Tổng kết ----------
so_dat = sum(1 for _, dat, _ in ket_qua if dat)
print(f"\nKET QUA: {so_dat}/{len(ket_qua)} muc dat")
sys.exit(0 if so_dat == len(ket_qua) else 1)

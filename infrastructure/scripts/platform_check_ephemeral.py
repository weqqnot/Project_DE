"""
=====================================================================
KIỂM THỬ CÓ GHI / CỐ Ý GÂY LỖI - CHỈ CHẠY TRÊN STACK THỬ
=====================================================================
platform_check.py chỉ ĐỌC. File này làm những phép thử "nguy hiểm" hơn:
  A. Thử GHI bằng tài khoản dịch vụ (CREATE TABLE) -> phải bị Trino chặn.
  B. Tiêm lỗi rồi chạy platform_check.py, xem nó có BẮT ĐƯỢC lỗi không,
     sau đó khôi phục và xem nó có báo PASS trở lại không:
       B1. Dừng spark-worker          -> mục 4 phải FAIL
       B2. Dừng trino                 -> mục 5 phải không PASS
       B3. Làm "cũ" các bản sao lưu    -> mục 9 phải FAIL
           (khôi phục: khởi động lại pg-backup -> nó sao lưu ngay một bản mới)
Mục tiêu: chứng minh bộ kiểm tra phát hiện được CẢ trạng thái đúng LẪN trạng thái sai.

AN TOÀN: script TỪ CHỐI chạy nếu tên project không kết thúc bằng "_test".

Cách chạy (trong thư mục worktree của stack thử):
    python infrastructure/scripts/platform_check_ephemeral.py --project lakehouse_test
Mã thoát: 0 = mọi phép thử cho đúng tín hiệu kỳ vọng, 1 = có phép thử sai.
=====================================================================
"""
import argparse
import os
import re
import subprocess
import sys
import time

THU_MUC_SCRIPT = os.path.dirname(os.path.abspath(__file__))
ket_qua = []  # (tên phép thử, đạt hay không, ghi chú)


def ghi(ten, dat, ghi_chu):
    ket_qua.append((ten, dat, ghi_chu))
    print(f"[{'DAT' if dat else 'KHONG DAT'}] {ten}: {ghi_chu}", flush=True)


def chay(lenh, gioi_han=120):
    try:
        kq = subprocess.run(lenh, capture_output=True, text=True, encoding="utf-8",
                            errors="replace", timeout=gioi_han)
        return kq.returncode, (kq.stdout + kq.stderr).strip()
    except subprocess.TimeoutExpired:
        return None, f"het thoi gian sau {gioi_han} giay"


def compose(*doi_so, gioi_han=180):
    return chay(["docker", "compose", "-p", PROJECT, *doi_so], gioi_han)


def chay_platform_check():
    """Chạy bộ kiểm tra chỉ-đọc, trả về (mã thoát, {số mục: PASS/FAIL/LOI})."""
    ma, out = chay([sys.executable, os.path.join(THU_MUC_SCRIPT, "platform_check.py"),
                    "--project", PROJECT, "--env-file", ENV_FILE], gioi_han=900)
    trang_thai = {}
    for dong in out.splitlines():
        khop = re.match(r"\[(PASS|FAIL|LOI)\] (\d+)\.", dong)
        if khop:
            trang_thai[int(khop.group(2))] = khop.group(1)
    return ma, trang_thai


def cho_healthy(service, toi_da_giay=300):
    """Chờ 1 service về healthy. Trả về True nếu kịp."""
    bat_dau = time.time()
    while time.time() - bat_dau < toi_da_giay:
        ma, out = compose("ps", service, "--format", "{{.Health}}")
        if out.strip() == "healthy":
            return True
        time.sleep(5)
    return False


# ---------------------------------------------------------------
# A. Thử ghi bằng tài khoản dịch vụ
# ---------------------------------------------------------------
THU_GHI = r'''
import json, os
import trino
k = json.loads(os.environ["AIRFLOW_CONN_TRINO_DEFAULT"])
conn = trino.dbapi.connect(host=k["host"], port=k["port"], user=k["login"], http_scheme="https",
    auth=trino.auth.BasicAuthentication(k["login"], k["password"]),
    verify=os.environ["TRINO_CA_CERT"], request_timeout=60)
cur = conn.cursor()
try:
    cur.execute("CREATE TABLE iceberg.audit.zz_thu_ghi_platform (id int)")
    cur.fetchall()
    print("KHONG_BI_CHAN")
    # Lỡ tạo được thì xoá ngay để stack thử sạch
    cur.execute("DROP TABLE iceberg.audit.zz_thu_ghi_platform")
    cur.fetchall()
except Exception as loi:
    # "Invalid credentials" (sai mật khẩu) KHÔNG được tính là bị phân quyền chặn
    thong_bao = str(loi)
    bi_chan = "Access Denied" in thong_bao and "Invalid credentials" not in thong_bao
    print("BI_CHAN" if bi_chan else "LOI_KHAC: " + thong_bao[:200])
'''


def thu_ghi():
    ma, out = compose("exec", "-T", "airflow-scheduler", "python", "-c", THU_GHI)
    ghi("A. airflow_service bi chan CREATE TABLE", out.endswith("BI_CHAN"), out[-150:])


# ---------------------------------------------------------------
# B. Tiêm lỗi và kiểm tra bộ kiểm tra bắt được
# ---------------------------------------------------------------
def tiem_loi(ten, muc, lam_hong, sua_lai, ky_vong_khi_hong=("FAIL",)):
    """lam_hong/sua_lai: hàm không đối số. muc: số mục trong platform_check.py cần đổi trạng thái."""
    print(f"\n--- {ten} ---", flush=True)
    lam_hong()
    ma_hong, tt_hong = chay_platform_check()
    bat_duoc = tt_hong.get(muc) in ky_vong_khi_hong and ma_hong != 0
    ghi(f"{ten}: phat hien loi", bat_duoc, f"muc {muc} = {tt_hong.get(muc)}, ma thoat {ma_hong}")

    sua_lai()
    ma_tot, tt_tot = chay_platform_check()
    hoi_phuc = tt_tot.get(muc) == "PASS"
    ghi(f"{ten}: PASS lai sau khoi phuc", hoi_phuc,
        f"muc {muc} = {tt_tot.get(muc)}, ma thoat {ma_tot} (cac muc khac: "
        f"{', '.join(f'{k}={v}' for k, v in sorted(tt_tot.items()) if v != 'PASS') or 'deu PASS'})")


def dung(service):
    def lam():
        compose("stop", service)
    return lam


def bat_lai(service):
    def lam():
        compose("start", service)
        if not cho_healthy(service):
            print(f"   (canh bao: {service} chua healthy sau 300 giay)")
        if service == "spark-worker":
            time.sleep(20)  # chờ worker đăng ký lại với master
    return lam


def lam_cu_sao_luu():
    # Đặt ngày sửa của mọi thư mục sao lưu về 3 ngày trước (chỉ trong stack thử)
    ba_ngay_truoc = int(time.time()) - 3 * 86400
    compose("exec", "-T", "pg-backup", "sh", "-c",
            f"for d in /backups/2*Z; do touch -d @{ba_ngay_truoc} \"$d\"; done; "
            f"touch -d @{ba_ngay_truoc} /backups/.last_success")


def sao_luu_moi():
    # pg-backup sao lưu ngay 1 bản khi khởi động
    compose("restart", "pg-backup")
    time.sleep(30)


def main():
    global PROJECT, ENV_FILE
    p = argparse.ArgumentParser(description="Kiem thu co ghi / tiem loi (chi stack thu)")
    p.add_argument("--project", required=True, help="ten project compose, phai ket thuc bang _test")
    p.add_argument("--env-file", default=".env")
    tham_so = p.parse_args()
    PROJECT, ENV_FILE = tham_so.project, tham_so.env_file

    if not PROJECT.endswith("_test"):
        print(f"TU CHOI: project '{PROJECT}' khong phai stack thu (ten phai ket thuc bang _test).")
        sys.exit(2)

    print(f"Kiem thu tiem loi tren project {PROJECT}\n")
    ma, tt = chay_platform_check()
    ghi("0. Truoc khi tiem loi: platform_check deu PASS", ma == 0, f"ma thoat {ma}, {tt}")

    thu_ghi()
    tiem_loi("B1. Dung spark-worker", 4, dung("spark-worker"), bat_lai("spark-worker"))
    tiem_loi("B2. Dung trino", 5, dung("trino"), bat_lai("trino"), ky_vong_khi_hong=("FAIL", "LOI"))
    tiem_loi("B3. Ban sao luu qua cu", 9, lam_cu_sao_luu, sao_luu_moi)

    so_dat = sum(1 for _, dat, _ in ket_qua if dat)
    print(f"\nKET QUA: {so_dat}/{len(ket_qua)} phep thu cho dung tin hieu ky vong")
    sys.exit(0 if so_dat == len(ket_qua) else 1)


PROJECT = ""
ENV_FILE = ".env"

if __name__ == "__main__":
    main()

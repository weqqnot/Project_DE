"""Quét log để kiểm tiêu chí "0 lỗi, 0 cảnh báo chưa giải thích" (CHỈ ĐỌC).

Đọc:
  1. `docker compose -p <project> logs --since <mốc>` của từng service;
  2. log task Airflow và log xử lý DAG (infrastructure/airflow/logs) sửa sau mốc.
Mỗi "sự kiện" = 1 dòng + các dòng stack trace ngay sau nó. Sự kiện nào có chữ
WARN/WARNING/ERROR/FATAL/CRITICAL/SEVERE/Exception/Traceback thì đem so với
infrastructure/scripts/canh_bao_chap_nhan.txt:
  - khớp mục "chap-nhan" -> đã giải thích, không tính;
  - khớp mục "ban-giao"  -> việc của nhóm khác, VẪN tính là KHÔNG ĐẠT;
  - không khớp mục nào   -> LẠ, KHÔNG ĐẠT.

Mã thoát: 0 = đạt; 1 = còn dòng lạ hoặc dòng bàn giao; 2 = không quét được.

Ví dụ:
  python infrastructure/scripts/quet_log.py --since 2026-12-08T10:15:00+07:00
  python infrastructure/scripts/quet_log.py --project lakehouse_test --since 2026-12-08T03:00:00Z
"""

import argparse
import datetime
import pathlib
import re
import subprocess
import sys

THU_MUC_SCRIPT = pathlib.Path(__file__).resolve().parent
FILE_CHAP_NHAN = THU_MUC_SCRIPT / "canh_bao_chap_nhan.txt"

# Dòng có các chữ này là "sự kiện cần xem"
# Thêm: ORA-xxxxx (lỗi Oracle không có chữ "error", vd "ORA-00060: deadlock detected") và "errors"
# số nhiều (vd "Errors in file ...trc" trong alert log Oracle)
CO_VAN_DE = re.compile(r"(?i)\b(warn|warning|errors?|fatal|critical|severe)\b|exception|traceback|\bORA-\d{5}\b")
# Dòng nối tiếp của stack trace (Java/Python) thuộc về sự kiện ở dòng trước
DONG_NOI = re.compile(r"^(\s+|at |Caused by|\.\.\. \d+ more|org\.|java\.|javax\.|com\.|io\.)")
# Dòng cuối của traceback Python: "tên.module.TênLỗi: thông điệp"
DONG_LOI_PYTHON = re.compile(r"^[A-Za-z_][\w.]*(Error|Exception|Exit|Interrupt|Warning)\b")
# Che bí mật nếu lỡ có trong log trước khi in
BI_MAT = re.compile(r"(?i)(password|passwd|secret|token|api[_-]?key)(\S*\s*[=:]\s*)\S+")
NOI = " ¦ "
# Log Trino có cột mức log riêng: dòng INFO/DEBUG chỉ in cấu hình (vd "exchange.max-error-duration")
# -> không phải sự kiện dù có chữ "error"/"warning" trong tên tham số
TRINO_INFO = re.compile(r"^\d{4}-\d\d-\d\dT[\d:.]+Z	(INFO|DEBUG)	")
# Dòng tiêu đề bảng thống kê của DAG processor (có cột "# Errors"), không phải sự kiện
BANG_DAG = re.compile(r"^\s*File Path\s+PID\s+Runtime\s+# DAGs\s+# Errors"
                      # tiêu đề bảng trang bộ nhớ trong alert log Oracle (cột "ERROR(s)", các dòng số liệu ghi NONE)
                      r"|^\S+ ¦ PAGESIZE\s+AVAILABLE_PAGES\s+EXPECTED_PAGES\s+ALLOCATED_PAGES\s+ERROR\(s\)$")
# Mốc thời gian đầu dòng log Airflow: [2026-12-08T03:16:57.123+0000]
TG_AIRFLOW = re.compile(r"^\[(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)[.,]\d+([+-]\d{4})\]")
# Dòng mốc thời gian riêng của alert log Oracle: 2026-12-08T06:42:55.390464+00:00
TG_ORACLE = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)\.\d+([+-]\d\d):(\d\d)$")
# Alert log Oracle (entrypoint gvenzl chỉ in phần đuôi ra docker logs, nên đọc thẳng file)
ALERT_ORACLE = "/opt/oracle/diag/rdbms/xe/XE/trace/alert_XE.log"


def doc_luat():
    luat = []
    for so_dong, dong in enumerate(FILE_CHAP_NHAN.read_text(encoding="utf-8").splitlines(), 1):
        dong = dong.strip()
        if not dong or dong.startswith("#"):
            continue
        phan = [p.strip() for p in dong.split(" | ")]
        if len(phan) not in (4, 5) or phan[3] not in ("chap-nhan", "ban-giao"):
            raise ValueError(f"{FILE_CHAP_NHAN.name}:{so_dong} sai định dạng: {dong}")
        moc, huong = None, None
        if len(phan) == 5:
            huong, _, mau_moc = phan[4].partition(":")
            if huong not in ("truoc", "sau", "ke-tiep") or not mau_moc:
                raise ValueError(f"{FILE_CHAP_NHAN.name}:{so_dong}: cột 5 phải là truoc:, sau: hoặc ke-tiep:<regex>")
            moc = mau_moc
        luat.append({
            "ma": phan[0],
            "service": set(phan[1].split(",")),
            "regex": re.compile(phan[2]),
            "loai": phan[3],
            "moc": moc,      # regex dòng mốc (chuỗi; {1}, {2}.. = phần khớp nhóm của regex chính)
            "huong": huong,  # truoc = mốc ở 1500 dòng SAU; ke-tiep = mốc ở 3 dòng SAU; sau = mốc ở 10 dòng TRƯỚC
        })
    return luat


def chay(lenh, timeout):
    kq = subprocess.run(lenh, capture_output=True, text=True, encoding="utf-8",
                        errors="replace", timeout=timeout)
    if kq.returncode != 0:
        raise RuntimeError(f"{' '.join(lenh[:6])}...: {kq.stderr.strip()[:300]}")
    return kq.stdout


def tach_su_kien(cac_dong):
    """Gom dòng thành sự kiện. Trả về list (chỉ số dòng đầu, nội dung sự kiện).

    Traceback Python: dòng "Traceback (most recent call last):", các dòng thụt lề sau nó và dòng
    tên lỗi cuối cùng (vd "superset.exceptions.SupersetErrorsException: ...") cùng thuộc sự kiện
    ở dòng trước, để luật chấp nhận xét được cả lý do lỗi."""
    su_kien = []
    dang_traceback = False
    for i, dong in enumerate(cac_dong):
        dong = dong.rstrip("\r")
        if su_kien and dong.startswith("Traceback (most recent call last):"):
            su_kien[-1][1].append(dong.strip())
            dang_traceback = True
        elif su_kien and dong and DONG_NOI.match(dong):
            su_kien[-1][1].append(dong.strip())
        elif su_kien and dang_traceback and DONG_LOI_PYTHON.match(dong):
            su_kien[-1][1].append(dong.strip())  # dòng tên lỗi kết thúc traceback
            dang_traceback = False
        else:
            su_kien.append((i, [dong]))
            dang_traceback = False
    return [(i, NOI.join(phan)) for i, phan in su_kien]


def phan_loai(service, cac_dong, luat, ket_qua):
    for vi_tri, noi_dung in tach_su_kien(cac_dong):
        if not CO_VAN_DE.search(noi_dung) or TRINO_INFO.match(noi_dung) or BANG_DAG.match(noi_dung):
            continue
        khop = None
        for l in luat:
            if service not in l["service"]:
                continue
            tim = l["regex"].search(noi_dung)
            if not tim:
                continue
            if l["moc"]:
                # Thay {1}, {2}.. trong mốc bằng phần khớp nhóm 1, 2.. của regex chính (vd đúng mã app Spark)
                mau_moc = l["moc"]
                for so in range(1, l["regex"].groups + 1):
                    mau_moc = mau_moc.replace("{" + str(so) + "}", re.escape(tim.group(so) or ""))
                if l["huong"] == "truoc":
                    vung = cac_dong[vi_tri + 1: vi_tri + 1501]
                elif l["huong"] == "ke-tiep":
                    vung = cac_dong[vi_tri + 1: vi_tri + 4]
                else:
                    vung = cac_dong[max(0, vi_tri - 10): vi_tri]
                if not any(re.search(mau_moc, d) for d in vung):
                    continue
            khop = l
            break
        if khop:
            khoa = (khop["loai"], khop["ma"], service)
        else:
            mau = re.sub(r"\d", "N", noi_dung.split(NOI)[0])[:220]
            khoa = ("la", BI_MAT.sub(r"\1\2***", mau), service)
        ket_qua[khoa] = ket_qua.get(khoa, 0) + 1


def quet_compose(project, since, until, luat, ket_qua, timeout):
    services = chay(["docker", "compose", "-p", project, "ps", "-a", "--format", "{{.Service}}"],
                    timeout).split()
    if not services:
        raise RuntimeError(f"project {project} không có container nào")
    khung = ["--since", since] + (["--until", until] if until else [])
    for s in sorted(set(services)):
        log = chay(["docker", "compose", "-p", project, "logs", "--no-color", "--no-log-prefix"] + khung + [s],
                   timeout)
        phan_loai(s, log.splitlines(), luat, ket_qua)
    return len(set(services))


def doi_giay(chuoi_iso):
    return datetime.datetime.fromisoformat(chuoi_iso.replace("Z", "+00:00")).timestamp()


def loc_theo_moc(cac_dong, tu, den):
    """1 file log có thể chứa dòng ngoài khung [tu, den): bỏ các dòng đó. Dòng không có mốc thời gian
    đi theo dòng có mốc ngay trước nó. Hiểu 2 kiểu mốc: Airflow ([...+0000] đầu dòng) và alert log Oracle
    (dòng riêng ...+00:00)."""
    giu = []
    dang_giu = True
    for dong in cac_dong:
        luc = None
        tg = TG_AIRFLOW.match(dong)
        if tg:
            luc = datetime.datetime.strptime(tg.group(1) + tg.group(2), "%Y-%m-%dT%H:%M:%S%z")
        tg = TG_ORACLE.match(dong.strip())
        if tg:
            luc = datetime.datetime.strptime(tg.group(1) + tg.group(2) + tg.group(3), "%Y-%m-%dT%H:%M:%S%z")
        if luc:
            dang_giu = tu <= luc.timestamp() and (den is None or luc.timestamp() < den)
        if dang_giu:
            giu.append(dong)
    return giu


def quet_alert_oracle(project, tu, den, luat, ket_qua, timeout):
    """Đọc alert log của Oracle trong container (service tên "oracle-alert" trong canh_bao_chap_nhan.txt)."""
    log = chay(["docker", "compose", "-p", project, "exec", "-T", "oracle-db", "cat", ALERT_ORACLE], timeout)
    # Dòng đầu file thường chưa có mốc -> coi như cũ, chỉ giữ từ mốc đầu tiên trong khung
    cac_dong = loc_theo_moc(["1970-01-01T00:00:00.000000+00:00"] + log.splitlines(), tu, den)
    phan_loai("oracle-alert", cac_dong, luat, ket_qua)


def quet_log_airflow(thu_muc_log, tu, den, luat, ket_qua):
    so_file = 0
    for f in sorted(thu_muc_log.rglob("*.log")):
        if f.stat().st_mtime < tu:
            continue
        so_file += 1
        # log task nằm trong dag_id=...; log xử lý file DAG nằm trong scheduler/
        service = "airflow-task" if "dag_id=" in f.as_posix() else "airflow-dag-processor"
        cac_dong = loc_theo_moc(f.read_text(encoding="utf-8", errors="replace").splitlines(), tu, den)
        phan_loai(service, cac_dong, luat, ket_qua)
    return so_file


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--project", help="tên project compose (mặc định: COMPOSE_PROJECT_NAME trong .env)")
    p.add_argument("--env-file", default=".env")
    p.add_argument("--since", required=True, help="mốc thời gian ISO 8601 có múi giờ, vd 2026-12-08T03:00:00Z")
    p.add_argument("--until", help="(tuỳ chọn) chỉ quét tới mốc này, vd tách riêng khung khởi động")
    p.add_argument("--log-airflow", default="infrastructure/airflow/logs",
                   help="thư mục log Airflow trên máy (tương đối với thư mục hiện tại)")
    p.add_argument("--timeout", type=int, default=120)
    a = p.parse_args()

    project = a.project
    if not project:
        for dong in pathlib.Path(a.env_file).read_text(encoding="utf-8").splitlines():
            if dong.startswith("COMPOSE_PROJECT_NAME="):
                project = dong.split("=", 1)[1].strip()
    if not project:
        print("LỖI: không xác định được project (thêm --project)")
        return 2

    try:
        luat = doc_luat()
        ket_qua = {}
        tu = doi_giay(a.since)
        den = doi_giay(a.until) if a.until else None
        so_service = quet_compose(project, a.since, a.until, luat, ket_qua, a.timeout)
        quet_alert_oracle(project, tu, den, luat, ket_qua, a.timeout)
        so_file = quet_log_airflow(pathlib.Path(a.log_airflow), tu, den, luat, ket_qua)
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as loi:
        print(f"LỖI QUÉT: {loi}")
        return 2

    khung = f"từ {a.since}" + (f" tới {a.until}" if a.until else "")
    print(f"Project {project}, {khung}: {so_service} service + alert log Oracle, {so_file} file log Airflow\n")
    nhom = {"chap-nhan": [], "ban-giao": [], "la": []}
    for (loai, ma, service), so in sorted(ket_qua.items()):
        nhom[loai].append((service, ma, so))
    tieu_de = {
        "chap-nhan": "ĐÃ GIẢI THÍCH (canh_bao_chap_nhan.txt)",
        "ban-giao": "THUỘC NHÓM KHÁC, ĐÃ BÀN GIAO (vẫn KHÔNG ĐẠT)",
        "la": "LẠ - CHƯA GIẢI THÍCH (KHÔNG ĐẠT)",
    }
    for loai in ("chap-nhan", "ban-giao", "la"):
        print(f"== {tieu_de[loai]}: {sum(x[2] for x in nhom[loai])} sự kiện")
        for service, ma, so in nhom[loai]:
            print(f"   {so:5d}  [{service}] {ma}")
    dat = not nhom["la"] and not nhom["ban-giao"]
    print(f"\nKẾT QUẢ: {'ĐẠT' if dat else 'KHÔNG ĐẠT'}")
    return 0 if dat else 1


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.exit(main())

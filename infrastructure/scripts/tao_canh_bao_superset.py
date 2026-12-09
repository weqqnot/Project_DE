"""
=====================================================================
TẠO 3 CẢNH BÁO DỮ LIỆU TRONG SUPERSET (Alerts & Reports)
=====================================================================
Pipeline chỉ gửi email khi task Airflow LỖI. 3 cảnh báo này bắt các sự cố mà pipeline vẫn báo
SUCCESS (xem docs/platform/runbook-xu-ly-lai.md mục 7):

  1. Tỉ lệ dòng lỗi    : lô Silver có quá nhiều dòng vào quarantine
  2. Độ tươi dữ liệu   : quá 26 giờ không có dòng sales mới từ 1 nguồn
  3. Khối lượng bất thường: lần nạp Bronze lệch > 2 lần so với trung bình các lần trước

Mỗi cảnh báo = 1 file SQL trong infrastructure/superset/canh_bao/ (trả bảng chi tiết có cột vi_pham).
Script tạo cho mỗi file:
  a. dataset ảo (SQL của file)                     -> nguồn dữ liệu cho bảng chi tiết
  b. chart dạng bảng                                -> nội dung gửi kèm email (Superset 3.1 bắt buộc
                                                       alert phải gắn 1 chart; không phải dashboard)
  c. alert: SELECT count(*) FROM (<file>) WHERE vi_pham, > 0 thì gửi email qua Mailpit
     chạy 08:00 hằng ngày (pipeline chạy 07:00, mất ~25 phút)

Đã có (trùng tên) thì bỏ qua -> chạy lại nhiều lần vẫn an toàn. Sửa file SQL rồi muốn cập nhật:
thêm --tao-lai (xoá alert + chart + dataset cũ của script này rồi tạo lại).

Điều kiện: Superset, superset-worker, superset-beat, redis, trino đang chạy; đã có kết nối Trino
(python infrastructure/scripts/dang_ky_trino_superset.py --env-file .env).

Cách chạy (từ thư mục gốc repo):
    python infrastructure/scripts/tao_canh_bao_superset.py --env-file .env
    python infrastructure/scripts/tao_canh_bao_superset.py --env-file .env --tao-lai
    python infrastructure/scripts/tao_canh_bao_superset.py --env-file .env --email ops@congty.vn
=====================================================================
"""
import argparse
import http.cookiejar
import json
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

THU_MUC_SQL = Path(__file__).resolve().parents[1] / "superset" / "canh_bao"

# ---------------------------------------------------------------
# 3 cảnh báo. ten = tên alert; dataset / chart lấy tên theo file SQL.
# ---------------------------------------------------------------
CANH_BAO = [
    {"file": "01_ty_le_dong_loi.sql",
     "ten": "[DQ] Tỉ lệ dòng lỗi Silver vượt ngưỡng",
     "mo_ta": "Lô Silver trong 24h có >= 1000 dòng lỗi, hoặc > 1% với lô >= 1000 dòng. "
              "Xử lý: docs/platform/runbook-xu-ly-lai.md mục 7.1"},
    {"file": "02_do_tuoi_du_lieu.sql",
     "ten": "[Freshness] Quá 26 giờ không có dữ liệu sales mới",
     "mo_ta": "Một nguồn (oracle/csv) không có dòng sales mới vào Bronze quá 26 giờ. "
              "Xử lý: docs/platform/runbook-xu-ly-lai.md mục 7.2"},
    {"file": "03_khoi_luong_bat_thuong.sql",
     "ten": "[Volume] Khối lượng nạp Bronze bất thường",
     "mo_ta": "Lần nạp Bronze gần nhất < 50% hoặc > 200% trung bình 7 lần trước. "
              "Xử lý: docs/platform/runbook-xu-ly-lai.md mục 7.3"},
]

LICH_CHAY = "0 8 * * *"              # 08:00 hằng ngày
MUI_GIO = "Asia/Ho_Chi_Minh"
THOI_GIAN_IM_LANG = 23 * 3600        # đã báo thì 23 giờ sau mới báo lại (grace period)
EMAIL_MAC_DINH = "data-platform@lakehouse.local"


def doc_env(duong_dan):
    bien = {}
    with open(duong_dan, encoding="utf-8") as f:
        for dong in f:
            dong = dong.strip()
            if dong and not dong.startswith("#") and "=" in dong:
                ten, gia_tri = dong.split("=", 1)
                bien[ten.strip()] = gia_tri.strip().strip('"').strip("'")
    return bien


def doc_sql(ten_file):
    """Đọc file SQL, bỏ dòng chú thích (--) và dấu ; cuối.
    Superset bọc SQL của dataset trong 1 truy vấn con, nên chú thích ở cuối sẽ nuốt mất dấu ) đóng."""
    dong = [d for d in (THU_MUC_SQL / ten_file).read_text(encoding="utf-8").splitlines()
            if not d.strip().startswith("--")]
    return "\n".join(dong).strip().rstrip(";")


class Superset:
    """Gọi REST API của Superset bằng tài khoản admin (đăng nhập 1 lần, giữ token + CSRF)."""

    def __init__(self, goc, ten_dang_nhap, mat_khau):
        self.goc = goc
        self.trinh_duyet = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        self.header = {"Content-Type": "application/json", "Referer": goc}
        ma, kq = self.goi("POST", "/api/v1/security/login", {"username": ten_dang_nhap, "password": mat_khau,
                                                              "provider": "db", "refresh": False})
        if ma != 200:
            raise SystemExit(f"Dang nhap Superset that bai (HTTP {ma})")
        self.header["Authorization"] = "Bearer " + kq["access_token"]
        _, kq = self.goi("GET", "/api/v1/security/csrf_token/")
        self.header["X-CSRFToken"] = kq["result"]

    def goi(self, phuong_thuc, duong, du_lieu=None):
        noi_dung = json.dumps(du_lieu).encode() if du_lieu is not None else None
        yeu_cau = urllib.request.Request(self.goc + duong, data=noi_dung, headers=self.header, method=phuong_thuc)
        try:
            with self.trinh_duyet.open(yeu_cau, timeout=120) as tra_loi:
                return tra_loi.status, json.loads(tra_loi.read() or b"{}")
        except urllib.error.HTTPError as loi:
            return loi.code, json.loads(loi.read() or b"{}")

    def tao(self, duong, du_lieu, mo_ta):
        ma, kq = self.goi("POST", duong, du_lieu)
        if ma not in (200, 201):
            # Không in toàn bộ phản hồi để tránh lộ thông tin cấu hình
            raise SystemExit(f"Tao {mo_ta} that bai (HTTP {ma}): {str(kq.get('message', kq))[:300]}")
        return kq["id"]

    def tim_theo_ten(self, duong, cot_ten, ten):
        """Tìm id theo tên (lọc ở phía Python, khỏi phải mã hoá rison). Không có -> None."""
        _, kq = self.goi("GET", f"{duong}?q=(page_size:100)")
        for muc in kq.get("result", []):
            if muc.get(cot_ten) == ten:
                return muc["id"]
        return None


def tao_dataset(ss, id_db, ten, sql):
    """Dataset ảo = 1 câu SQL đặt tên. Superset chạy thử câu này trên Trino để lấy danh sách cột."""
    id_ds = ss.tim_theo_ten("/api/v1/dataset/", "table_name", ten)
    if id_ds:
        print(f"  dataset '{ten}' da co (id {id_ds}) -> bo qua")
        return id_ds
    id_ds = ss.tao("/api/v1/dataset/", {"database": id_db, "schema": "audit", "table_name": ten, "sql": sql},
                   f"dataset {ten}")
    print(f"  da tao dataset '{ten}' (id {id_ds})")
    return id_ds


def tao_chart(ss, id_ds, ten):
    """Chart bảng, chế độ raw: in nguyên các dòng của dataset. Phải lưu sẵn query_context, vì email dạng
    TEXT lấy dữ liệu từ đó; thiếu thì Superset phải mở trình duyệt chụp lại chart (worker không có)."""
    id_chart = ss.tim_theo_ten("/api/v1/chart/", "slice_name", ten)
    if id_chart:
        print(f"  chart '{ten}' da co (id {id_chart}) -> bo qua")
        return id_chart

    _, kq = ss.goi("GET", f"/api/v1/dataset/{id_ds}")
    cot = [c["column_name"] for c in kq["result"]["columns"]]
    tham_so = {"datasource": f"{id_ds}__table", "viz_type": "table", "query_mode": "raw",
               "all_columns": cot, "order_by_cols": [], "row_limit": 100, "adhoc_filters": []}
    query_context = {
        "datasource": {"id": id_ds, "type": "table"},
        "force": False,
        "queries": [{"columns": cot, "metrics": [], "orderby": [], "filters": [], "row_limit": 100,
                     "extras": {"having": "", "where": ""}, "post_processing": []}],
        "form_data": tham_so,
        "result_format": "json",
        "result_type": "full",
    }
    id_chart = ss.tao("/api/v1/chart/", {"slice_name": ten, "viz_type": "table", "datasource_id": id_ds,
                                         "datasource_type": "table", "params": json.dumps(tham_so),
                                         "query_context": json.dumps(query_context)}, f"chart {ten}")
    print(f"  da tao chart '{ten}' (id {id_chart})")
    return id_chart


def tao_alert(ss, id_db, id_chart, canh_bao, sql, email):
    """Alert: chạy SQL đếm số dòng vi phạm theo lịch; kết quả > 0 thì gửi email kèm bảng chi tiết."""
    id_alert = ss.tim_theo_ten("/api/v1/report/", "name", canh_bao["ten"])
    if id_alert:
        print(f"  alert da co (id {id_alert}) -> bo qua")
        return id_alert
    id_alert = ss.tao("/api/v1/report/", {
        "type": "Alert",
        "name": canh_bao["ten"],
        "description": canh_bao["mo_ta"],
        "active": True,
        "crontab": LICH_CHAY,
        "timezone": MUI_GIO,
        "database": id_db,
        "sql": f"SELECT count(*) AS so_vi_pham FROM (\n{sql}\n) t WHERE vi_pham",
        "validator_type": "operator",
        "validator_config_json": {"op": ">", "threshold": 0},
        "chart": id_chart,
        "report_format": "TEXT",            # bảng chi tiết nằm ngay trong thân email
        "grace_period": THOI_GIAN_IM_LANG,
        "working_timeout": 3600,
        "log_retention": 90,
        "creation_method": "alerts_reports",
        "recipients": [{"type": "Email", "recipient_config_json": {"target": email}}],
    }, f"alert {canh_bao['ten']}")
    print(f"  da tao alert (id {id_alert}), lich '{LICH_CHAY}' {MUI_GIO}, gui toi {email}")
    return id_alert


def xoa_cu(ss, canh_bao, ten_ds):
    """--tao-lai: xoá theo thứ tự alert -> chart -> dataset (alert tham chiếu chart, chart tham chiếu dataset)."""
    for duong, cot, ten in (("/api/v1/report/", "name", canh_bao["ten"]),
                            ("/api/v1/chart/", "slice_name", ten_ds),
                            ("/api/v1/dataset/", "table_name", ten_ds)):
        id_cu = ss.tim_theo_ten(duong, cot, ten)
        if id_cu:
            ma, _ = ss.goi("DELETE", f"{duong}{id_cu}")
            print(f"  xoa {duong.split('/')[3]} id {id_cu}: HTTP {ma}")


def main():
    p = argparse.ArgumentParser(description="Tao 3 canh bao du lieu trong Superset")
    p.add_argument("--env-file", default=".env")
    p.add_argument("--email", default=EMAIL_MAC_DINH, help="Dia chi nhan canh bao (mac dinh vao Mailpit)")
    p.add_argument("--tao-lai", action="store_true", help="Xoa alert/chart/dataset cu cua script roi tao lai")
    tham_so = p.parse_args()

    # 1. Đọc cấu hình, tìm cổng Superset trong đúng project
    env = doc_env(tham_so.env_file)
    for ten in ("COMPOSE_PROJECT_NAME", "SUPERSET_ADMIN_USER", "SUPERSET_ADMIN_PASSWORD"):
        if not env.get(ten):
            raise SystemExit(f"THIEU bien {ten} trong {tham_so.env_file}")
    kq = subprocess.run(["docker", "compose", "-p", env["COMPOSE_PROJECT_NAME"], "port", "superset", "8088"],
                        capture_output=True, text=True, timeout=60)
    if not kq.stdout.strip():
        raise SystemExit("Superset chua chay (docker compose port superset 8088 khong tra ve gi)")
    ss = Superset("http://127.0.0.1:" + kq.stdout.strip().rsplit(":", 1)[1],
                  env["SUPERSET_ADMIN_USER"], env["SUPERSET_ADMIN_PASSWORD"])

    # 2. Kết nối Trino (do dang_ky_trino_superset.py tạo)
    _, kq = ss.goi("GET", "/api/v1/database/?q=(page_size:100)")
    trino = [d for d in kq.get("result", []) if d.get("backend") == "trino"]
    if not trino:
        raise SystemExit("Chua co ket noi Trino trong Superset: chay dang_ky_trino_superset.py truoc")
    id_db = trino[0]["id"]

    # 3. Mỗi cảnh báo: dataset -> chart -> alert
    for canh_bao in CANH_BAO:
        ten_ds = "canh_bao_" + Path(canh_bao["file"]).stem      # vd canh_bao_01_ty_le_dong_loi
        sql = doc_sql(canh_bao["file"])
        print(f"== {canh_bao['file']}")
        if tham_so.tao_lai:
            xoa_cu(ss, canh_bao, ten_ds)
        id_ds = tao_dataset(ss, id_db, ten_ds, sql)
        id_chart = tao_chart(ss, id_ds, ten_ds)
        tao_alert(ss, id_db, id_chart, canh_bao, sql, tham_so.email)

    print("Xong. Xem: Superset -> Settings -> Alerts & reports; email: Mailpit http://localhost:8025")


if __name__ == "__main__":
    sys.exit(main())

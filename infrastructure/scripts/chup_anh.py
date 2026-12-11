"""
=====================================================================
CHỤP ẢNH THỰC NGHIỆM CHO BIÊN BẢN KIỂM THỬ (Playwright + Edge có sẵn trên máy)
=====================================================================
Dùng trong kiem_thu_pipeline.py. Hai loại ảnh:
  1. Ảnh giao diện: Airflow (8083), Superset (8088), Mailpit (8025), MinIO Console (9001), Spark (8080).
     Đăng nhập bằng tài khoản admin trong .env; chụp SAU khi đăng nhập nên ảnh không có ô mật khẩu.
  2. Ảnh lệnh: đầu ra của một lệnh / câu SQL (đã che mật khẩu) vẽ thành khung kiểu terminal rồi chụp,
     cho các ca không có giao diện.

Cài 1 lần:  pip install --user playwright   (dùng Edge đã cài, không tải trình duyệt khác)
=====================================================================
"""
import html
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

AIRFLOW = "http://localhost:8083"
SUPERSET = "http://localhost:8088"
MAILPIT = "http://localhost:8025"
MINIO = "http://localhost:9001"
SPARK = "http://localhost:8080"


class MayChup:
    """Một trình duyệt Edge chạy ẩn, giữ phiên đăng nhập các trang trong suốt lần kiểm thử."""

    def __init__(self, env, thu_muc_anh):
        self.env = env
        self.thu_muc = Path(thu_muc_anh)
        self.thu_muc.mkdir(parents=True, exist_ok=True)
        self._pw = sync_playwright().start()
        self._trinh_duyet = self._pw.chromium.launch(channel="msedge", headless=True)
        self._ngu_canh = self._trinh_duyet.new_context(viewport={"width": 1500, "height": 900}, locale="vi-VN")
        self.trang = self._ngu_canh.new_page()
        self._da_dang_nhap = set()

    def dong(self):
        self._ngu_canh.close()
        self._trinh_duyet.close()
        self._pw.stop()

    # ---------------- đăng nhập ----------------
    def _dang_nhap_airflow(self):
        p = self.trang
        p.goto(AIRFLOW + "/login/", wait_until="domcontentloaded")
        p.fill("input#username", self.env["AIRFLOW_ADMIN_USER"])
        p.fill("input#password", self.env["AIRFLOW_ADMIN_PASSWORD"])
        p.click("input[type=submit]")
        p.wait_for_load_state("networkidle")

    def _dang_nhap_superset(self):
        p = self.trang
        p.goto(SUPERSET + "/login/", wait_until="domcontentloaded")
        p.fill("input#username", self.env["SUPERSET_ADMIN_USER"])
        p.fill("input#password", self.env["SUPERSET_ADMIN_PASSWORD"])
        p.click("input[type=submit]")
        p.wait_for_load_state("networkidle")

    def _dang_nhap_minio(self):
        p = self.trang
        p.goto(MINIO + "/login", wait_until="domcontentloaded")
        p.fill("input#accessKey", self.env["MINIO_ROOT_USER"])
        p.fill("input#secretKey", self.env["MINIO_ROOT_PASSWORD"])
        p.click("button[type=submit]")
        p.wait_for_load_state("networkidle")

    def _can_dang_nhap(self, url):
        for goc, ham in ((AIRFLOW, self._dang_nhap_airflow), (SUPERSET, self._dang_nhap_superset),
                         (MINIO, self._dang_nhap_minio)):
            if url.startswith(goc) and goc not in self._da_dang_nhap:
                ham()
                self._da_dang_nhap.add(goc)

    # ---------------- chụp ----------------
    def chup_trang(self, url, ten_file, cho_chu=None, cho_giay=2.0, ca_trang=False, chieu_cao=None):
        """Mở url (tự đăng nhập nếu cần), chờ chữ cho_chu xuất hiện (nếu có), chụp ra anh/<ten_file>."""
        self._can_dang_nhap(url)
        p = self.trang
        if chieu_cao:
            p.set_viewport_size({"width": 1500, "height": chieu_cao})
        p.goto(url, wait_until="domcontentloaded")
        try:
            p.wait_for_load_state("networkidle", timeout=20000)
        except Exception:
            pass
        # Phiên đăng nhập hết hạn (vd container web vừa tạo lại) -> trang hiện form đăng nhập: đăng nhập lại rồi mở lại url
        if p.locator("input#password").count() > 0 and not url.startswith(MINIO):
            for goc in (AIRFLOW, SUPERSET):
                if url.startswith(goc):
                    self._da_dang_nhap.discard(goc)
            self._can_dang_nhap(url)
            p.goto(url, wait_until="domcontentloaded")
            try:
                p.wait_for_load_state("networkidle", timeout=20000)
            except Exception:
                pass
        if cho_chu:
            try:
                p.get_by_text(cho_chu, exact=False).first.wait_for(timeout=30000)
            except Exception:
                pass
        time.sleep(cho_giay)
        duong = self.thu_muc / ten_file
        p.screenshot(path=str(duong), full_page=ca_trang)
        if chieu_cao:
            p.set_viewport_size({"width": 1500, "height": 900})
        return duong.name

    def chup_sqllab(self, id_db, sql, ten_file, cho_giay=4.0):
        """Mở SQL Lab của Superset với câu SQL điền sẵn, bấm Run, chụp kết quả."""
        self._can_dang_nhap(SUPERSET)
        p = self.trang
        from urllib.parse import quote
        # Thử tối đa 3 lần: đôi khi trang SQL Lab nạp chậm, nút Run chưa bấm được
        for lan in range(3):
            try:
                p.goto(f"{SUPERSET}/sqllab/?dbid={id_db}&sql={quote(sql)}", wait_until="domcontentloaded")
                try:
                    p.wait_for_load_state("networkidle", timeout=20000)
                except Exception:
                    pass
                time.sleep(3)
                if p.locator("input#password").count() > 0:   # phiên hết hạn -> đăng nhập lại, thử lại
                    self._da_dang_nhap.discard(SUPERSET)
                    self._can_dang_nhap(SUPERSET)
                    continue
                p.locator("button:has-text('Run')").first.click(timeout=20000)
                break
            except Exception:
                if lan == 2:
                    raise
        else:
            raise RuntimeError("SQL Lab: 3 lan deu gap trang dang nhap, khong bam duoc Run")
        try:
            p.locator(".ReactVirtualized__Grid, .filterable-table-container, [data-test='table-container']").first.wait_for(timeout=60000)
        except Exception:
            pass
        time.sleep(cho_giay)
        duong = self.thu_muc / ten_file
        p.screenshot(path=str(duong), full_page=False)
        return duong.name

    def chup_lenh(self, tieu_de, lenh, dau_ra, ten_file, rong=1300):
        """Vẽ đầu ra lệnh thành khung kiểu terminal rồi chụp (dùng cho ca không có giao diện)."""
        dong = str(dau_ra).replace("\r", "").split("\n")
        if len(dong) > 60:
            dong = dong[:60] + [f"... (còn {len(dong) - 60} dòng, xem file .log)"]
        noi_dung = f"""<html><head><meta charset="utf-8"><style>
          body {{ margin:0; background:#ffffff; font-family:Segoe UI, Arial; }}
          .khung {{ width:{rong}px; margin:16px; border-radius:8px; overflow:hidden; box-shadow:0 2px 8px #0003; }}
          .dau {{ background:#2d2d2d; color:#eee; padding:8px 14px; font-size:14px; }}
          .lenh {{ background:#1e1e1e; color:#9cdcfe; padding:10px 14px 0 14px; font:13px Consolas, monospace; white-space:pre-wrap; }}
          pre {{ background:#1e1e1e; color:#d4d4d4; margin:0; padding:10px 14px 14px 14px; font:13px Consolas, monospace;
                 white-space:pre-wrap; word-break:break-all; }}
        </style></head><body><div class="khung">
          <div class="dau">{html.escape(tieu_de)}</div>
          <div class="lenh">$ {html.escape(lenh)}</div>
          <pre>{html.escape(chr(10).join(dong))}</pre>
        </div></body></html>"""
        p = self.trang
        p.set_content(noi_dung)
        duong = self.thu_muc / ten_file
        p.locator(".khung").screenshot(path=str(duong))
        return duong.name

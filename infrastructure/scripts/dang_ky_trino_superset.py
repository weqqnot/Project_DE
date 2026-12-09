"""
=====================================================================
ĐĂNG KÝ KẾT NỐI TRINO TRONG SUPERSET (tự động hoá bước 8 của docs/dung-may-moi.md)
=====================================================================
Tạo database "Trino - Iceberg" trong Superset:
  - URI      : trino://superset_service@trino:8443/iceberg   (HTTPS, chỉ đọc iceberg)
  - Root cert: CA của Trino (infrastructure/trino/.auth/files/tls/ca.crt)
  - Mật khẩu : biến TRINO_SUPERSET_PASSWORD trong file env (KHÔNG in ra màn hình)
  - Bật "Expose in SQL Lab"
Đã có database backend trino rồi thì bỏ qua (chạy lại nhiều lần vẫn an toàn).

Cách chạy (từ thư mục gốc repo, Superset đang chạy):
    python infrastructure/scripts/dang_ky_trino_superset.py --env-file .env
=====================================================================
"""
import argparse
import http.cookiejar
import json
import subprocess
import sys
import urllib.error
import urllib.request


def doc_env(duong_dan):
    bien = {}
    with open(duong_dan, encoding="utf-8") as f:
        for dong in f:
            dong = dong.strip()
            if dong and not dong.startswith("#") and "=" in dong:
                ten, gia_tri = dong.split("=", 1)
                bien[ten.strip()] = gia_tri.strip().strip('"').strip("'")
    return bien


def main():
    p = argparse.ArgumentParser(description="Dang ky ket noi Trino trong Superset")
    p.add_argument("--env-file", default=".env")
    p.add_argument("--ca", default="infrastructure/trino/.auth/files/tls/ca.crt")
    tham_so = p.parse_args()

    env = doc_env(tham_so.env_file)
    for ten in ("COMPOSE_PROJECT_NAME", "SUPERSET_ADMIN_USER", "SUPERSET_ADMIN_PASSWORD", "TRINO_SUPERSET_PASSWORD"):
        if not env.get(ten):
            print(f"THIEU bien {ten} trong {tham_so.env_file}")
            sys.exit(1)
    with open(tham_so.ca, encoding="utf-8") as f:
        chung_chi_ca = f.read()

    # Tìm cổng host của Superset trong đúng project
    kq = subprocess.run(["docker", "compose", "-p", env["COMPOSE_PROJECT_NAME"], "port", "superset", "8088"],
                        capture_output=True, text=True, timeout=60)
    goc = "http://127.0.0.1:" + kq.stdout.strip().rsplit(":", 1)[1]

    trinh_duyet = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))

    def goi(phuong_thuc, duong, du_lieu=None, header_them=None):
        header = {"Content-Type": "application/json", "Referer": goc}
        header.update(header_them or {})
        noi_dung = json.dumps(du_lieu).encode() if du_lieu is not None else None
        yeu_cau = urllib.request.Request(goc + duong, data=noi_dung, headers=header, method=phuong_thuc)
        try:
            with trinh_duyet.open(yeu_cau, timeout=60) as tra_loi:
                return tra_loi.status, json.loads(tra_loi.read() or b"{}")
        except urllib.error.HTTPError as loi:
            return loi.code, json.loads(loi.read() or b"{}")

    ma, kq = goi("POST", "/api/v1/security/login", {"username": env["SUPERSET_ADMIN_USER"],
                                                     "password": env["SUPERSET_ADMIN_PASSWORD"],
                                                     "provider": "db", "refresh": False})
    if ma != 200:
        print(f"Dang nhap Superset that bai (HTTP {ma})")
        sys.exit(1)
    xac_thuc = {"Authorization": "Bearer " + kq["access_token"]}
    _, kq = goi("GET", "/api/v1/security/csrf_token/", header_them=xac_thuc)
    xac_thuc["X-CSRFToken"] = kq["result"]

    _, kq = goi("GET", "/api/v1/database/?q=(page_size:100)", header_them=xac_thuc)
    da_co = [d for d in kq.get("result", []) if d.get("backend") == "trino"]
    if da_co:
        print(f"Da co ket noi Trino: '{da_co[0]['database_name']}' (id {da_co[0]['id']}) -> bo qua")
        return

    thong_tin_dang_nhap = {"auth_method": "basic",
                           "auth_params": {"username": "superset_service",
                                           "password": env["TRINO_SUPERSET_PASSWORD"]}}
    ma, kq = goi("POST", "/api/v1/database/", {
        "database_name": "Trino - Iceberg",
        "sqlalchemy_uri": "trino://superset_service@trino:8443/iceberg",
        "expose_in_sqllab": True,
        "server_cert": chung_chi_ca,
        "masked_encrypted_extra": json.dumps(thong_tin_dang_nhap),
    }, header_them=xac_thuc)
    if ma in (200, 201):
        print(f"Da tao ket noi 'Trino - Iceberg' (id {kq.get('id')})")
    else:
        # Không in toàn bộ phản hồi để tránh lộ thông tin cấu hình
        print(f"Tao ket noi that bai (HTTP {ma}): {str(kq.get('message', kq))[:200]}")
        sys.exit(1)


if __name__ == "__main__":
    main()

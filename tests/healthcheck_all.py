"""
healthcheck_all.py
==================
Chạy script này để kiểm tra TOÀN BỘ hạ tầng Lakehouse tự động.
Mỗi check sẽ in ra: [PASS] hoặc [FAIL] + lý do.

Cách chạy:
    python tests/healthcheck_all.py

Yêu cầu:
    - Docker đang chạy
    - docker-compose stack đã up
    - Python 3.8+, không cần cài thêm package (chỉ dùng stdlib + subprocess)
"""

import subprocess
import sys
import json
import urllib.request
import urllib.error
from datetime import datetime

# ─────────────────── Helper ───────────────────
PASS = "\033[92m[PASS]\033[0m"
FAIL = "\033[91m[FAIL]\033[0m"
INFO = "\033[94m[INFO]\033[0m"

results = []   # lưu kết quả để in bảng tổng kết cuối cùng

def check(name, fn):
    """Chạy 1 hàm kiểm tra, bắt exception, in kết quả."""
    try:
        output = fn()
        print(f"  {PASS} {name}")
        if output:
            print(f"         → {output}")
        results.append((name, "PASS", output or ""))
    except Exception as e:
        print(f"  {FAIL} {name}")
        print(f"         → {e}")
        results.append((name, "FAIL", str(e)))

def docker_inspect(container, field):
    """Lấy giá trị field từ docker inspect."""
    r = subprocess.run(
        ["docker", "inspect", container, f"--format={{{{.{field}}}}}"],
        capture_output=True, text=True, timeout=10
    )
    if r.returncode != 0:
        raise RuntimeError(f"Container '{container}' không tìm thấy: {r.stderr.strip()}")
    return r.stdout.strip()

def http_get(url, timeout=8):
    """Gọi HTTP GET, trả về (status_code, body_text)."""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="ignore")
    except urllib.error.HTTPError as e:
        return e.code, str(e)
    except Exception as e:
        raise RuntimeError(f"Không kết nối được {url}: {e}")

def docker_exec(container, *cmd):
    """Chạy lệnh bên trong container, trả về stdout."""
    r = subprocess.run(
        ["docker", "exec", container] + list(cmd),
        capture_output=True, text=True, timeout=20
    )
    if r.returncode != 0:
        raise RuntimeError(r.stderr.strip() or r.stdout.strip())
    return r.stdout.strip()

def section(title):
    print(f"\n{'═'*60}")
    print(f"  {title}")
    print(f"{'═'*60}")


# ══════════════════════════════════════════════════════════════
# BƯỚC 1 — Kiểm tra Docker daemon
# ══════════════════════════════════════════════════════════════
section("BƯỚC 1 │ Docker Daemon & Stack")

check("Docker daemon đang chạy",
    lambda: subprocess.run(["docker", "info"], capture_output=True, timeout=10, check=True) and "OK")

check("Docker Compose stack 'lakehouse' có container",
    lambda: (
        out := subprocess.run(
            ["docker", "ps", "--filter", "name=lakehouse", "--format", "{{.Names}}"],
            capture_output=True, text=True, timeout=10
        ).stdout.strip(),
        f"{len(out.splitlines())} container đang chạy" if out else (_ for _ in ()).throw(RuntimeError("Không có container nào!"))
    )[-1]
)


# ══════════════════════════════════════════════════════════════
# BƯỚC 2 — PostgreSQL
# ══════════════════════════════════════════════════════════════
section("BƯỚC 2 │ PostgreSQL (port 5432)")

check("Container postgres HEALTHY",
    lambda: (
        s := docker_inspect("postgres", "State.Health.Status"),
        s if s == "healthy" else (_ for _ in ()).throw(RuntimeError(f"Status = '{s}' (chưa healthy)"))
    )[-1]
)

check("Database 'airflow' tồn tại",
    lambda: (
        out := docker_exec("postgres", "psql", "-U", "postgres", "-tAc",
                           "SELECT datname FROM pg_database WHERE datname='airflow'"),
        out if out == "airflow" else (_ for _ in ()).throw(RuntimeError("DB airflow không tồn tại"))
    )[-1]
)

check("Database 'superset' tồn tại",
    lambda: (
        out := docker_exec("postgres", "psql", "-U", "postgres", "-tAc",
                           "SELECT datname FROM pg_database WHERE datname='superset'"),
        out if out == "superset" else (_ for _ in ()).throw(RuntimeError("DB superset không tồn tại"))
    )[-1]
)

check("Database 'iceberg_catalog_lakehouse' tồn tại",
    lambda: (
        out := docker_exec("postgres", "psql", "-U", "postgres", "-tAc",
                           "SELECT datname FROM pg_database WHERE datname='iceberg_catalog_lakehouse'"),
        out if out == "iceberg_catalog_lakehouse" else (_ for _ in ()).throw(RuntimeError("DB iceberg_catalog_lakehouse không tồn tại"))
    )[-1]
)

check("User 'airflow' kết nối DB airflow (SELECT 1)",
    lambda: docker_exec("postgres", "psql", "-U", "airflow", "-d", "airflow", "-tAc", "SELECT 1")
)

check("User 'superset' kết nối DB superset (SELECT 1)",
    lambda: docker_exec("postgres", "psql", "-U", "superset", "-d", "superset", "-tAc", "SELECT 1")
)

check("User 'iceberg' kết nối DB iceberg_catalog_lakehouse (SELECT 1)",
    lambda: docker_exec("postgres", "psql", "-U", "iceberg", "-d", "iceberg_catalog_lakehouse", "-tAc", "SELECT 1")
)


# ══════════════════════════════════════════════════════════════
# BƯỚC 3 — MinIO
# ══════════════════════════════════════════════════════════════
section("BƯỚC 3 │ MinIO (API: 9000, Console: 9001)")

check("Container minio HEALTHY",
    lambda: (
        s := docker_inspect("minio", "State.Health.Status"),
        s if s == "healthy" else (_ for _ in ()).throw(RuntimeError(f"Status = '{s}'"))
    )[-1]
)

check("MinIO S3 API /minio/health/live → HTTP 200",
    lambda: (
        status, _ := http_get("http://localhost:9000/minio/health/live"),
        f"HTTP {status}" if status == 200 else (_ for _ in ()).throw(RuntimeError(f"HTTP {status}"))
    )[-1]
)

check("MinIO Console UI → HTTP 200",
    lambda: (
        status, _ := http_get("http://localhost:9001"),
        f"HTTP {status}" if status in (200, 302) else (_ for _ in ()).throw(RuntimeError(f"HTTP {status}"))
    )[-1]
)

check("Bucket 'warehouse' tồn tại trong MinIO",
    lambda: (
        out := docker_exec("minio", "mc", "ls", "local/warehouse"),
        f"Bucket warehouse OK — {out[:60] if out else 'empty'}"
    )[-1]
)


# ══════════════════════════════════════════════════════════════
# BƯỚC 4 — Iceberg REST Catalog
# ══════════════════════════════════════════════════════════════
section("BƯỚC 4 │ Iceberg REST Catalog (port 8181)")

check("Container iceberg-rest đang chạy",
    lambda: (
        s := docker_inspect("iceberg-rest", "State.Status"),
        s if s == "running" else (_ for _ in ()).throw(RuntimeError(f"Status = '{s}'"))
    )[-1]
)

check("API /v1/config phản hồi JSON hợp lệ",
    lambda: (
        status, body := http_get("http://localhost:8181/v1/config"),
        json.loads(body) and f"HTTP {status} — JSON OK"
        if status == 200
        else (_ for _ in ()).throw(RuntimeError(f"HTTP {status}: {body[:100]}"))
    )[-1]
)

check("API /v1/namespaces phản hồi",
    lambda: (
        status, body := http_get("http://localhost:8181/v1/namespaces"),
        f"HTTP {status} — {body[:80]}"
        if status == 200
        else (_ for _ in ()).throw(RuntimeError(f"HTTP {status}"))
    )[-1]
)

check("Log iceberg-rest không có JDBC ERROR",
    lambda: (
        r := subprocess.run(
            ["docker", "logs", "iceberg-rest", "--tail", "50"],
            capture_output=True, text=True, timeout=10
        ),
        logs := (r.stdout + r.stderr).lower(),
        "No JDBC error in last 50 lines"
        if "exception" not in logs and "error" not in logs
        else (_ for _ in ()).throw(RuntimeError("Có lỗi trong log! Chạy: docker logs iceberg-rest"))
    )[-1]
)


# ══════════════════════════════════════════════════════════════
# BƯỚC 5 — Spark
# ══════════════════════════════════════════════════════════════
section("BƯỚC 5 │ Apache Spark (Master: 7077/8080, Worker: 8081)")

check("Container spark-master đang chạy",
    lambda: (
        s := docker_inspect("spark-master", "State.Status"),
        s if s == "running" else (_ for _ in ()).throw(RuntimeError(f"Status = '{s}'"))
    )[-1]
)

check("Container spark-worker đang chạy",
    lambda: (
        s := docker_inspect("spark-worker", "State.Status"),
        s if s == "running" else (_ for _ in ()).throw(RuntimeError(f"Status = '{s}'"))
    )[-1]
)

check("Spark Master UI → HTTP 200",
    lambda: (
        status, _ := http_get("http://localhost:8080"),
        f"HTTP {status}"
        if status == 200
        else (_ for _ in ()).throw(RuntimeError(f"HTTP {status}"))
    )[-1]
)

check("Spark Worker UI → HTTP 200",
    lambda: (
        status, _ := http_get("http://localhost:8081"),
        f"HTTP {status}"
        if status == 200
        else (_ for _ in ()).throw(RuntimeError(f"HTTP {status}"))
    )[-1]
)

check("Spark Master UI chứa thông tin worker",
    lambda: (
        status, body := http_get("http://localhost:8080"),
        "Worker ALIVE" if "ALIVE" in body or "Workers" in body
        else (_ for _ in ()).throw(RuntimeError("Không tìm thấy worker trong Spark UI"))
    )[-1]
)


# ══════════════════════════════════════════════════════════════
# BƯỚC 6 — Trino
# ══════════════════════════════════════════════════════════════
section("BƯỚC 6 │ Trino Query Engine (port 8082)")

check("Container trino đang chạy",
    lambda: (
        s := docker_inspect("trino", "State.Status"),
        s if s == "running" else (_ for _ in ()).throw(RuntimeError(f"Status = '{s}'"))
    )[-1]
)

check("Trino UI → HTTP 200",
    lambda: (
        status, _ := http_get("http://localhost:8082"),
        f"HTTP {status}"
        if status in (200, 302)
        else (_ for _ in ()).throw(RuntimeError(f"HTTP {status}"))
    )[-1]
)

check("Trino /v1/info → không còn starting",
    lambda: (
        status, body := http_get("http://localhost:8082/v1/info"),
        info := json.loads(body) if status == 200 else {},
        f"starting={info.get('starting')} | nodeVersion={info.get('nodeVersion',{}).get('version','?')}"
        if not info.get("starting", True)
        else (_ for _ in ()).throw(RuntimeError("Trino vẫn đang khởi động (starting=true)"))
    )[-1]
)


# ══════════════════════════════════════════════════════════════
# BƯỚC 7 — Airflow
# ══════════════════════════════════════════════════════════════
section("BƯỚC 7 │ Apache Airflow (port 8083)")

check("Container airflow-webserver HEALTHY",
    lambda: (
        s := docker_inspect("airflow-webserver", "State.Health.Status"),
        s if s == "healthy" else (_ for _ in ()).throw(RuntimeError(f"Status = '{s}'"))
    )[-1]
)

check("Container airflow-scheduler đang chạy",
    lambda: (
        s := docker_inspect("airflow-scheduler", "State.Status"),
        s if s == "running" else (_ for _ in ()).throw(RuntimeError(f"Status = '{s}'"))
    )[-1]
)

check("Airflow /health → webserver + scheduler healthy",
    lambda: (
        status, body := http_get("http://localhost:8083/health"),
        h := json.loads(body) if status == 200 else {},
        ws_status := h.get("webserver", {}).get("status", "?"),
        sc_status := h.get("scheduler", {}).get("status", "?"),
        f"webserver={ws_status} | scheduler={sc_status}"
        if ws_status == "healthy" and sc_status == "healthy"
        else (_ for _ in ()).throw(RuntimeError(f"webserver={ws_status} scheduler={sc_status}"))
    )[-1]
)


# ══════════════════════════════════════════════════════════════
# BƯỚC 8 — Superset
# ══════════════════════════════════════════════════════════════
section("BƯỚC 8 │ Apache Superset (port 8088)")

check("Container superset đang chạy",
    lambda: (
        s := docker_inspect("superset", "State.Status"),
        s if s == "running" else (_ for _ in ()).throw(RuntimeError(f"Status = '{s}'"))
    )[-1]
)

check("Superset UI → HTTP 200/302",
    lambda: (
        status, _ := http_get("http://localhost:8088"),
        f"HTTP {status}"
        if status in (200, 302)
        else (_ for _ in ()).throw(RuntimeError(f"HTTP {status}"))
    )[-1]
)


# ══════════════════════════════════════════════════════════════
# BẢNG TỔNG KẾT
# ══════════════════════════════════════════════════════════════
total   = len(results)
passed  = sum(1 for _, s, _ in results if s == "PASS")
failed  = total - passed

print(f"\n{'═'*60}")
print(f"  📊 KẾT QUẢ TỔNG HỢP  —  {datetime.now().strftime('%d/%m/%Y %H:%M:%S')}")
print(f"{'═'*60}")
print(f"  Tổng: {total}  │  PASS: {passed}  │  FAIL: {failed}")
print(f"{'─'*60}")

if failed > 0:
    print("  ❌ CÁC CHECK THẤT BẠI:")
    for name, status, msg in results:
        if status == "FAIL":
            print(f"     • {name}")
            print(f"       {msg}")
    print()

rate = passed / total * 100 if total else 0
if rate == 100:
    print("  ✅ Tất cả check PASS — Hạ tầng sẵn sàng!")
elif rate >= 80:
    print(f"  ⚠️  {rate:.0f}% PASS — Một số service cần kiểm tra lại")
else:
    print(f"  🔴 {rate:.0f}% PASS — Hạ tầng có vấn đề nghiêm trọng")

print(f"{'═'*60}\n")
sys.exit(0 if failed == 0 else 1)

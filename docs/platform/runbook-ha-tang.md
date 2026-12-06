# Runbook sự cố hạ tầng — theo 4 nhóm lỗi trang 12 của đề bài

> Chủ sở hữu: Data Platform. Lỗi của pipeline và dữ liệu nằm ở `docs/tong-hop-loi-va-cach-fix.md` (DE) và tài liệu DataOps.
>
> **Bước 0 cho mọi sự cố:** chạy `python infrastructure/scripts/platform_check.py`. Mục nào FAIL thì đi thẳng tới phần tương ứng bên dưới.

Cách đọc mỗi lỗi: **Triệu chứng** → **Lệnh kiểm tra** → **Cách sửa**.

---

## 1. Port bị chiếm

Mọi cổng chỉ mở trên `127.0.0.1` của máy:

| Cổng máy | Dịch vụ | Cổng máy | Dịch vụ |
|---|---|---|---|
| 5432 | Postgres (đổi được bằng `POSTGRES_HOST_PORT`) | 8083 | Airflow UI |
| 1521 | Oracle | 8088 | Superset |
| 9000 / 9001 | MinIO API / Console | 8082 | Trino HTTPS |
| 8080 / 8081 | Spark master / worker UI | 8025 / 1025 | Mailpit UI / SMTP |

**Triệu chứng:** `docker compose up` báo `Bind for 127.0.0.1:XXXX failed: port is already allocated`. Service đó không lên.

**Kiểm tra (PowerShell):**
```powershell
Get-NetTCPConnection -LocalPort 5432 -State Listen | Select-Object OwningProcess
Get-Process -Id <OwningProcess>          # chương trình nào đang giữ cổng
```

**Sửa:**
- Tắt chương trình đang giữ cổng, ví dụ Postgres cài sẵn trên Windows.
- Với Postgres: đặt `POSTGRES_HOST_PORT=5433` trong `.env`, rồi chạy `docker compose up -d postgres`.
- Cổng khác: đổi **số bên trái** trong `ports:` của `docker-compose.yml`, ví dụ `"127.0.0.1:18088:8088"`. Không đổi số bên phải, vì các service gọi nhau bằng cổng trong mạng Docker.

---

## 2. Thiếu RAM / disk

**Triệu chứng:**
- Pipeline chậm bất thường.
- Container tự khởi động lại.
- Log Oracle báo `Heavy swapping`.
- Airflow webserver báo `Worker was sent SIGKILL`.
- Task Spark báo `exit code 137`.

**Kiểm tra:**
```bash
docker info --format '{{.MemTotal}}'                     # RAM cấp cho Docker (cần >= 7.5 GB)
docker stats --no-stream                                 # RAM từng container
docker inspect -f '{{.Name}} OOMKilled={{.State.OOMKilled}} Restarts={{.RestartCount}}' $(docker ps -aq)
docker system df                                         # dung lượng image, volume, build cache
```

**Sửa:**
- **RAM của Docker quá ít:** đặt `.wslconfig` theo `van-hanh-platform.md` mục 2.1. Công thức: RAM = tổng RAM máy − 4 GB, tối đa 12 GB; swap 4 GB.
- **Một container bị `OOMKilled=true` lặp lại:**
  1. Tăng `mem_limit` của container đó.
  2. Nếu là JVM, tăng cả heap: Trino ở `jvm.config`, Spark ở `spark-defaults.conf` (phải hỏi DE trước).
- **Máy 12 GB đang chạy pipeline lớn:** tạm dừng Superset bằng `docker compose stop superset superset-worker superset-beat`.
- **Đĩa đầy:**
  - `docker builder prune` xoá build cache (an toàn, chỉ phải build lại lâu hơn).
  - Log Airflow phình (mục 10 của script nghiệm thu FAIL): `docker compose run --rm airflow-log-cleanup`. Lệnh này xoá log cũ hơn 30 ngày; muốn giữ ít hơn thì đặt `AIRFLOW_LOG_RETENTION_DAYS` trong `.env`.
  - Bảng đầy đủ những thứ có thể phình và cách dọn từng thứ: `van-hanh-platform.md` mục 8.
  - **Không** dùng `docker compose down -v`, vì lệnh này xoá luôn dữ liệu.

---

## 3. Sai volume path hoặc permission

**Triệu chứng:**
- Container báo `Permission denied` hoặc `No such file or directory` khi khởi động.
- Trino báo `File does not exist: /etc/trino/rules.json`.
- Airflow không thấy DAG.
- `pg-backup` không ghi được bản sao lưu.

**Kiểm tra:**
```bash
docker compose config | grep -A3 volumes                 # đường dẫn thật đang được gắn
docker inspect <container> -f '{{range .Mounts}}{{.Source}} -> {{.Destination}}{{"\n"}}{{end}}'
docker compose exec <service> ls -la <đường dẫn trong container>
git status                                              # file cấu hình có bị xoá/đổi không
```

**Sửa:**
- Chạy lệnh từ **thư mục gốc repo**, vì đường dẫn `./infrastructure/...` tính từ thư mục chạy lệnh.
- Thiếu file cấu hình sau khi đổi nhánh git: `git checkout <nhánh đúng> -- <file>`, rồi `docker compose up -d --force-recreate <service>`. Container đang chạy vẫn giữ cấu hình cũ cho tới khi được tạo lại.
- **Kiểm tra file override:** nếu `.env` có `COMPOSE_FILE=...` trỏ tới file ngoài repo, file đó có thể thay đè cấu hình (xem `van-hanh-platform.md` mục 1).
- **Quyền log Airflow:** Airflow chạy với uid 50000. Trên Linux: `sudo chown -R 50000:0 infrastructure/airflow/logs`.

---

## 4. Trino không kết nối được catalog / S3

**Triệu chứng:**
- SQL Lab hoặc Trino báo một trong các lỗi: `Access Denied`, `Catalog 'iceberg' not found`, `Failed to connect to iceberg-rest`, `S3 403 Forbidden`, `NoSuchBucket`.
- `daily_report` báo HTTP 502.

**Kiểm tra theo thứ tự từ trong ra ngoài:**
```bash
docker compose ps minio iceberg-rest trino trino-proxy               # 1. dịch vụ còn khoẻ?
docker compose exec airflow-scheduler curl -s http://iceberg-rest:8181/v1/config   # 2. catalog trả lời?
docker compose config | grep -E 'CATALOG_URI|CATALOG_WAREHOUSE'      # 3. đúng DB catalog và bucket?
docker compose logs --tail 50 trino | grep -iE 'error|denied'        # 4. Trino báo gì?
docker compose logs --tail 20 trino-proxy                            # 5. proxy (cho daily_report)
```

**Sửa theo lỗi:**

| Lỗi | Nguyên nhân thường gặp | Cách sửa |
|---|---|---|
| `Access Denied` | Đúng thiết kế: tài khoản dịch vụ chỉ được đọc `iceberg` | Xem `infrastructure/trino/etc/rules.json`. Không mở quyền ghi cho `superset_service` |
| `Authentication failed` | Mật khẩu trong `.env` lệch với `password.db` | Làm theo `docs/xac-thuc-trino.md` |
| `S3 403 Forbidden` | User `lakehouse-app` không có quyền trên bucket đang dùng | Thêm bucket vào `MINIO_APP_BUCKETS`, rồi chạy `docker compose up -d minio-init` |
| `NoSuchBucket` hoặc bảng rỗng | Catalog trỏ sai bucket (thường do file override) | Kiểm bước 3. Bucket chuẩn là `lakehouse` |
| `daily_report` lỗi 502 | Proxy giữ IP cũ của Trino | Đã sửa ngày 06/12 (proxy tự tra lại IP). Nếu vẫn lỗi: `docker compose restart trino-proxy` |
| `Catalog not found` | Trino khởi động khi chưa có file catalog | `docker compose up -d --force-recreate trino` |

---

## Sau khi sửa

1. Chạy lại `python infrastructure/scripts/platform_check.py`: phải đạt 10/10.
2. Chạy thử một pipeline: `docker compose exec airflow-scheduler airflow dags test customers_pipeline`.
3. Ghi lỗi mới vào `docs/tong-hop-loi-va-cach-fix.md` (báo DE) hoặc vào file này (lỗi hạ tầng).

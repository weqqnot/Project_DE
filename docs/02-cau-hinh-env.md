# 02. Cấu hình `.env`

`.env` là nơi **duy nhất** chứa mật khẩu và cài đặt riêng của máy. Tạo từ `.env.example` ([01-cai-dat.md bước 4](01-cai-dat.md#bước-4-tạo-file-env)). Git bỏ qua `.env`: không commit, không gửi qua chat, không dán vào tài liệu.

Tài liệu này chỉ ghi **tên biến** và ý nghĩa, không ghi giá trị thật.

---

## 1. Danh sách biến

Cột **Bắt buộc**: `có` = thiếu thì `docker compose` báo lỗi hoặc service không lên; `—` = có giá trị mặc định.

### Chung

| Biến | Bắt buộc | Mặc định | Ý nghĩa |
|---|---|---|---|
| `COMPOSE_PROJECT_NAME` | — | `lakehouse` | Tiền tố tên volume và mạng Docker. Đổi tên này = Docker coi là một bộ khác, **không thấy dữ liệu cũ** |

### Oracle (nguồn)

| Biến | Bắt buộc | Ý nghĩa |
|---|---|---|
| `ORACLE_PASSWORD` | có | Mật khẩu `SYS`/`SYSTEM`/`PDBADMIN` của Oracle XE |
| `ORACLE_APP_USER` | có | Schema nguồn, mặc định `lakehouse` (Oracle hiển thị `LAKEHOUSE`). Spark và Trino catalog `oracle` đọc bằng tài khoản này |
| `ORACLE_APP_USER_PASSWORD` | có | Mật khẩu của `ORACLE_APP_USER` |

### MinIO (kho file)

| Biến | Bắt buộc | Mặc định | Ý nghĩa |
|---|---|---|---|
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | có | | Tài khoản quản trị MinIO. Chỉ người quản trị dùng (Console http://localhost:9001) |
| `MINIO_APP_ACCESS_KEY`, `MINIO_APP_SECRET_KEY` | có | | Tài khoản ứng dụng: Spark, Trino, Iceberg REST dùng để đọc/ghi file. `minio-init` tự tạo. Secret ≥ 8 ký tự |
| `MINIO_APP_BUCKETS` | — | `lakehouse` | Bucket tài khoản ứng dụng được đọc/ghi, cách nhau dấu phẩy. Phải gồm bucket chứa dữ liệu Iceberg (`lakehouse`) |

### PostgreSQL (metadata)

| Biến | Bắt buộc | Mặc định | Ý nghĩa |
|---|---|---|---|
| `POSTGRES_USER`, `POSTGRES_PASSWORD` | có | | Superuser Postgres |
| `POSTGRES_HOST_PORT` | — | `5432` | Cổng mở ra máy. Đổi `5433` nếu máy đã có Postgres |
| `AIRFLOW_DB_PASSWORD` | có | | Mật khẩu role `airflow` (DB metadata Airflow) |
| `SUPERSET_DB_PASSWORD` | có | | Mật khẩu role `superset`. **Chỉ dùng** `A–Z a–z 0–9 _ . -` (ký tự `@ : / ? #` làm vỡ chuỗi kết nối) |
| `ICEBERG_CATALOG_DB_PASSWORD` | có | | Mật khẩu role `iceberg` (danh mục bảng Iceberg) |
| `BACKUP_RETENTION_DAYS` | — | `14` | Giữ bản sao lưu Postgres bao nhiêu ngày |
| `BACKUP_INTERVAL_SECONDS` | — | `86400` | Bao lâu sao lưu một lần |
| `BACKUP_DATABASES` | — | trống = mọi DB | Giới hạn DB được sao lưu (cách nhau dấu phẩy) |

### Airflow

| Biến | Bắt buộc | Mặc định | Ý nghĩa |
|---|---|---|---|
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | có | | Tài khoản đăng nhập http://localhost:8083 (tạo ở lần chạy đầu) |
| `AIRFLOW__WEBSERVER__SECRET_KEY` | có | | Khoá ký session web. Chuỗi ngẫu nhiên bất kỳ |
| `AIRFLOW__CORE__FERNET_KEY` | có | | Khoá mã hoá mật khẩu Connection/Variable trong DB Airflow. Sinh bằng lệnh ở mục 2 |
| `AIRFLOW_ALERT_EMAIL_TO` | — | `alerts@example.com` | Hộp thư nhận email DAG thành công/thất bại |
| `AIRFLOW_ALERT_SMTP_*` (6 biến) | — | Mailpit | Mặc định gửi vào Mailpit (http://localhost:8025). Gửi Gmail thật: bỏ `#` ở 6 dòng, xem [06-van-hanh-pipeline.md](06-van-hanh-pipeline.md#6-email-thông-báo) |
| `AIRFLOW_LOG_RETENTION_DAYS` | — | `30` | Không có trong `.env.example`. `airflow-log-cleanup` xoá log task cũ hơn số ngày này |

### Trino

| Biến | Bắt buộc | Ý nghĩa |
|---|---|---|
| `TRINO_AIRFLOW_PASSWORD` | có cho DAG dùng Trino | Mật khẩu `airflow_service`, đưa vào Airflow Connection `trino_default`. Không chứa `"` hoặc `\` |
| `TRINO_SUPERSET_PASSWORD` | có cho bước nối Superset | Mật khẩu `superset_service`. Chỉ script `dang_ky_trino_superset.py` đọc biến này |

Mật khẩu `hocvien` **không** nằm trong `.env`. Mọi mật khẩu Trino thật sự được lưu ở `infrastructure/trino/.auth/files/password.db` (bcrypt, Git bỏ qua); hai biến trên chỉ là bản sao để Airflow và script dùng. Chi tiết: [09-tai-khoan-phan-quyen.md](09-tai-khoan-phan-quyen.md#4-trino).

### Superset

| Biến | Bắt buộc | Mặc định | Ý nghĩa |
|---|---|---|---|
| `SUPERSET_ADMIN_USER`, `SUPERSET_ADMIN_PASSWORD` | có | | Tài khoản đăng nhập http://localhost:8088 |
| `SUPERSET_SECRET_KEY` | có | | Khoá mã hoá của Superset. **Không đổi sau lần chạy đầu** (mất khả năng giải mã kết nối đã lưu) |
| `SUPERSET_BASE_URL` | — | `http://localhost:8088` | URL gắn vào link trong email cảnh báo |
| `REDIS_PASSWORD` | có | | Mật khẩu Valkey (hàng đợi của Superset worker). Không chứa `"` hoặc `\` |

---

## 2. Sinh khoá ngẫu nhiên

```powershell
# Fernet key cho AIRFLOW__CORE__FERNET_KEY
python -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
# Chuỗi ngẫu nhiên cho các SECRET_KEY và mật khẩu
python -c "import secrets;print(secrets.token_urlsafe(32))"
```

`token_urlsafe` chỉ sinh `A–Z a–z 0–9 _ -`, dùng được cho mọi biến kể cả `SUPERSET_DB_PASSWORD`.

**Đúng khi thấy:** sau khi sửa `.env`, `docker compose config --quiet` không in gì.

---

## 3. Đổi mật khẩu sau khi đã chạy

Script khởi tạo (tạo user Oracle, role Postgres, user MinIO) **chỉ chạy ở lần đầu**, khi volume còn trống. Sửa `.env` sau đó **không** đổi mật khẩu trong hệ thống, mà làm lệch `.env` với mật khẩu thật. Phải đổi ở cả hai nơi:

| Biến | Đổi trong hệ thống bằng | Rồi khởi động lại |
|---|---|---|
| `ORACLE_APP_USER_PASSWORD` | `ALTER USER lakehouse IDENTIFIED BY "<mới>";` (sqlplus `/ as sysdba`, container `XEPDB1`) | `airflow-scheduler`, `trino` |
| `AIRFLOW_DB_PASSWORD`, `SUPERSET_DB_PASSWORD`, `ICEBERG_CATALOG_DB_PASSWORD` | `ALTER ROLE <airflow\|superset\|iceberg> PASSWORD '<mới>';` trong `psql -U postgres` | service dùng DB đó |
| `MINIO_APP_SECRET_KEY` | Sửa `.env` rồi `docker compose up -d minio-init` (script cập nhật user) | `spark-*`, `airflow-scheduler`, `trino`, `iceberg-rest` |
| `TRINO_*_PASSWORD` | Đổi trong `password.db`: [09-tai-khoan-phan-quyen.md](09-tai-khoan-phan-quyen.md#đổi-mật-khẩu) | `airflow-scheduler` (Airflow) hoặc chạy lại `dang_ky_trino_superset.py` (Superset) |
| `AIRFLOW__CORE__FERNET_KEY` | Đặt `"mới,cũ"`, khởi động lại, chạy `airflow rotate-fernet-key`, rồi bỏ khoá cũ | `airflow-*` |

Sau khi khởi động lại: `docker compose up -d <service>` (compose tự tạo lại container khi `.env` đổi).

---

## 4. File ghi đè cấu hình

Nếu `.env` có dòng `COMPOSE_FILE=...` trỏ tới file ngoài repo, file đó có thể thay đè cấu hình compose (bucket, catalog). Máy dùng chung **không** đặt `COMPOSE_FILE`. Kiểm tra cấu hình thật đang dùng:

```powershell
docker compose config | Select-String -Pattern 'CATALOG_URI|CATALOG_WAREHOUSE'
```

**Đúng khi thấy:** `CATALOG_WAREHOUSE` trỏ `s3://lakehouse/...`.

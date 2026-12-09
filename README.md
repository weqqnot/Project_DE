# Project DE — Hạ tầng Lakehouse (phần Data Platform)

Airflow điều phối, Spark xử lý, Iceberg quản lý bảng, MinIO giữ tệp và Trino chạy SQL. Superset SQL Lab là nơi người dùng gửi và lưu câu truy vấn.

> **Nhánh này chỉ chứa phần dựng hạ tầng** của nhóm 5: Docker Compose, Dockerfile, cấu hình từng service. Code pipeline (`src/`), DAG và tài liệu đầy đủ nằm ở nhánh của DE/DataOps, trưởng nhóm sẽ gộp sau.

## Chạy nhanh

Cần Docker Desktop (Compose 2.24.0 trở lên) và cấp cho Docker khoảng 8 GB RAM. Mở PowerShell tại thư mục này:

```powershell
Copy-Item .env.example .env
docker compose up -d --build
```

Lần đầu mất khoảng 15–20 phút để tải và build image. Xong khi `docker compose ps -a` cho thấy mọi service chạy lâu đều `healthy`, còn `trino-auth-init`, `airflow-init`, `superset-init`, `minio-init`, `airflow-log-cleanup` đều `Exited (0)`. Không cần làm thêm bước nào:
- tài khoản và chứng chỉ HTTPS của Trino do `trino-auth-init` tự tạo;
- kết nối `Trino - Iceberg` trong Superset do `superset-init` tự tạo.

Tài khoản đăng nhập (giá trị lab trong `.env`):

| Nơi | Tài khoản | Mật khẩu |
|---|---|---|
| Airflow, Superset | `admin` | `change-me` |
| MinIO | `minioadmin` | `change-me` |
| Trino (tự gõ SQL) | `hocvien` | `hocvien-lab` |

```mermaid
flowchart LR
    Source[Oracle và CSV] --> Spark
    Airflow -->|Gửi job| Spark
    Spark -->|Ghi Bronze, Silver, Gold| Iceberg
    Iceberg -->|Lưu tệp| MinIO[MinIO · lakehouse]
    Trino -->|Đọc bảng| Iceberg
    SQLLab[Superset SQL Lab] -->|Gửi SQL| Trino
```

Bronze tiếp nhận dữ liệu từ nguồn, Silver làm sạch và kiểm tra, Gold cung cấp bảng phục vụ nghiệp vụ. PostgreSQL lưu metadata của Airflow, Superset và danh mục Iceberg. Spark dùng tên catalog `lakehouse`, Trino dùng tên `iceberg`. Cả hai dùng chung danh mục Iceberg và bucket `lakehouse`.

## Bắt đầu từ đâu

1. [Dựng máy mới trên Windows](docs/dung-may-moi.md): hướng dẫn từng bước cho người lần đầu, **bước 0 đến bước 8**. Bước 9–11 chạy pipeline, cần code của DE/DataOps.
2. [Xác thực Trino](docs/xac-thuc-trino.md): tài khoản, HTTPS, phân quyền, đổi mật khẩu.

## 1. Yêu cầu

- Docker Desktop với WSL2 backend trên Windows và Docker Compose 2.24.0 trở lên.
- RAM cấp cho Docker tối thiểu khoảng 8 GB.

## 2. Mật khẩu trong `.env`

`.env.example` có sẵn giá trị lab (mật khẩu, Fernet key) để chạy được ngay. Dùng ngoài máy lab thì đổi hết các giá trị đó **trước lần `up` đầu tiên**, và không đưa `.env` lên Git.

- Mọi mật khẩu chỉ khai báo trong `.env`. Không file cấu hình nào ghi mật khẩu: MinIO đi qua khối `x-s3-env` (`AWS_*`) trong `docker-compose.yml`, catalog Trino đọc bằng `${ENV:...}`.
- Đổi mật khẩu xong thì chạy `docker compose up -d` để tạo lại container. Riêng Oracle và Postgres trên volume đã có thì phải đổi thêm bằng `ALTER USER`, vì script khởi tạo chỉ chạy lần đầu.
- `SUPERSET_DB_PASSWORD` không được chứa `@ : / ? #`, vì mật khẩu này bị ghép vào chuỗi kết nối Postgres của Superset. `TRINO_AIRFLOW_PASSWORD` không được chứa `"` hoặc `\`.

- Mật khẩu Trino (`TRINO_*_PASSWORD`) chỉ được dùng ở lần `up` đầu. Đổi sau đó thì làm theo [xác thực Trino](docs/xac-thuc-trino.md).

## 3. Chạy hạ tầng

```powershell
docker compose up -d --build
docker compose ps -a
```

Sau đó mở thử từng giao diện ở mục 4: trang nào cũng phải mở được.

Dừng và giữ dữ liệu: `docker compose stop`. Lệnh `docker compose down -v` **xoá cả volume**, tức mất dữ liệu.

## 4. Truy cập các service

| Service | URL |
|---|---|
| MinIO Console | http://localhost:9001 |
| Spark Master UI | http://localhost:8080 |
| Trino UI | https://localhost:8082 |
| Airflow Webserver | http://localhost:8083 |
| Superset | http://localhost:8088 |

Mọi cổng chỉ mở trên `127.0.0.1`. Tài khoản Trino xem ở [hướng dẫn xác thực Trino](docs/xac-thuc-trino.md). Tài khoản các service khác nằm trong `.env` (các biến `*_ADMIN_USER` / `*_ADMIN_PASSWORD`, `*_ROOT_USER` / `*_ROOT_PASSWORD`).

## 5. Cấu trúc thư mục

```
.
├── .env.example                # Mẫu cấu hình: copy thành .env rồi điền giá trị thật
├── docker-compose.yml          # Toàn bộ service hạ tầng (healthcheck, mem_limit, cổng 127.0.0.1)
├── docs/
│   ├── dung-may-moi.md         # Dựng từ đầu trên Windows, từng bước
│   ├── platform/giai-thich-cau-hinh.md  # Vì sao từng dòng cấu hình có giá trị đó, cách rollback
│   └── xac-thuc-trino.md       # Tài khoản, HTTPS, phân quyền Trino
└── infrastructure/
    ├── airflow/                # Dockerfile (jar Spark có kiểm SHA-256), config/; dags/, plugins/ để trống (DE/DataOps bổ sung khi gộp)
    ├── spark/                  # Dockerfile (Python 3.12) + conf/spark-defaults.conf (Iceberg, S3, JDBC)
    ├── trino/                  # etc/ (catalog, xác thực mật khẩu, rules.json phân quyền) + init-auth.sh (tự tạo tài khoản, chứng chỉ)
    ├── superset/               # Dockerfile (driver Trino) + superset_config.py + dang_ky_trino.py (tự nối Superset với Trino)
    ├── postgres/init/          # Tạo DB cho Airflow, Superset, Iceberg catalog
    ├── minio/                  # init-minio.sh: bucket lakehouse, versioning, user ứng dụng
    ├── backup/                 # pg_backup.sh: sao lưu Postgres hằng ngày, giữ 14 ngày
    └── airflow-log-cleanup/    # Dọn log Airflow cũ
```

File cấu hình hạ tầng không có comment. Lý do và cách rollback của từng dòng nằm trong [giải thích cấu hình](docs/platform/giai-thich-cau-hinh.md).

`docker-compose.yml` còn mount `src/`, `tests/jobs`, `tests/silver`, `tests/gold` và `data/` vào Airflow để chạy pipeline. Trên nhánh này các thư mục đó không có, Docker tạo thư mục rỗng. Hạ tầng vẫn lên đủ, chỉ có pipeline là chưa chạy được.

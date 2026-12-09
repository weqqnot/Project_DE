# Project DE — Hạ tầng Lakehouse (phần Data Platform)

Airflow điều phối, Spark xử lý, Iceberg quản lý bảng, MinIO giữ tệp và Trino chạy SQL. Superset SQL Lab là nơi người dùng gửi và lưu câu truy vấn.

> **Nhánh này chỉ chứa phần dựng hạ tầng** của nhóm 5: Docker Compose, Dockerfile, cấu hình từng service, script kiểm tra. Code pipeline (`src/`), test và tài liệu đầy đủ nằm ở nhánh `ngntrongnam` / `main` của repo nhóm.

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

1. [Dựng máy mới trên Windows](docs/dung-may-moi.md): làm **bước 0 đến bước 8**. Mỗi bước có kết quả để đối chiếu. Bước 9–11 chạy pipeline, cần code `src/` của nhánh nhóm.
2. [Xác thực Trino](docs/xac-thuc-trino.md): tạo tài khoản, chứng chỉ HTTPS, nối Superset.

## 1. Yêu cầu

- Docker Desktop với WSL2 backend trên Windows và Docker Compose 2.24.0 trở lên.
- RAM cấp cho Docker tối thiểu khoảng 8 GB.

## 2. Cấu hình lần đầu

Mở PowerShell tại thư mục có `docker-compose.yml`:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Điền giá trị thật vào `.env` và giữ tệp này ngoài Git.

- Mọi mật khẩu chỉ khai báo trong `.env`. Không file cấu hình nào ghi mật khẩu: MinIO đi qua khối `x-s3-env` (`AWS_*`) trong `docker-compose.yml`, catalog Trino đọc bằng `${ENV:...}`.
- Đổi mật khẩu xong thì chạy `docker compose up -d` để tạo lại container. Riêng Oracle và Postgres trên volume đã có thì phải đổi thêm bằng `ALTER USER`, vì script khởi tạo chỉ chạy lần đầu.
- `SUPERSET_DB_PASSWORD` không được chứa `@ : / ? #`, vì mật khẩu này bị ghép vào chuỗi kết nối Postgres của Superset. `TRINO_AIRFLOW_PASSWORD` không được chứa `"` hoặc `\`.

## 3. Chạy hạ tầng

Trước lần khởi động đầu tiên trên mỗi máy, tạo chứng chỉ và tài khoản Trino theo [bước chuẩn bị xác thực](docs/xac-thuc-trino.md#3-chuẩn-bị-mật-khẩu-và-chứng-chỉ).

```powershell
docker compose config --quiet      # không in gì là cấu hình hợp lệ
docker compose up -d --build
docker compose ps -a
```

Lần đầu cần tải image và build. Khi xong, các service chạy lâu đều `healthy`. `airflow-init`, `superset-init`, `minio-init` và `airflow-log-cleanup` kết thúc với `Exited (0)`.

Kiểm tra toàn bộ hạ tầng bằng một lệnh. Script chỉ đọc, không sửa gì:

```powershell
python infrastructure/scripts/platform_check.py
```

Chưa chạy pipeline thì mục 3, 5, 8 (bảng Gold) và mục 13 (dữ liệu Oracle nguồn) báo FAIL. Đó là kết quả đúng, xem bước 7 của [hướng dẫn dựng](docs/dung-may-moi.md).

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
├── docker-compose.test.yml     # Stack thử cô lập, dùng với infrastructure/scripts/stack_thu.ps1
├── docs/
│   ├── dung-may-moi.md         # Dựng từ đầu trên Windows, từng bước
│   ├── platform/giai-thich-cau-hinh.md  # Vì sao từng dòng cấu hình có giá trị đó, cách rollback
│   └── xac-thuc-trino.md       # Tài khoản, HTTPS, phân quyền Trino
└── infrastructure/
    ├── airflow/                # Dockerfile (jar Spark có kiểm SHA-256), config/; dags/, plugins/ để trống (DE/DataOps bổ sung khi gộp)
    ├── spark/                  # Dockerfile (Python 3.12) + conf/spark-defaults.conf (Iceberg, S3, JDBC)
    ├── trino/                  # etc/ (catalog, xác thực mật khẩu, rules.json phân quyền) + init-auth.sh
    ├── superset/               # Dockerfile (driver Trino) + superset_config.py
    ├── postgres/init/          # Tạo DB cho Airflow, Superset, Iceberg catalog
    ├── minio/                  # init-minio.sh: bucket lakehouse, versioning, user ứng dụng
    ├── backup/                 # pg_backup.sh: sao lưu Postgres hằng ngày, giữ 14 ngày
    ├── airflow-log-cleanup/    # Dọn log Airflow cũ
    ├── scripts/                # platform_check.py, quet_log.py (quét log), stack_thu.ps1, đối soát dữ liệu thử
    └── testdata/               # Sinh dữ liệu giả cho stack thử
```

File cấu hình hạ tầng không có comment. Lý do và cách rollback của từng dòng nằm trong [giải thích cấu hình](docs/platform/giai-thich-cau-hinh.md).

`docker-compose.yml` còn mount `src/`, `tests/jobs`, `tests/silver`, `tests/gold` và `data/` vào Airflow để chạy pipeline. Trên nhánh này các thư mục đó không có, Docker tạo thư mục rỗng. Hạ tầng vẫn lên đủ, chỉ có pipeline là chưa chạy được.

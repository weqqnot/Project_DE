# Project DE — Hạ tầng Lakehouse

Airflow điều phối, Spark xử lý, Iceberg quản lý bảng, MinIO giữ tệp và Trino chạy SQL. Superset SQL Lab là nơi người dùng gửi và lưu câu truy vấn.

## Bắt đầu từ đâu

1. [Bản đồ hạ tầng](docs/platform/ban-do-ha-tang.md): mỗi service để làm gì, đáp ứng hạng mục nào của đề bài.
2. [Dựng máy mới trên Windows](docs/dung-may-moi.md): dựng stack từ đầu, mỗi bước có kết quả để đối chiếu.
3. [Mục lục tài liệu](docs/README.md): mọi tài liệu khác, xếp theo việc cần làm.
4. [Biên bản bàn giao cho trưởng nhóm](docs/platform/ban-giao/truong-nhom-2026-12-09.md): nghiệm thu nhanh bằng 5 lệnh và các việc còn mở.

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

## 1. Yêu cầu

- Docker Desktop với WSL2 backend trên Windows và Docker Compose 2.24.0 trở lên.
- RAM trống tối thiểu khoảng 8GB.

## 2. Cài đặt lần đầu sau khi clone

Sau khi lấy đúng nhánh của nhóm, mở PowerShell tại thư mục có `docker-compose.yml`.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

`.env.example` có sẵn giá trị lab (mật khẩu, Fernet key, 3 mật khẩu Trino) nên copy xong là chạy được. Dùng ngoài lab thì đổi hết trước lần `up` đầu và giữ `.env` ngoài Git. Airflow mặc định kết nối Oracle Docker tại `oracle-db:1521/XEPDB1`. Dữ liệu Oracle nằm trong volume của máy đang chạy. Clone mới cần nạp bốn bảng nguồn trước khi chạy DAG nghiệp vụ. Đặt CSV theo nhóm bảng dưới `data/customers`, `data/products`, `data/stores` và `data/sales`.

> Mọi password chỉ khai báo trong `.env`. Spark và Trino không còn hardcode credential: MinIO đi qua khối `x-s3-env` (`AWS_*`) trong `docker-compose.yml`, catalog Trino đọc bằng `${ENV:...}`. Đổi password xong chỉ cần `docker compose up -d` để recreate container. Riêng mật khẩu Oracle và Postgres trên volume đã tồn tại thì phải đổi thêm bằng `ALTER USER`, vì script init chỉ chạy lần đầu.

> **Riêng `SUPERSET_DB_PASSWORD` — không được chứa ký tự `@ : / ? #`...** Password này bị nhúng vào connection string nội bộ của Superset; Superset/Alembic tự ghép lại chuỗi này ở nhiều điểm mà không có cách override từ bên ngoài, nên ký tự URL-reserved sẽ làm vỡ kết nối tới Postgres (chi tiết xem [docs/huong-dan-chay-ha-tang.md](docs/huong-dan-chay-ha-tang.md) mục 2). `AIRFLOW_DB_PASSWORD` không bị giới hạn này (đã tự xử lý qua script `render_db_conn.py`).

Nếu đã chạy bản cũ dùng bucket `warehouse`, đọc [quy trình chuyển kho lưu trữ](docs/huong-dan-chay-ha-tang.md#8-chuyển-dữ-liệu-từ-bucket-warehouse) trước khi áp dụng cấu hình mới.

## 3. Chạy hạ tầng

Chứng chỉ, tài khoản Trino (`trino-auth-init`) và kết nối Superset → Trino (`superset-init`) được tạo tự động khi bật, mật khẩu lấy từ `.env`. Chi tiết: [xác thực Trino](docs/xac-thuc-trino.md#3-chuẩn-bị-mật-khẩu-và-chứng-chỉ).

```powershell
docker compose config --quiet
docker compose up -d --build oracle-db spark-worker trino airflow-scheduler airflow-webserver superset mailpit
```

Dừng nếu `config --quiet` báo lỗi. Lần đầu cần tải và build image (thư viện Spark đã nằm sẵn trong image Airflow). Khi stack sẵn sàng, các dịch vụ dài hạn ở trạng thái `Up`, còn `trino-auth-init`, `airflow-init` và `superset-init` kết thúc với mã `0`.

Lệnh trên bật luồng pipeline, SQL Lab và Mailpit. Nếu cần lịch báo cáo định kỳ, làm theo mục Superset Reports trong [hướng dẫn Windows](docs/dung-may-moi.md#phụ-lục-b-báo-cáo-định-kỳ-của-superset).

```powershell
docker compose ps -a
docker compose exec -T airflow-scheduler airflow jobs check --job-type SchedulerJob --local
docker compose exec -T airflow-scheduler airflow pools get spark
docker compose exec -T minio mc ls local
```

Các task Spark dùng pool `spark` 1 slot (tạo bởi `airflow-init`) nên chạy lần lượt trên worker 2 core / 2G. Khi worker hiển thị `ALIVE`, chạy `test_bronze_connectivity` để kiểm tra kết nối. Kết quả mong đợi trong các bảng `test_connectivity` là 2 dòng Bronze, 2 dòng Silver và 1 dòng Gold. Dữ liệu nguồn và lượt chạy nghiệp vụ được đối chiếu riêng. [Airflow Pools](https://airflow.apache.org/docs/apache-airflow/2.9.3/administration-and-deployment/pools.html)

Dùng `docker compose stop` khi cần dừng và giữ dữ liệu. `docker compose down -v` xóa volume của stack. [Hướng dẫn vận hành](docs/huong-dan-chay-ha-tang.md) · [Docker Compose · Tùy chọn volume](https://docs.docker.com/reference/cli/docker/compose/down/)

## 4. Truy cập nhanh các service

| Service | URL |
|---|---|
| MinIO Console | http://localhost:9001 |
| Spark Master UI | http://localhost:8080 |
| Trino UI | https://localhost:8082 |
| Airflow Webserver | http://localhost:8083 |
| Superset | http://localhost:8088 |

Port được khai báo trong `docker-compose.yml` (mục `ports`). Tài khoản Trino và cách nhập chứng chỉ lab được mô tả trong [hướng dẫn xác thực Trino](docs/xac-thuc-trino.md). Tài khoản các service khác xem trong `.env` (các biến `*_ADMIN_USER` / `*_ADMIN_PASSWORD`, `*_ROOT_USER` / `*_ROOT_PASSWORD`).

Để tạo dashboard vận hành trong Superset và thu thập Docker metrics trên máy local, làm theo [hướng dẫn dựng Ops Dashboard](docs/ops-dashboard-quickstart.md).

## 5. Cấu trúc thư mục

```
project-de/
├── .env.example              # Mẫu cấu hình, copy thành .env rồi điền giá trị thật
├── docker-compose.yml        # Toàn bộ service hạ tầng (giải thích từng dòng: docs/platform/giai-thich-cau-hinh.md)
├── data/<bảng>/YYYY-MM-DD.csv  # Nguồn CSV (customers, products, stores, sales)
├── docs/                     # Tài liệu, mục lục ở docs/README.md
│   ├── platform/             # Tài liệu của Data Platform: bản đồ, vận hành, runbook, nghiệm thu, bàn giao
│   ├── design/               # Thiết kế cột (xlsx, csv) và notebook thiết kế bảng Oracle
│   └── architecture/ review/ # Kiến trúc kỹ thuật; đánh giá hạ tầng 12/2026
├── infrastructure/           # Dockerfile và cấu hình từng service
│   ├── airflow/
│   │   ├── dags/             # Đang có 2 bộ DAG, chờ DataOps chốt một bộ:
│   │   │                     #   (a) 1 DAG / bảng: customers, stores, products -> sales (*_pipeline.py)
│   │   │                     #   (b) DAG tổng full_pipeline_dag gọi bronze_dag -> silver_dag -> gold_dag
│   │   │                     #   alert_smoke_test: thử email cảnh báo
│   │   ├── plugins/          # dag_common.py (tham số chạy, email cảnh báo), ingest_operator.py
│   │   └── config/           # render_db_conn.py
│   ├── postgres/init/        # Tạo DB cho Airflow, Superset, Iceberg catalog
│   ├── minio/                # init-minio.sh: bucket lakehouse, versioning, user ứng dụng
│   ├── spark/                # Dockerfile (Python 3.12) + conf/spark-defaults.conf (Iceberg, S3, JDBC)
│   ├── superset/             # Dockerfile (driver Trino) + superset_config.py
│   ├── trino/                # etc/ (catalog, xác thực, rules.json phân quyền) + init-auth.sh
│   ├── backup/               # pg_backup.sh: sao lưu Postgres hằng ngày, giữ 14 ngày
│   ├── airflow-log-cleanup/  # Dọn log Airflow cũ
│   ├── scripts/              # Kiểm tra của Platform: platform_check.py, quet_log.py, stack_thu.ps1, đối soát
│   └── testdata/             # Sinh dữ liệu giả cho stack thử
├── monitoring/               # DataOps: thu Docker metrics, dựng Ops Dashboard trên Superset
├── src/                      # Code Spark (mount vào /opt/airflow/src)
│   ├── config/               # Khai báo bảng: bronze_tables, silver_tables, gold_tables, dq_rules (.yaml)
│   ├── sql/ddl/<tầng>/       # Cột và kiểu của từng bảng Iceberg: bronze, silver, gold, quarantine, audit
│   ├── common/               # Dùng chung: tạo bảng, ghi Iceberg (MERGE, SCD2), DQ, nhật ký, watermark
│   ├── ingestion/            # bronze_ingestor.py: Oracle / CSV -> Bronze
│   ├── transform/            # silver_runner.py + tables/<bảng>.py: Bronze -> Silver
│   └── serving/              # gold_runner.py  + tables/<bảng>.py: Silver -> Gold
└── tests/
    ├── silver/               # pytest, chạy local không cần Docker: python -m pytest
    ├── dags/ jobs/           # DAG thử test_bronze_connectivity (cũ, không mount vào Airflow)
    └── testkit.py            # SparkSession + Iceberg in-memory cho pytest
```

Test của `bronze/`, `gold/`, `common/` bị mất khi merge nhánh `testpipeline`, DE đang khôi phục ([bàn giao DE](docs/platform/ban-giao/de-2026-12-08.md) mục 2).

File cấu hình hạ tầng (compose, Dockerfile, Spark, Trino, script `.sh`) không có comment. Lý do và cách rollback của từng dòng nằm trong [giải thích cấu hình](docs/platform/giai-thich-cau-hinh.md).

Thêm bảng mới không cần sửa runner: khai báo trong `src/config/<tầng>_tables.yaml`, viết `tables/<bảng>.py`, thêm DDL `src/sql/ddl/<tầng>/<bảng>.sql`. Hướng dẫn chi tiết ở đầu mỗi file yaml.

## 6. Tài liệu chi tiết

Mọi tài liệu được xếp theo việc cần làm trong [mục lục tài liệu](docs/README.md). Hay dùng nhất:

- [Dựng máy mới trên Windows](docs/dung-may-moi.md): kiểm tra kết nối, nạp hai nguồn, chạy lại và đối chiếu kết quả.
- [Xác thực Trino](docs/xac-thuc-trino.md): tạo tài khoản, bật HTTPS, kiểm tra CLI và nối Superset.
- [Vận hành Data Platform](docs/platform/van-hanh-platform.md) và [runbook sự cố](docs/platform/runbook-ha-tang.md): việc hằng ngày, sao lưu, khôi phục, xử lý lỗi.
- [Tổng hợp lỗi và cách sửa](docs/tong-hop-loi-va-cach-fix.md): lỗi đã gặp, nguyên nhân, cách sửa.

# Project DE — Hạ tầng Lakehouse

Airflow điều phối, Spark xử lý, Iceberg quản lý bảng, MinIO giữ tệp và Trino chạy SQL. Superset SQL Lab là nơi người dùng gửi và lưu câu truy vấn.

Nếu dựng từ đầu, mở [hướng dẫn dựng và nghiệm thu trên Windows](docs/dung-may-moi.md). Mỗi bước có kết quả để đối chiếu.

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

Điền thông tin của môi trường lab trong `.env` và giữ tệp này ngoài Git. Airflow mặc định kết nối Oracle Docker tại `oracle-db:1521/XEPDB1`. Dữ liệu Oracle nằm trong volume của máy đang chạy. Clone mới cần nạp bốn bảng nguồn trước khi chạy DAG nghiệp vụ. Đặt CSV theo nhóm bảng dưới `data/customers`, `data/products`, `data/stores` và `data/sales`.

> Credential MinIO và Oracle chỉ khai báo trong `.env`. Catalog Trino (`infrastructure/trino/etc/catalog/*.properties`) đọc qua `${ENV:...}`, còn Spark nhận `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` do `docker-compose.yml` truyền vào. Không ghi mật khẩu vào file config được commit. Sau khi đổi giá trị trong `.env`, chạy `docker compose up -d` để tạo lại container. Riêng mật khẩu Oracle và Postgres trên volume đã tồn tại thì phải đổi thêm bằng `ALTER USER`, vì script init chỉ chạy lần đầu.

> **Riêng `SUPERSET_DB_PASSWORD` — không được chứa ký tự `@ : / ? #`...** Password này bị nhúng vào connection string nội bộ của Superset; Superset/Alembic tự ghép lại chuỗi này ở nhiều điểm mà không có cách override từ bên ngoài, nên ký tự URL-reserved sẽ làm vỡ kết nối tới Postgres (chi tiết xem [docs/huong-dan-chay-ha-tang.md](docs/huong-dan-chay-ha-tang.md) mục 2). `AIRFLOW_DB_PASSWORD` không bị giới hạn này (đã tự xử lý qua script `render_db_conn.py`).

Nếu đã chạy bản cũ dùng bucket `warehouse`, đọc [quy trình chuyển kho lưu trữ](docs/huong-dan-chay-ha-tang.md#8-chuyển-dữ-liệu-từ-bucket-warehouse) trước khi áp dụng cấu hình mới.

## 3. Chạy hạ tầng

Trước lần khởi động đầu tiên trên mỗi máy, tạo chứng chỉ và tài khoản Trino theo [bước chuẩn bị xác thực](docs/xac-thuc-trino.md#3-chuẩn-bị-mật-khẩu-và-chứng-chỉ).

```powershell
docker compose config --quiet
docker compose up -d --build oracle-db spark-worker trino airflow-scheduler airflow-webserver superset mailpit
```

Dừng nếu `config --quiet` báo lỗi. Lần đầu cần tải image và thư viện Spark. Cache thư viện được giữ trong volume `airflow_ivy`. Khi stack sẵn sàng, các dịch vụ dài hạn ở trạng thái `Up`, còn `airflow-init` và `superset-init` kết thúc với mã `0`.

Lệnh trên bật luồng pipeline, SQL Lab và Mailpit. Nếu cần lịch báo cáo định kỳ, làm theo mục Superset Reports trong [hướng dẫn Windows](docs/dung-may-moi.md#9-bật-superset-reports-nếu-demo-có-báo-cáo-định-kỳ).

```powershell
docker compose ps -a
docker compose exec -T airflow-scheduler airflow jobs check --job-type SchedulerJob --local
docker compose exec -T airflow-scheduler airflow pools get default_pool
docker compose exec -T minio mc ls local
```

Các task Spark dùng `default_pool` của Airflow. Khi worker hiển thị `ALIVE`, chạy `test_bronze_connectivity` để kiểm tra kết nối. Kết quả mong đợi trong các bảng `test_connectivity` là 2 dòng Bronze, 2 dòng Silver và 1 dòng Gold. Dữ liệu nguồn và lượt chạy nghiệp vụ được đối chiếu riêng. [Airflow Pools](https://airflow.apache.org/docs/apache-airflow/2.9.3/administration-and-deployment/pools.html)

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

## 5. Cấu trúc thư mục

```
project-de/
├── .env.example          # Mẫu file cấu hình, copy thành .env rồi điền giá trị thật
├── docker-compose.yml    # Khai báo toàn bộ service hạ tầng
├── docs/                 # Tài liệu chi tiết
│   ├── docker-compose-guide.md     # Giải thích ý nghĩa từng field trong docker-compose.yml
│   └── huong-dan-chay-ha-tang.md   # Hướng dẫn chạy, truy cập, troubleshooting
├── infrastructure/       # Config, Dockerfile & init script cho từng service
│   ├── airflow/{Dockerfile,config,logs,plugins}/   # Dockerfile: build thêm JDK + pin pyspark
│   ├── oracle/init/
│   ├── postgres/init/
│   ├── spark/{Dockerfile,conf}/       # Dockerfile: build thêm Python 3.12 (khớp driver Airflow)
│   ├── superset/{Dockerfile,superset_config.py}/  # Dockerfile: build thêm driver Trino
│   └── trino/etc/catalog/
├── src/                  # ingestion (Bronze), transform (Silver), serving (Gold) và cấu hình bảng
└── tests/                # DAG thử kết nối và kiểm thử Silver, Gold với dữ liệu mẫu
```

## 6. Tài liệu chi tiết

- [Dựng và nghiệm thu Project DE trên Windows](docs/dung-may-moi.md) — kiểm tra kết nối, nạp hai nguồn, chạy lại và đối chiếu kết quả.
- [Xác thực Trino bằng tên người dùng và mật khẩu](docs/xac-thuc-trino.md) — tạo tài khoản, bật HTTPS, kiểm tra CLI và nối Superset.
- [docs/docker-compose-guide.md](docs/docker-compose-guide.md) — ý nghĩa các trường cấu hình (`environment`, `depends_on`, `healthcheck`...) và vai trò từng service trong `docker-compose.yml`.
- [docs/huong-dan-chay-ha-tang.md](docs/huong-dan-chay-ha-tang.md) — hướng dẫn chạy từng bước, bảng truy cập đầy đủ, cách dừng/xoá, lỗi thường gặp.

# Nghiệm thu 12/2026 — Phần 1: Hiện trạng và baseline

> Người thực hiện: Data Platform. Thời điểm đo: **08/12/2026, 08:09–08:30 (giờ VN)**.
> Mọi bằng chứng đã che mật khẩu/khoá; không đọc hay in nội dung `.env`, `.auth/`, `backups/env/`.

## 1. Bối cảnh đo

| Mục | Giá trị | Nguồn bằng chứng |
|---|---|---|
| Commit | `383d07f` (nhánh `ngntrongnam`) | `git log -1` |
| Git status | sạch, trừ `docs/platform/bao-cao-mentor/` chưa track (của người dùng, giữ nguyên) | `git status --short` |
| Docker | Engine 29.7.2 (API 1.55), Docker Desktop, context `desktop-linux` | `docker version` |
| Compose | v5.4.0 | `docker compose version` |
| Máy | 1 máy Windows 11, 20 GB RAM, 8 CPU; WSL2 giới hạn 8 GB + 4 GB swap (`.wslconfig`, cố ý giả lập máy 12 GB) | `Win32_OperatingSystem`, `.wslconfig` |
| RAM Docker thấy | 7,8 GB | `docker info` |
| Đĩa C trống | ~34 GB | `Get-PSDrive C` |

## 2. Phát hiện lớn: stack chính không chạy dưới tên `lakehouse`

| Tài liệu nói | Thực tế | Bằng chứng | Tác động |
|---|---|---|---|
| Project `lakehouse` (`.env.example`, `dung-may-moi.md`) | `.env` đặt `COMPOSE_PROJECT_NAME=projectde_clone_20261127`; volume dữ liệu là `projectde_clone_20261127_*` (tạo 27/11) | `grep COMPOSE_PROJECT_NAME .env`, `docker volume inspect` | Ai làm theo tài liệu (`-p lakehouse` hoặc `.env` mới) sẽ dựng một stack **rỗng** thay vì stack có dữ liệu |
| "19 service: 15 healthy, 4 exited (0)" | Lúc bắt đầu (08:05) **không có container nào** của stack chính; chỉ còn volume. Docker Desktop đang tắt | `docker compose ps -a` rỗng, `docker compose ls -a` | Stack đã bị `down` (không `-v`) trước đó. Dữ liệu còn nguyên |
| — | Còn 2 project cũ đã dừng: `lakehouse_clean_20261203` (13 container, 5 volume ~3,1 GB), `project-de-warehouse-test` (4 container, 2 volume) | `docker ps -a`, `docker system df -v` | Chiếm đĩa; tên container khác nên **không** xung đột. Theo quyết định của người dùng: giữ nguyên |

Sau khi người dùng duyệt, stack chính được tạo lại container bằng `docker compose up -d` lúc 08:09 (1 phút 42 giây; Compose build lại 3 image do `pull_policy: build`, dùng cache). Kết quả lúc 08:13: **19/19 đúng trạng thái — 15 healthy + 4 `Exited (0)`** (`airflow-init`, `airflow-log-cleanup`, `minio-init`, `superset-init`). Giả thuyết "15 healthy / 4 exited" **đúng sau khi bật lại**, nhưng không đúng ở thời điểm bắt đầu.

## 3. Thành phần đang chạy (stack chính, sau khi bật lại)

| Service | Image (ID rút gọn) | Cổng host | Mạng | RAM giới hạn | RAM lúc nghỉ |
|---|---|---|---|---|---|
| oracle-db | gvenzl/oracle-xe:21-slim (ecdf4302ac3d) | 127.0.0.1:1521 | lakehouse_net | 2,5 GiB | 1,63 GiB |
| minio | bitnamilegacy/minio:2025.4.22-debian-12-r2 (50cec18ac418) | 9000, 9001 | lakehouse_net | 1 GiB | 380 MiB |
| postgres | postgres:16.16-alpine (f2f98726820d) | 5432 | lakehouse + bi | 1 GiB | 77 MiB |
| pg-backup | postgres:16.16-alpine | — | lakehouse_net | 256 MiB | 1 MiB |
| iceberg-rest | tabulario/iceberg-rest:1.6.0 (3b7d31bdfec6) | — (8181 không publish) | lakehouse_net | 640 MiB | 178 MiB |
| spark-master | lakehouse-spark:3.5.5 (04f9da44682f) | 8080 | lakehouse_net | 512 MiB | 205 MiB |
| spark-worker | lakehouse-spark:3.5.5 | 8081 | lakehouse_net | 3,5 GiB | 476 MiB |
| trino | trinodb/trino:455 (cb08dfd4bd58) | 8082→8443 (HTTPS) | lakehouse + bi | 1,5 GiB | 885 MiB |
| airflow-webserver | lakehouse-airflow:2.9.3 (7ddfe097617d) | 8083 | lakehouse_net | 1,5 GiB | 522 MiB |
| airflow-scheduler | lakehouse-airflow:2.9.3 | — | lakehouse_net | 3 GiB | 1,31 GiB |
| superset | lakehouse-superset:3.1.0 (66098299b420) | 8088 | bi_net | 1,5 GiB | 141 MiB |
| superset-worker / beat | lakehouse-superset:3.1.0 | — | bi_net | 1 GiB / 512 MiB | 326 / 130 MiB |
| redis (Valkey) | valkey/valkey:8.1.9-alpine | — | bi_net | 256 MiB | 17 MiB |
| mailpit | axllent/mailpit:v1.34.1 | 8025, 1025 | lakehouse + bi | 128 MiB | 28 MiB |
| 4 service chạy 1 lần | minio-init, airflow-init, airflow-log-cleanup (network none), superset-init | — | — | — | — |

- Không container nào bị `OOMKilled`, `RestartCount = 0`.
- Mọi cổng chỉ publish trên `127.0.0.1`.
- Mọi service chạy dài đều có healthcheck (Trino và Mailpit dùng healthcheck có sẵn trong image).
- Volume: `oracle_data` 3,35 GB, `minio_data` 3,54 GB, `postgres_data` 118 MB, `airflow_ivy` 161 MB, `superset_home` 45 kB.
- **Giả thuyết "Trino ~1,35/1,50 GiB":** lúc nghỉ đo được 885 MiB / 1,5 GiB. Con số 1,35 GiB không có trong tài liệu nào của repo; tài liệu gần nhất ghi "~1,20 GiB" (`backups/reports/…-2026-12-07.md:58`). Mức RAM khi có tải đo ở Phần 3.

## 4. Dữ liệu và catalog

| Kiểm tra | Kết quả | Cách đo |
|---|---|---|
| Namespace Iceberg | audit, bronze, silver, gold, quarantine, legacy_20261206, legacy_20261206b | Iceberg REST `/v1/namespaces`, Trino `SHOW SCHEMAS` |
| Số bảng | audit 2, bronze 5, silver 5, gold 6, quarantine 1, legacy 21 + 14 | `information_schema.tables` |
| `gold.fact_sales` | **1.000.000** (oracle 522.092 / csv 477.908) — **khớp giả thuyết** | `SELECT count(*)` qua Trino HTTPS |
| Các dim gold | dim_customers 1.009.846, dim_products 34.285, dim_stores 599, dim_date 7.305 | như trên |
| bronze.sales / silver.sales / quarantine | 1.000.000 / 1.000.000 / 0 | như trên |
| Bucket MinIO | `lakehouse` (versioning **bật**, ILM `expire-noncurrent-7d`, 1,2 GiB / 5.926 object) và `warehouse` (bucket cũ) | `mc version info`, `mc ilm rule ls`, `mc du` |
| Spark | 1 worker ALIVE, 2 core / 2048 MB | `spark-master:8080/json/` |

## 5. Bảo mật đường đọc

| Kiểm tra | Kết quả |
|---|---|
| Gọi như `daily_report` (HTTP 8080, `X-Trino-User: airflow`) | **HTTP 403 "Authentication over HTTP is not enabled"** — khớp giả thuyết `daily_report` 403 |
| HTTPS 8443 + đúng CA | HTTP 200 |
| HTTPS 8443 không có CA | curl lỗi 60 (không xác minh được chứng chỉ) — đúng kỳ vọng |
| `airflow_service` đọc catalog `oracle` | `Access Denied: Cannot access catalog oracle` — đúng |
| `superset_service` qua SQL Lab đọc `oracle` | bị chặn — đúng |
| Chứng chỉ server Trino | CN=localhost, SAN localhost + trino, hết hạn **02/12/2027** (còn 359 ngày) |
| CA "Project DE Trino Lab CA" | hết hạn **03/12/2027** (còn 360 ngày) |

## 6. Lịch chạy trên stack chính (trạng thái thực, không sửa)

| DAG | Lịch | Trạng thái | Lần chạy gần nhất |
|---|---|---|---|
| `customers_pipeline` | @daily | **đang bật** | `scheduled__2026-12-07` tự chạy khi bật lại stack 08/12 |
| `full_pipeline_DAG` | @daily | **đang bật** | manual 07/12 03:58 UTC — success |
| `products_pipeline`, `stores_pipeline` | @daily | tạm dừng | manual 06/12 — success |
| `sales_pipeline` | Dataset (3 master) | tạm dừng | manual 06/12 — success |
| `daily_report` | Dataset `lakehouse://gold` | tạm dừng | 4 lần manual 05–06/12 success (trước khi nhánh bị reset làm mất bản sửa HTTPS `513257f`) |
| `bronze_ingestion_test`, `silver_transformation_test`, `gold_serving_test` (mount từ `tests/dataops_task1/dags`) | @daily / Dataset | tạm dừng | — |
| `alert_smoke_test` | không lịch | tạm dừng | — |

Hệ quả: `full_pipeline_DAG` và `customers_pipeline` cùng chạy @daily trên **cùng bảng customers**. Đề xuất lịch chốt ở Phần 2.

## 7. Sao lưu

- Bản tự động mới nhất: `20261208T010941Z` (pg-backup sao lưu ngay khi khởi động lại lúc 08:09), trước đó `20261207T081649Z`. Có 2 bản trong 36 giờ.
- Database được dump: airflow, airflow_lakehouse_stage, iceberg_catalog, iceberg_catalog_lakehouse, reload_20261206_024549, superset + globals.
- **MinIO và Oracle không được sao lưu** (chỉ có versioning 7 ngày trên bucket).

## 8. Kết quả bộ kiểm tra mới (chỉ đọc) trên stack chính

`python infrastructure/scripts/platform_check.py` lúc 08:25 → **12/12 PASS, mã thoát 0** (32 giây). Bản cũ không được chạy trên stack chính vì nó có câu `CREATE TABLE`.

## 9. Lệch giữa repo, runtime và tài liệu

| # | Lệch | Thực tế | Nguồn | Tác động |
|---|---|---|---|---|
| L1 | Tên project | `projectde_clone_20261127`, không phải `lakehouse` | §2 | Dựng nhầm stack rỗng |
| L2 | `daily_report` "đã sửa P0-1" (review) | Code hiện tại vẫn gọi `http://trino:8080` → 403 | `daily_report_dag.py:25`, §5 | Báo cáo hằng ngày không chạy được |
| L3 | `iceberg_maintenance` "đã làm P0-3" (review) | Không có DAG/job nào | `ls infrastructure/airflow/dags`, `src/` | Snapshot/file nhỏ tích tụ |
| L4 | RAM giới hạn ở `bo-image-da-chot.md` §6 | minio 1g, iceberg-rest 640m, spark-master 512m, trino 1536m | `docker inspect` | Tài liệu sai số |
| L5 | Số dòng fact_sales trong tài liệu: 547.661 / 550k / 10,5 tr | 1.000.000 | §4 | Tài liệu cũ |
| L6 | `huong-dan-chay-ha-tang.md`: REST `localhost:8181`, Trino HTTP, `down -v` | 8181 không publish; Trino chỉ HTTPS | compose | Làm theo sẽ lỗi / mất dữ liệu |
| L7 | Dấu vết `trino-proxy` | Đã gỡ 07/12 | `van-hanh-platform.md:82`, `bao-cao-tai-khoan-phan-quyen.md:14` | Gây hiểu lầm |
| L8 | Repo không tự dựng lại được nguồn Oracle | `infrastructure/oracle/init/` trống; `data/*` bị `.gitignore` | `.gitignore` | Dựng mới từ commit thì Oracle rỗng, không có CSV |
| L9 | Image tự build không tái lập byte-by-byte | `pull_policy: build` build lại mỗi lần `up`; Dockerfile có `apt-get update` không ghim | compose, Dockerfile | Image ID đổi giữa các lần dựng |
| L10 | `platform_check.py` bản cũ ghi "CHỈ ĐỌC" | có `CREATE TABLE`, không timeout | bản cũ dòng 113, 35 | Đã viết lại (Phần 2) |

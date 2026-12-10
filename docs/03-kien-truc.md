# 03. Kiến trúc

Lakehouse bán lẻ theo mô hình Medallion: dữ liệu từ Oracle và CSV đi qua 3 tầng **Bronze → Silver → Gold**, lưu dạng bảng Iceberg trên MinIO, người dùng truy vấn bằng Superset SQL Lab qua Trino.

---

## 1. Luồng dữ liệu

```mermaid
flowchart LR
    subgraph Nguon["Nguồn"]
        Oracle[(Oracle XE<br/>schema LAKEHOUSE)]
        CSV[/data/&lt;bảng&gt;/YYYY-MM-DD.csv/]
    end
    Airflow -->|spark-submit| Spark
    Oracle --> Spark
    CSV --> Spark
    Spark -->|ghi bảng| REST[Iceberg REST catalog]
    REST -->|metadata| PG[(Postgres)]
    REST -->|file Parquet| MinIO[(MinIO<br/>bucket lakehouse)]
    Trino -->|đọc bảng| REST
    SQLLab[Superset SQL Lab] -->|HTTPS + mật khẩu| Trino
```

| Tầng | Namespace | Nội dung | Cách ghi |
|---|---|---|---|
| Bronze | `bronze` | Dữ liệu thô từ 2 nguồn, mỗi bảng chung cho cả Oracle và CSV (phân biệt bằng `_source_system`) | Chỉ ghi thêm (append) |
| Silver | `silver` | Đã làm sạch, chuẩn hoá, kiểm tra chất lượng. Bảng master giữ lịch sử (SCD2), bảng giao dịch ghi đè (SCD1) | MERGE theo khoá |
| | `quarantine` | Dòng không qua kiểm tra chất lượng, kèm lý do | Chỉ ghi thêm |
| Gold | `gold` | Star schema phục vụ phân tích: `dim_*`, `fact_sales`, `agg_customer_segment` | MERGE theo khoá (copy-on-write) |
| Audit | `audit` | Nhật ký từng lần chạy (`etl_run_log`) và kết quả kiểm tra chất lượng (`dq_check_results`) | Chỉ ghi thêm |

Cột và ý nghĩa từng bảng: [04-mo-hinh-du-lieu.md](04-mo-hinh-du-lieu.md). Luật chất lượng: [05-chat-luong-du-lieu.md](05-chat-luong-du-lieu.md).

**Tên catalog:** Spark gọi catalog là `lakehouse` (`lakehouse.silver.sales`), Trino gọi là `iceberg` (`iceberg.silver.sales`). Hai tên trỏ cùng một danh mục Iceberg REST và cùng bucket `lakehouse`.

---

## 2. Nạp tăng dần (watermark)

Mỗi job chỉ đọc **phần mới**. Mốc (watermark) lấy từ **chính bảng đích**, không có bảng trạng thái riêng:

| Tầng | Mốc | Tính trên |
|---|---|---|
| Bronze, nguồn Oracle | `max(updated_at)` | Dòng `_source_system = 'oracle'` của bảng Bronze |
| Bronze, nguồn CSV | `max(_file_date)` (ngày trong tên file) | Dòng `_source_system = 'csv'` |
| Silver | `max(_ingested_at)` | Bảng Silver **và** dòng của bảng đó trong `quarantine.silver_rejects`, tính riêng từng nguồn |
| Gold `fact_sales` | `max(_silver_updated_at)` | Bảng `gold.fact_sales` |
| Gold `dim_*`, `agg_customer_segment` | Không có mốc | Tính lại toàn bộ, chỉ MERGE dòng thay đổi; không đổi thì SKIPPED |

Hệ quả:
- **Lỡ vài ngày không chạy:** chạy 1 lần là nạp đủ.
- **Chạy lại khi không có gì mới:** không ghi gì, không nhân đôi (Bronze báo *skipped*).
- **Xoá hoặc lùi dữ liệu ở một bảng:** mốc của bảng đó tự lùi theo, lần chạy sau tự xử lý lại phần bị lùi. Cách dùng tính chất này khi có sự cố: [07-xu-ly-su-co.md mục 3](07-xu-ly-su-co.md#3-sự-cố-dữ-liệu).
- Xử lý lại một khoảng ngày **đã nạp**: [06-van-hanh-pipeline.md mục 4](06-van-hanh-pipeline.md#4-xử-lý-lại-một-khoảng-ngày-backfill).

---

## 3. Điều phối

Airflow chạy 1 DAG điều phối `full_pipeline_DAG` (hằng ngày 00:00 UTC = 07:00 giờ Việt Nam), gọi lần lượt 3 DAG con:

```
full_pipeline_DAG:  bronze  >>  silver  >>  gold  >>  pipeline_completed

bronze:  8 task (4 bảng × 2 nguồn)
silver:  [customers, products, stores]  >>  sales
gold:    [dim_products, dim_stores, dim_date, dim_customers]  >>  fact_sales  >>  agg_customer_segment
```

- Mỗi task gọi 1 job Spark (`spark-submit`) xử lý 1 bảng.
- Mọi job Spark dùng pool `spark` **1 slot**: chạy lần lượt từng job, vì worker chỉ có 2 core và RAM vừa đủ cho 1 job.
- Job báo kết quả bằng mã thoát: `0` thành công, `99` không có dữ liệu mới (task *skipped*), `3` không qua kiểm tra chất lượng (task *failed*, **không** thử lại), mã khác (task *failed*, thử lại 1 lần).
- Silver và Gold tự trả bảng về snapshot trước khi ghi nếu kiểm tra chất lượng không đạt hoặc ghi lỗi.

Công tắc từng DAG và cách chạy: [06-van-hanh-pipeline.md](06-van-hanh-pipeline.md).

---

## 4. Dịch vụ

19 service trong `docker-compose.yml`. Cột RAM là giới hạn `mem_limit`, không phải mức dùng thật. Mọi cổng chỉ mở trên `127.0.0.1` (máy khác trong mạng không vào được).

| Service | Image | Cổng máy → URL | RAM | Vai trò |
|---|---|---|---|---|
| `oracle-db` | `gvenzl/oracle-xe:21-slim` | 1521 | 2,5 GB | Nguồn dữ liệu, `localhost:1521/XEPDB1` |
| `minio` | `bitnamilegacy/minio:2025.4.22` | 9000 (API), 9001 → http://localhost:9001 | 1 GB | Lưu file dữ liệu Iceberg |
| `minio-init` | như trên | — | 256 MB | Chạy 1 lần: tạo bucket, bật versioning + giữ bản cũ 7 ngày, tạo tài khoản ứng dụng |
| `postgres` | `postgres:16.16-alpine` | 5432 (`POSTGRES_HOST_PORT`) | 1 GB | 3 database: `airflow`, `superset`, `iceberg_catalog_lakehouse` |
| `pg-backup` | như trên | — | 256 MB | Sao lưu Postgres hằng ngày ([08](08-sao-luu-khoi-phuc.md)) |
| `iceberg-rest` | `tabulario/iceberg-rest:1.6.0` | — (nội bộ 8181) | 640 MB | Danh mục bảng Iceberg chung cho Spark và Trino |
| `spark-master` | `lakehouse-spark:3.5.5` (build) | 8080 → http://localhost:8080 | 512 MB | Điều phối Spark |
| `spark-worker` | như trên | 8081 → http://localhost:8081 | 3,5 GB | Chạy executor: 2 core, `spark.executor.memory=2g` |
| `trino` | `trinodb/trino:455` | 8082 → https://localhost:8082/ui/ | 1,5 GB | SQL trên Iceberg (HTTPS + mật khẩu); catalog `iceberg`, `oracle`, `system` |
| `airflow-init` | `lakehouse-airflow:2.9.3` (build) | — | 1,5 GB | Chạy 1 lần: migrate DB, tạo admin |
| `airflow-webserver` | như trên | 8083 → http://localhost:8083 | 1,5 GB | Giao diện Airflow |
| `airflow-scheduler` | như trên | — | 3 GB | Lập lịch, chạy task; Spark driver chạy trong container này |
| `airflow-log-cleanup` | như trên | — | 64 MB | Chạy 1 lần mỗi `up -d`: xoá log task cũ hơn 30 ngày |
| `superset-init` | `lakehouse-superset:3.1.0` (build) | — | 1,5 GB | Chạy 1 lần: migrate DB, tạo admin |
| `superset` | như trên | 8088 → http://localhost:8088 | 1,5 GB | SQL Lab cho người dùng; cảnh báo chất lượng dữ liệu |
| `superset-worker`, `superset-beat` | như trên | — | 1 GB + 512 MB | Chạy cảnh báo theo lịch (Alerts & Reports) |
| `redis` | `valkey/valkey:8.1.9-alpine` | — | 256 MB | Hàng đợi cho `superset-worker` |
| `mailpit` | `axllent/mailpit:v1.34.1` | 8025 → http://localhost:8025, 1025 (SMTP) | 128 MB | Hộp thư thử: nhận email của Airflow và Superset, không gửi ra ngoài |

Đăng nhập từng giao diện bằng tài khoản nào: [09-tai-khoan-phan-quyen.md](09-tai-khoan-phan-quyen.md#1-tổng-quan).

**Volume** (dữ liệu nằm ngoài container, còn sau khi tạo lại container): `oracle_data`, `minio_data`, `postgres_data`, `superset_home`. `docker compose down -v` xoá các volume này.

**Thư mục máy gắn vào container:** `src/` (code Spark), `data/` (CSV nguồn), `infrastructure/airflow/{dags,plugins,logs}`, `infrastructure/trino/{etc,.auth}`, `backups/postgres`.

---

## 5. Ngân sách RAM

Docker cần **≥ 8 GB** (`.wslconfig`, [01-cai-dat.md bước 2](01-cai-dat.md#bước-2-cấp-ram-cho-docker)). Tổng `mem_limit` của các service chạy thường trực vượt 8 GB, vì không phải service nào cũng dùng hết giới hạn cùng lúc. Lúc pipeline chạy, phần nặng nhất là `airflow-scheduler` (Spark driver) + `spark-worker` + `oracle-db`.

Máy 8 GB nên tắt Trino và Superset trong lúc chạy pipeline lớn:

```powershell
docker compose stop trino superset superset-worker superset-beat
```

Theo dõi RAM thật: [06-van-hanh-pipeline.md mục 5](06-van-hanh-pipeline.md#5-theo-dõi-tài-nguyên).

---

## 6. Vì sao chọn như vậy

| Quyết định | Lý do |
|---|---|
| Iceberg REST catalog lưu trong Postgres | Spark và Trino dùng chung một danh mục; Postgres đã có sẵn cho Airflow, Superset nên không thêm service |
| Một bảng Bronze cho cả 2 nguồn | Silver xử lý một lần cho cả 2 nguồn; mốc vẫn tính riêng từng nguồn qua `_source_system` |
| SCD2 ở Silver, dim Gold chỉ giữ bản hiện tại | Lịch sử nằm một chỗ; Gold đơn giản cho người dùng |
| Gold copy-on-write + MERGE | Bảng đọc nhiều, ghi mỗi ngày 1 lần; copy-on-write giúp Trino đọc nhanh, không phải gộp file xoá |
| Trino HTTPS + mật khẩu | Trino chỉ cho đăng nhập bằng mật khẩu khi chạy HTTPS; tài khoản dịch vụ chỉ được đọc `iceberg` |
| Pool Spark 1 slot | Worker 2 core; chạy song song thì các job tranh RAM và bị kill |
| Superset chỉ dùng SQL Lab và cảnh báo, không làm dashboard | Phạm vi nhóm: Superset là cửa truy vấn dữ liệu |
| Mailpit thay SMTP thật | Thấy được email cảnh báo mà không cần tài khoản thư thật |

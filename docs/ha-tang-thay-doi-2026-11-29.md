# Rà soát & sửa hạ tầng — 27–29/11/2026

Ghi chú các thay đổi hạ tầng (Docker Compose, Spark, Airflow, Trino) sau đợt review: lý do, bằng chứng, kết quả kiểm chứng và việc còn tồn đọng. **Không sửa code trong `src/` hay `tests/`.** Chỉ sửa file cấu hình hạ tầng và 2 tham số timeout trong file DAG silver.

## 1. Tóm tắt

| Vấn đề | Trước | Sau |
|---|---|---|
| Task `submit_csv_bronze` | FAILED các run 26/11, 27/11 (executor crash exit 134) | SUCCESS mọi run sau khi sửa, 0 crash 134 |
| Pipeline đầy đủ (nạp lại từ đầu, 29/11) | — | Bronze 6 phút + Silver 40 phút, **tất cả SUCCESS** (mục 4.3) |
| `silver.sales` nạp lần đầu | Timeout 1h / executor OOM | SUCCESS 10.5M dòng trong 33 phút |
| `spark-worker:/opt/spark/work` | 13 GB (2.1 GB chỉ sau 1 run lỗi) | ~78–155 MB mỗi app, tự dọn sau 1 ngày |
| Jar Spark (cache ivy) | 859 MB trong `/tmp`, mất khi recreate container | 154 MB (78 MB jar) trong named volume `airflow_ivy` |
| `docker-compose.yml` | 363 dòng | ~300 dòng (dùng YAML anchor) |
| `.env.example` | 53 biến | 17 biến (chỉ còn bí mật) |

## 2. Nguyên nhân các lỗi chính

### 2.1 CSV bronze crash (exit 134)

**Triệu chứng:** executor chết với `exit 134` → `ExecutorLostFailure` → `Job aborted ... failed 4 times` → task FAILED. Chỉ job CSV bị.

**Bằng chứng (`hs_err_pid*.log` của executor):**
- Mỗi lần crash ở một chỗ khác nhau trong JVM (SIGSEGV trong G1 GC; `Internal Error signature.cpp: expecting (` với tên class rỗng) → **bộ nhớ metadata JVM bị ghi đè**, không phải thiếu heap (heap chỉ dùng ~100 MB / 1 GB).
- Stack lúc crash luôn nằm trong **vectorized (Arrow) reader của Iceberg** (`VectorizedParquetReader → VectorizedArrowReader → arrow.memory.NettyAllocationManager`), executor chạy Temurin **Java 11**.
- Bước đang chạy là `get_last_watermark()` (`src/common/watermark.py`) — quét `max(_file_date)` trên toàn bảng bronze CSV lớn.

**Fix:** `spark.sql.iceberg.vectorization.enabled=false` (Iceberg đọc row-based — chậm hơn chút nhưng ổn định).

**Lỗi đi kèm:** khi executor crash lặp lại + hết RAM, task Airflow không gửi được heartbeat → scheduler coi là *zombie* và kill task; driver bị kill để lại `/tmp/spark-<uuid>` ~430 MB.

### 2.2 `silver.sales` nạp lần đầu: timeout và OOM

- **Chậm:** nạp lần đầu (watermark silver rỗng) phải xử lý toàn bộ bronze sales. Mỗi dòng qua 3 lần shuffle (dedup window, join FK với `silver.customers`, window DQ-09), 4 hàm SHA-256, `persist()`, rồi `MERGE INTO` phân vùng `months(order_date)`. Với 20M dòng ước tính ≥ 110 phút > `execution_timeout` 1h.
- **OOM (exit 52):** ở bước MERGE ghi Parquet — `DictionaryValuesWriter` của Parquet phình với các cột hash 64 ký tự gần như duy nhất; heap 1 GB chia cho 2 task song song + phần đang giữ cache.
- Các lần chạy hằng ngày sau này chỉ xử lý dữ liệu mới theo watermark (`_ingested_at` trên silver + quarantine) nên không gặp.

## 3. Thay đổi đã thực hiện

| File | Thay đổi | Lý do |
|---|---|---|
| `infrastructure/spark/conf/spark-defaults.conf` | `spark.sql.iceberg.vectorization.enabled=false` | Fix crash CSV (2.1) |
| | `spark.executor.memory=2g` (mặc định 1g) | Fix OOM khi MERGE ghi Parquet (2.2). Worker cấp đúng 2G nên vừa, không cần restart worker |
| | Bỏ `hadoop-aws` + `aws-java-sdk-bundle`; xoá khối `spark.hadoop.fs.s3a.*` | Không nơi nào dùng `s3a://` (Iceberg dùng `S3FileIO`). Jar 430 MB → 78 MB, mỗi executor copy ít hơn 5 lần |
| | `spark.jars.ivy=/opt/airflow/.ivy2` (trước `/tmp/.ivy2`) | Cache jar trong named volume, không tải lại khi recreate |
| `infrastructure/airflow/Dockerfile` | `RUN mkdir -p /opt/airflow/.ivy2` | Named volume thuộc user `airflow`, nếu không spark-submit không ghi được |
| `infrastructure/airflow/dags/silver_transformation_dag.py` | `execution_timeout` 1h → **3h**, `dagrun_timeout` 3h → **4h** | Đủ thời gian cho lần nạp đầu khối lượng lớn |
| `docker-compose.yml` | Volume `airflow_ivy` cho các service Airflow | Đi kèm thay đổi ivy |
| | `spark-worker`: `SPARK_WORKER_OPTS=-Dspark.worker.cleanup.enabled=true -Dspark.worker.cleanup.appDataTtl=86400` | Tự xoá thư mục app đã kết thúc > 1 ngày |
| | `AIRFLOW__WEBSERVER__WORKERS: 2` | Gunicorn 4 worker (~1.2 GB) → ~650–850 MB |
| | Gom cấu hình lặp vào `x-spark-common`, `x-airflow-common`, `x-superset-common`; bỏ flag Spark trùng mặc định, `DATABASE_DIALECT` / `SUPERSET_CONFIG_PATH` (không dùng), mount `./data` ở spark-master | Rút gọn; `docker compose config` trước/sau giống hệt ngoài các điểm liệt kê. **Giữ nguyên networks** |
| | Ghi thẳng image, port, tên DB/user, bucket, cấu hình worker (không đọc từ `.env`) | Version còn ghim ở Dockerfile/`spark-defaults.conf`, đổi qua `.env` dễ lệch |
| | `iceberg-rest`: thêm healthcheck (bash `/dev/tcp` gọi `GET /v1/config`, healthy khi HTTP 200 — image không có curl/wget); `trino` và `airflow-scheduler` đợi `iceberg-rest: service_healthy`; bỏ `trino` → `depends_on: postgres` | Job Spark / query Trino không chạy trước khi catalog sẵn sàng. Kiểm chứng: iceberg-rest healthy, trino và scheduler start sau đó |
| | `superset-init`: thêm `set -e` | Lỗi `db upgrade` / `superset init` làm container thoát lỗi thay vì báo thành công giả. Kiểm chứng: exit 0 (`create-admin ... \|\| true` vẫn bỏ qua khi admin đã có) |
| `infrastructure/trino/etc/catalog/postgresql.properties` | **Xoá** (bản sao lưu ở scratchpad) | Catalog dùng superuser `postgres`, trỏ DB trống, không ai dùng → rủi ro truy cập DB metadata. Kiểm chứng: Trino còn `iceberg`, `oracle`, `system`. README + `huong-dan-chay-ha-tang.md` bỏ các dòng liên quan |
| `.env.example` | Chỉ còn 17 biến bí mật + `COMPOSE_PROJECT_NAME` | Ghi chú đúng ràng buộc password Superset (`[A-Za-z0-9_.-]`) |
| `infrastructure/trino/etc/jvm.config` | `-Xmx2G` → `-Xmx1536M` | Giảm áp lực RAM |
| `infrastructure/trino/etc/config.properties` | `query.max-memory` 2GB → 1GB, `query.max-memory-per-node` 1GB → 900MB | Phải ≤ heap − 30% headroom |
| `docs/docker-compose-guide.md`, `docs/huong-dan-chay-ha-tang.md`, `README.md` | Cập nhật các đoạn về `.env`, `SUPERSET_CONFIG_PATH`, `MINIO_BUCKET`... | Khớp cấu hình mới |

## 4. Kiểm chứng

### 4.1 Sau khi sửa crash (29/11 sáng)
- Container Up; `airflow-init`, `superset-init` exit 0; không lỗi import DAG; Trino healthy với heap mới; volume ivy ghi được.
- `bronze_ingestion` `scheduled__2026-11-28` và `manual__2026-11-29T06:06:13`: **SUCCESS** (CSV + Oracle), 0 crash 134.
- Silver customers / stores / products SUCCESS; `silver_sales` (20M dòng) **dừng tay** ở phút 29 vì chắc chắn vượt timeout 1h.

### 4.2 Lỗi một lần khi cache ivy còn trống
Lần đầu sau khi đổi sang volume `airflow_ivy`, `submit_oracle_bronze` lỗi `Downloaded file size (0) doesn't match expected Content Length`: 2 spark-submit song song cùng tải jar vào cache rỗng. Retry tự động → SUCCESS. Chỉ xảy ra khi volume mới tạo.

### 4.3 Nạp lại toàn bộ từ bronze (29/11 tối)

Người dùng đã sửa dữ liệu CSV (nhỏ hơn nhiều: customers 101 MB → 5 MB, sales 588 MB → 29 MB) và yêu cầu nạp lại từ đầu.

**Làm trống 16 bảng** bằng `DELETE FROM` (giữ schema + snapshot cũ; **không** đụng `audit.etl_run_log`). Snapshot trước khi xoá — dùng để rollback nếu cần (`CALL lakehouse.system.rollback_to_snapshot('<bảng>', <snapshot_id>)`):

| Bảng | Số dòng trước | Snapshot trước khi xoá |
|---|---|---|
| bronze.customers_csv | 1,000,000 | 4580635427916165903 |
| bronze.customers_db | 1,000,000 | 4335294502989917187 |
| bronze.products_csv | 20,000 | 2031130742309274637 |
| bronze.products_db | 25,000 | 6519834156866782656 |
| bronze.stores_csv | 300 | 6202622217681802112 |
| bronze.stores_db | 500 | 8840635059822551059 |
| bronze.sales_csv | 9,999,496 | 2897650987917998986 |
| bronze.sales_db | 10,002,287 | 7413578302306635806 |
| silver.customers | 2,000,000 | 3394558218376369532 |
| silver.products | 45,000 | 4987631568533194200 |
| silver.stores | 799 | 5329451951771359345 |
| silver.sales, quarantine.* (4 bảng) | 0 | — |

**Trong lúc nạp:** tắt Superset + Trino; Oracle chỉ bật trong lúc bronze Oracle chạy.

**Kết quả** (`bronze_ingestion` `manual__2026-11-29T13:34:41` → `silver_transformation` `dataset_triggered__2026-11-29T13:40:26`):

| Task | Dòng | Thời gian | Kết quả |
|---|---|---|---|
| bronze customers_db / sales_db / stores_db / products_db | 1,000,000 / 10,002,287 / 500 / 25,000 | ~4 phút | SUCCESS |
| bronze customers_csv / sales_csv / stores_csv / products_csv | 50,000 / 500,002 / 300 / 20,000 | ~5 phút | SUCCESS |
| silver.customers | 1,050,000 (quarantine 0) | 3 phút | SUCCESS |
| silver.stores | 799 (quarantine 0) | 2 phút | SUCCESS |
| silver.products | 45,000 (quarantine 0) | 2 phút | SUCCESS |
| **silver.sales** | **10,502,289 (quarantine 0)** | **33 phút** | **SUCCESS** |

**Lưu ý trung thực:** trong lúc chạy `silver.sales` vẫn có **1 lần executor OOM (exit 52)** ở bước MERGE ghi Parquet (lần ghi đầu, khi heap còn giữ cache). Spark tự tạo executor mới, tính lại và ghi thành công. → Với khối lượng ~10M dòng, executor 2 GB chạy được nhưng còn **sát giới hạn** (xem mục 5).

## 5. Việc còn tồn đọng (chưa làm)

| # | Việc | Ghi chú |
|---|---|---|
| 1 | Bước MERGE ghi Parquet của bảng lớn còn sát giới hạn heap (OOM 1 lần rồi tự hồi phục) | Cho các lần nạp lớn sau: tăng RAM WSL (`%UserProfile%\.wslconfig`: `memory=10GB`, `swap=4GB`) rồi worker `--memory 4G` + `spark.executor.memory=3g`; hoặc giảm `write.parquet.row-group-size-bytes` của bảng silver.sales. Chạy hằng ngày (incremental) không bị ảnh hưởng |
| 2 | RAM máy sát giới hạn khi bật đủ service (Windows còn ~0.5 GB trống, WSL 7.4 GB) | Khi chạy job nặng nên tắt Superset/Trino |
| 3 | ~~Healthcheck cho `iceberg-rest` + `depends_on: service_healthy`~~ | ✅ Đã làm (mục 3) |
| 4 | ~~`set -e` cho script `superset-init`~~ | ✅ Đã làm (mục 3) |
| 5 | ~~Xoá catalog Trino `postgresql`~~ | ✅ Đã làm (mục 3) |
| 6 | Password MinIO/Postgres/Oracle vẫn hardcode trong `spark-defaults.conf` và catalog Trino | Trino hỗ trợ `${ENV:VAR}`; Spark dùng được env `AWS_ACCESS_KEY_ID/SECRET` |
| 7 | Feature flag `ALERT_REPORTS` của Superset bật nhưng không có Celery worker/beat/Redis | Bỏ flag hoặc bổ sung service |
| 8 | Executor Spark chạy Java 11, driver Airflow chạy Java 17 | Có thể đổi base image `apache/spark:3.5.5-java17` (tag đã kiểm tra tồn tại) rồi thử bật lại vectorization |
| 9 | Dọn Docker ngoài dự án: ~20 GB image không dùng, container/volume project cũ (`lh-*`, `mini_lakehouse_acceptance-*` — volume Oracle 4.4 GB), build cache 1.1 GB | Sau khi dọn cần compact `ext4.vhdx` của WSL mới trả dung lượng cho Windows |

## 6. Lưu ý vận hành

- Đổi port / version image: sửa trực tiếp `docker-compose.yml` (không còn trong `.env`).
- **Không chạy `docker compose down -v`**: xoá volume Postgres = mất metadata Airflow/Superset và Iceberg catalog.
- Lần đầu chạy Spark sau khi tạo mới volume `airflow_ivy` cần internet (~78 MB jar) và có thể gặp lỗi 4.2 một lần.
- Trạng thái DAG khi dừng stack (29/11): `bronze_ingestion` và `silver_transformation` đều **unpaused**.
- Rollback: xoá dòng `spark.sql.iceberg.vectorization.enabled=false` / `spark.executor.memory=2g` (áp dụng cho spark-submit kế tiếp, không cần restart); dữ liệu cũ xem bảng snapshot ở 4.3.

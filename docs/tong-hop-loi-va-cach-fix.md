# Tổng hợp lỗi & cách fix — 27–29/11/2026

Các lỗi gặp trong đợt rà soát hạ tầng và chạy pipeline bronze → silver → gold, kèm nguyên nhân, cách fix và trạng thái. Các file cấu hình đã đổi: mục G. Lệnh theo dõi / debug: [lenh-van-hanh-giam-sat.md](lenh-van-hanh-giam-sat.md).

**Nhận xét chung:** phần lớn lỗi bắt nguồn từ 2 thứ — (1) **Iceberg 1.6.1 vectorized reader** (ban đầu nghĩ do executor Java 11, nhưng đã tái hiện cả trên Java 17 — xem #21), (2) **thiếu RAM** so với khối lượng nạp lần đầu. Lỗi hạ tầng (mục A–C) xử lý bằng cấu hình; lỗi gặp khi làm tầng Gold ở mục E. Kết quả chạy lại E2E: mục F.

Ký hiệu: ✅ đã xử lý · ⚠️ còn tồn đọng / cần lưu ý

---

## A. Lỗi làm pipeline thất bại

| # | Lỗi / triệu chứng | Nguyên nhân gốc | Cách fix | Trạng thái |
|---|---|---|---|---|
| 1 | **Job CSV bronze crash** — executor `exit 134`, `Job aborted ... failed 4 times`, task FAILED (26/11, 27/11) | Iceberg 1.6.1 **vectorized (Arrow) reader** làm hỏng bộ nhớ JVM (`hs_err`: SIGSEGV trong GC, `signature.cpp: expecting (`, `free(): invalid pointer`) khi đọc cột chuỗi (`_file_date`) của bảng lớn. Gặp đầu tiên trên executor Java 11, **sau đó tái hiện cả trên Java 17** (#21) → không phải lỗi riêng Java 11 | `spark.sql.iceberg.vectorization.enabled=false` trong `spark-defaults.conf` (đọc row-based) | ✅ Không còn crash 134 |
| 2 | **Airflow kill task "zombie"** — `Detected zombie job`, `State ... externally set ... Terminating` | Executor crash liên tục + máy hết RAM (swap đầy) → process task không gửi được heartbeat | Fix #1; giảm RAM: Trino heap 2G → 1.5G, webserver 4 → 2 worker; tắt Superset/Trino/Oracle khi chạy job nặng | ✅ Không tái diễn |
| 3 | **`silver_sales` vượt timeout 1h** khi nạp lần đầu | Nạp toàn bộ 20M dòng: 3 lần shuffle (dedup window, join FK `silver.customers`, window DQ-09) + 4 SHA-256/dòng + `persist` + `MERGE` phân vùng, trên executor 2 core / 1 GB | DAG silver: `execution_timeout` 1h → **3h**, `dagrun_timeout` 3h → **4h**; tắt service không cần khi nạp | ✅ Nạp 10.5M dòng trong 33 phút |
| 4 | **Executor OOM (`exit 52`)** ở bước MERGE ghi Parquet | Parquet `DictionaryValuesWriter` phình với các cột hash 64 ký tự gần như duy nhất; heap 1 GB chia 2 task + phần giữ cache | `spark.executor.memory=2g` | ⚠️ Pipeline SUCCESS nhưng **vẫn OOM 1 lần** rồi Spark tự hồi phục → còn sát giới hạn. Nạp khối lớn sau này: tăng RAM WSL + `spark.executor.memory=3g` |
| 5 | **Lỗi tải jar** `Downloaded file size (0) doesn't match expected Content Length` (task Oracle) | Cache ivy (volume mới) còn trống; 2 spark-submit cùng tải jar một lúc, một bên đọc file đang ghi dở | Không cần fix — một lần duy nhất, retry tự động SUCCESS | ✅ Chỉ gặp khi volume `airflow_ivy` mới tạo |

## B. Phình ổ đĩa / RAM

| # | Lỗi | Nguyên nhân | Cách fix | Trạng thái |
|---|---|---|---|---|
| 6 | `spark-worker:/opt/spark/work` phình **13 GB** | Mỗi executor copy toàn bộ 430 MB jar; executor crash liên tục → nhân bản; không có cơ chế dọn | Bỏ jar thừa (`hadoop-aws`, `aws-java-sdk-bundle` 368 MB — không dùng `s3a://`) → jar 78 MB; bật `spark.worker.cleanup` (xoá app cũ > 1 ngày); fix #1 | ✅ ~78–155 MB mỗi app |
| 7 | Cache jar 859 MB trong `/tmp`, **tải lại mỗi lần recreate container** | `spark.jars.ivy=/tmp/.ivy2` nằm trong lớp ghi của container | Named volume `airflow_ivy` + `spark.jars.ivy=/opt/airflow/.ivy2` + `mkdir` trong Dockerfile Airflow (để volume thuộc user airflow) | ✅ 154 MB, giữ qua recreate |
| 8 | Rác `/tmp/spark-<uuid>` ~**430 MB** mỗi lần driver bị kill | Driver bị SIGTERM không kịp dọn thư mục tạm | Ngăn driver bị kill (fix #1, #2); phần sót mất khi recreate container | ✅ Chỉ còn khi chủ động dừng tay |
| 9 | RAM sát giới hạn — swap WSL đầy, Windows còn ~0.5 GB trống | WSL mặc định 50% RAM máy (7.4 GB) cho 11 service | Giảm Trino/webserver, tắt service theo nhu cầu | ⚠️ Tồn đọng — hướng xử lý: `C:\Users\<user>\.wslconfig` (`memory=`, `swap=`) |

## C. Lỗi cấu hình hạ tầng

| # | Lỗi | Cách fix | Trạng thái |
|---|---|---|---|
| 10 | `iceberg-rest` không có healthcheck → Trino/Airflow có thể chạy trước khi catalog sẵn sàng | Healthcheck bash `/dev/tcp` gọi `GET /v1/config` (image không có curl/wget); `trino`, `airflow-scheduler` đợi `service_healthy` | ✅ |
| 11 | `superset-init` thiếu `set -e` → lỗi migrate vẫn báo thành công | Thêm `set -e` | ✅ |
| 12 | Catalog Trino `postgresql` dùng **superuser**, trỏ DB trống, không ai dùng | Xoá file catalog + các dòng docs liên quan | ✅ |
| 13 | Comment sai về password Superset (nhắc biến `SUPERSET_DB_PASSWORD_URLENC` không tồn tại) | Đọc code: Superset 3.1 `unquote` URI khi migrate → sửa comment, ghi rõ chỉ dùng `[A-Za-z0-9_.-]` | ✅ |
| 14 | Feature flag `ALERT_REPORTS` của Superset bật nhưng không có Celery worker/beat/Redis | Bổ sung `superset-worker`, `superset-beat`, `redis`, `mailpit` vào `docker-compose.yml` | ✅ |

## D. Bẫy vận hành (không phải bug nhưng dễ vấp)

| # | Tình huống | Cách xử lý |
|---|---|---|
| 15 | Dừng 1 task → **run kế tiếp đang chờ tự chạy ngay** và lại chạy job nặng | Pause DAG trước khi dừng task |
| 16 | Unpause run đã pause lâu → **bị `dagrun_timeout` ngay** vì `start_date` vẫn tính từ lúc đầu | Mark failed → Clear để Airflow reset `start_date` (clear run đang chạy thì `start_date` không đổi) |
| 17 | Chỉ xoá bronze → silver giữ dữ liệu cũ | Xoá bronze thì xoá luôn silver + quarantine (watermark silver lấy từ chính bảng silver) |
| 18 | Git Bash biến `/opt/...` thành `D:/Git/opt/...` khi `docker exec` | `export MSYS_NO_PATHCONV=1` |
| 19 | Trino `unhealthy` ngay sau restart | Đang khởi động (`still initializing`) — đợi ~1 phút |
| 20 | `docker compose down -v` để "xoá dữ liệu" | **Không dùng** — xoá cả volume Postgres = mất metadata Airflow/Superset/Iceberg catalog. Dừng stack: `docker compose stop`; xoá dữ liệu: `DELETE FROM` (xem [lenh-van-hanh-giam-sat.md](lenh-van-hanh-giam-sat.md) mục 4) |
| 23 | `airflow tasks test <dag> <task> <execution_date>` báo `Dependencies not met ... 'Execution Date' FAILED` | Execution date đang ở tương lai (vd 15:30 khi mới 15:16 UTC) → truyền mốc thời gian trong quá khứ |
| 24 | Trino: `SELECT ... "partition" FROM iceberg.gold."fact_sales$files"` báo `Column 'partition' cannot be resolved` | Bản Trino đang dùng không có cột này ở bảng `$files` → dùng `"<bảng>$partitions"` (`file_count`, `record_count` theo partition) |
| 27 | Task chạy "105 phút" dù việc thật ~3 phút (`gold_fact_sales`, 30/11): executor không nhận task nào, log mọi container (scheduler, spark-master) **trống trơn** cùng khoảng 09:00–10:43 | **Laptop vào Modern Standby** (Event Log `Kernel-Power 506/507`: 08:56 → 10:43) → WSL/Docker bị đóng băng, Airflow vẫn tính thời gian. Kiểm tra: `Get-WinEvent -FilterHashtable @{LogName='System'; Id=506,507}`. Khi chạy job dài: tắt sleep (Power settings) hoặc cắm sạc + không gập máy; job sát `execution_timeout` có thể bị kill sau khi máy thức dậy |

## E. Lỗi khi làm tầng Gold (29/11)

| # | Lỗi / triệu chứng | Nguyên nhân gốc | Cách fix | Trạng thái |
|---|---|---|---|---|
| 21 | **Test gold fail**: `gold.dim_date` đọc ra `date_key = 0`, ngay sau đó JVM `fatal error` → mọi test sau `ConnectionRefusedError` (pytest local, **Java 17**) | Cùng lỗi #1: Iceberg vectorized reader làm hỏng dữ liệu khi đọc các cột chuỗi (`year_quarter`, `month_name`...) rồi crash JVM. Kiểm chứng: cùng bảng, `vectorization=false` → 6,940 dòng đúng; `=true` → JVM crash. Job ghi vẫn đúng (đọc lại bằng row-based không có dòng sai) | `tests/testkit.py` thêm `spark.sql.iceberg.vectorization.enabled=false` cho giống `spark-defaults.conf` | ✅ 13/13 test pass |
| 22 | Trino: `count(DISTINCT order_id)` trên `gold.fact_sales` / `silver.sales` báo `Query exceeded per-node memory limit of 900MB` | Hash aggregation trên ~10M chuỗi hash 64 ký tự vượt `query.max-memory-per-node=900MB` (đã giảm ở đợt hạ tầng) | Đối soát: `count(DISTINCT order_number)` tách theo `_source_system` (chuỗi ngắn, tập nhỏ hơn) hoặc `approx_distinct` | ⚠️ Superset truy vấn ad-hoc trên fact 10M dòng sẽ gặp lại → cần mart tổng hợp sẵn (đợt 2 Gold) |

## F. Chạy lại E2E bronze → silver → gold (29/11, 22:22–22:38)

Trigger tay `bronze_ingestion` → `silver_transformation` và `gold_serving` **tự chạy qua Dataset** (`dataset_triggered__...`). Không thay đổi dữ liệu nguồn nên đây là lần chạy incremental không có dữ liệu mới.

| Tầng | Kết quả | Thời gian |
|---|---|---|
| Bronze (8 bảng) | SUCCESS — 8/8 SKIPPED (không có dòng / file mới) | ~2 phút |
| Silver (4 bảng) | SUCCESS — 4/4 SKIPPED | ~6 phút |
| Gold | SUCCESS — 4 dim build lại (ghi đè), `fact_sales` SKIPPED (watermark `_silver_updated_at` giữ nguyên, không sinh snapshot mới) | ~8 phút |

- **Không lỗi:** 13/13 task chạy được ngay lần đầu, 0 executor lost, 0 OOM (`exit 52/134`), 0 zombie.
- Số liệu không đổi: `gold.fact_sales` = `silver.sales` = 10,502,289 dòng. Đối soát lần nạp đầu Gold (15:00): số dòng / số đơn / quantity / doanh thu / giá vốn **khớp tuyệt đối** với `silver.sales × silver.products` theo từng nguồn; 0 FK mồ côi.

Điểm cần lưu ý (không làm pipeline lỗi):

| # | Quan sát | Ảnh hưởng | Hướng xử lý |
|---|---|---|---|
| 25 | Silver ghi `watermark_to = NULL` khi SKIPPED (bronze ghi `to = from`) | Audit không nhất quán giữa 2 tầng | ✅ Đã sửa: `BaseSilver.count_new_rows` ghi `watermark_to` = mốc cũ khi 0 dòng |
| 26 | Không có dữ liệu mới vẫn mất ~16 phút; Gold build lại toàn bộ dim mỗi lần (riêng `dim_customers` ~2.5 phút) | Tốn thời gian / RAM mỗi lần chạy | Một phần đã sửa: dim dùng `write_mode: upsert`, chỉ MERGE dòng thay đổi (không đổi → SKIPPED). Vẫn còn bước tính lại; mỗi spark-submit tốn ~1 phút khởi động |

---

## G. Thay đổi cấu hình hạ tầng (27–29/11)

| File | Thay đổi | Lý do |
|---|---|---|
| `infrastructure/spark/conf/spark-defaults.conf` | `spark.sql.iceberg.vectorization.enabled=false` | Fix crash CSV (#1, #21) |
| | `spark.executor.memory=2g` (mặc định 1g) | Fix OOM khi MERGE ghi Parquet (#4); worker cấp đúng 2G |
| | Bỏ `hadoop-aws` + `aws-java-sdk-bundle` và khối `spark.hadoop.fs.s3a.*` | Iceberg dùng `S3FileIO`, không cần `s3a://`. Jar 430 MB → 78 MB (#6) |
| | `spark.jars.ivy=/opt/airflow/.ivy2` (trước `/tmp/.ivy2`) | Cache jar trong named volume `airflow_ivy` (#7) |
| `infrastructure/airflow/Dockerfile` | `RUN mkdir -p /opt/airflow/.ivy2` | Volume thuộc user `airflow`, spark-submit ghi được |
| DAG silver (nay là `DAG_ARGS` trong `infrastructure/airflow/plugins/dag_common.py`) | `execution_timeout` 1h → 3h, `dagrun_timeout` 3h → 4h | Đủ thời gian cho lần nạp đầu (#3) |
| `docker-compose.yml` | `spark-worker`: `SPARK_WORKER_OPTS=-Dspark.worker.cleanup.enabled=true -Dspark.worker.cleanup.appDataTtl=86400` | Tự xoá thư mục app đã kết thúc > 1 ngày (#6) |
| | `AIRFLOW__WEBSERVER__WORKERS: 2` | Gunicorn 4 worker (~1.2 GB) → ~650–850 MB (#2) |
| | Gom cấu hình lặp vào `x-spark-common`, `x-airflow-common`, `x-superset-common` | Rút gọn file, không đổi hành vi |
| | Healthcheck `iceberg-rest`; `trino`, `airflow-scheduler` đợi `service_healthy`; `superset-init` thêm `set -e` | #10, #11 |
| `infrastructure/trino/etc/catalog/postgresql.properties` | Xoá | #12 |
| `infrastructure/trino/etc/jvm.config`, `config.properties` | `-Xmx2G` → `-Xmx1536M`; `query.max-memory` 2GB → 1GB, `query.max-memory-per-node` 1GB → 900MB | Giảm áp lực RAM (#2, #9); `max-memory-per-node` ≤ heap − 30% |

Rollback: xoá dòng `spark.sql.iceberg.vectorization.enabled=false` / `spark.executor.memory=2g` trong `spark-defaults.conf` (áp dụng cho spark-submit kế tiếp, không cần restart).

---

## Việc còn mở

| Việc | Ghi chú |
|---|---|
| Tăng RAM cho lần nạp lớn (#4, #9) | `.wslconfig` `memory=10GB`, `swap=4GB` → worker `--memory 4G` + `spark.executor.memory=3g` |
| Executor Java 11 vs driver Java 17 | Có thể đổi base image `apache/spark:3.5.5-java17` cho đồng nhất, nhưng **đổi Java một mình không đủ để bật lại vectorization** (#21 crash trên Java 17) — cần nâng Iceberg rồi test lại |
| Trino 900MB/node không đủ cho truy vấn distinct trên fact 10M dòng (#22) | Làm mart tổng hợp (đợt 2 Gold) cho Superset |
| Gold vẫn tính lại dim dù Silver không đổi (#26) | Bỏ qua bước tính khi snapshot nguồn không đổi |
| Dọn Docker ngoài dự án (~20 GB image, volume project cũ 4.4 GB, build cache 1.1 GB) | Sau khi dọn compact `ext4.vhdx` của WSL mới trả dung lượng cho Windows |

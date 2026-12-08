# Rà soát điểm nối Platform ↔ DE ↔ DataOps và kế hoạch ghép nối — 05/12/2026

> Chủ sở hữu: Data Platform. Nguyên tắc: **không sửa code DE/DO** (`src/`, `tests/`, DAG, plugin, yaml, DDL). Hạ tầng và trạng thái lakehouse (catalog, bảng thật, bucket, cấu hình dịch vụ) phải khớp với code hiện tại của họ.
> Căn cứ: chạy thật `customers_pipeline` (05/12, 12:16–12:26 UTC), `bronze_ingestion_test`, câu SQL trong Superset SQL Lab, và so schema bảng thật với DDL bằng script đọc metadata Iceberg.

## 1. Kết quả rà soát

| # | Điểm nối | Code DE/DO cần | Hạ tầng hiện có | Trạng thái |
|---|---|---|---|---|
| 1 | Spark cluster, jar, Python | Spark 3.5.5, Python 3.12, Iceberg 1.6.1, ojdbc11 | Đúng như vậy | ✅ Bronze customers chạy thật: 1.000.000 dòng Oracle + 9.846 dòng CSV |
| 2 | MinIO / REST catalog | Đọc/ghi bảng `lakehouse.*` | User `lakehouse-app` có quyền trên `warehouse,lakehouse` | ✅ |
| 3 | Superset → Trino | Kết nối `Trino - Iceberg` (HTTPS 8443, `superset_service`) | Đúng | ✅ SQL Lab chạy được |
| 4 | **Schema bảng Silver** | DDL mới của DE (`fcf6e34`, sáng 05/12): `customers`, `products`, `stores` là SCD2, có `valid_from`, `valid_to`, `is_current` | Bảng thật tạo ngày 30/11 theo SCD1, **thiếu 3 cột** | ❌ `silver_customers` lỗi `ValueError`; `products`, `stores` sẽ lỗi y hệt |
| 5 | **Bố cục Bronze** | Một bảng mỗi thực thể: `bronze.customers`, `bronze.products`, … | Bảng cũ `bronze.*_db` và `bronze.*_csv`. `bronze.customers` vừa được tạo mới hôm nay; `products`, `sales`, `stores` chưa có | ⚠️ Tự tạo khi chạy, nhưng Silver/Gold cũ được dựng từ bảng Bronze cũ |
| 6 | Bảng Gold, `audit.etl_run_log`, `silver.sales` | DDL hiện tại | Khớp tên cột | ✅ Nhưng dữ liệu được dựng từ pipeline cũ |
| 7 | **`daily_report` (DO) → Trino** | `http://trino:8080` (biến `TRINO_HTTP_URL`), chỉ gửi header `X-Trino-User: airflow`, không có mật khẩu | Trino bật PASSWORD và cấm truy vấn qua HTTP | ❌ Báo cáo hằng ngày sẽ lỗi |
| 8 | **`bronze_ingestion_test` (DO)** | `oracle_ingestor.py`, `csv_ingestor.py`, `bronze_csv_tables.yaml` | DE đã xoá các file này trong `fcf6e34` | ❌ Đây là xung đột **giữa DE và DO**; hạ tầng không bù được bằng cấu hình |
| 9 | Biến môi trường, Connection, pool | `ORACLE_APP_USER*`, `AIRFLOW_ALERT_EMAIL_TO`, `spark_default`, pool `spark`; `REPORT_*` có giá trị mặc định | Có đủ | ✅ |

**Kết luận:** các thay đổi image hôm nay không gây ra lỗi nào ở trên. Lỗi #4 và #5 là do **trạng thái dữ liệu** (bảng tạo theo mô hình cũ) lệch với mô hình mới của DE. Lỗi #7 là do **cấu hình Trino** (P0 ngày 04/12) chặn cách DO gọi Trino. Hai nhóm lỗi này đều thuộc phần Platform xử lý được.

## 2. Kế hoạch ghép nối (chỉ sửa phần Platform)

### Bước 1 — Sao lưu (bắt buộc trước khi đụng dữ liệu)
- `pg_dump` DB catalog đang dùng (`iceberg_catalog`) vào `./backups/postgres/`.
- Versioning MinIO đã bật cho `warehouse` và `lakehouse` (giữ bản cũ 7 ngày).
- Rollback: khôi phục dump, tức là đưa con trỏ bảng về như cũ; file dữ liệu cũ vẫn còn trên MinIO.

### Bước 2 — Đưa lakehouse về đúng mô hình dữ liệu của DE (khuyến nghị: dựng lại từ nguồn)
- **Cất bảng cũ, không xoá:** `ALTER TABLE … RENAME TO lakehouse.legacy_20261205.<layer>_<bảng>` cho các bảng Silver/Gold/Quarantine/Bronze theo mô hình cũ. File dữ liệu được giữ nguyên, có thể đổi tên lại để rollback.
- Chạy lại pipeline theo thứ tự `customers` → `stores` → `products` → `sales`, đúng như Airflow Datasets đã nối. Code DE sẽ tự tạo bảng từ DDL, nạp toàn bộ Bronze (watermark rỗng), rồi dựng Silver SCD2 và Gold.
- **Vì sao dựng lại thay vì `ALTER TABLE ADD COLUMNS` + backfill:** dữ liệu Silver/Gold cũ do code cũ tạo ra. Dựng lại bảo đảm mọi dòng đúng logic hiện tại của DE (khoá, chuẩn hoá, DQ), không phải đoán. Cột thêm bằng ALTER sẽ là `NULL`-able, lệch `NOT NULL` trong DDL. Khối lượng nhỏ (khoảng 1 triệu khách hàng, khoảng 550 nghìn dòng sales), ước tính khoảng 40 phút.
- Phương án dự phòng nếu không muốn dựng lại: ALTER thêm 3 cột, rồi backfill `valid_from = coalesce(updated_at, _ingested_at)`, `valid_to = NULL`, `is_current = true`.

### Bước 3 — Cho `daily_report` gọi được Trino mà không sửa DAG (đã đổi cách làm)
- **Không** bật `allow-insecure-over-http`. Bản đầu của kế hoạch viết rằng Superset không gọi được cổng HTTP 8080, nhưng điều đó **sai**: Trino nằm cả ở `bi_net`, nên Superset sẽ gọi được 8080 và tự xưng bất kỳ user nào.
- Thay vào đó thêm service `trino-proxy` (`nginx:1.28.3-alpine`, chạy uid 101, 64 MB, **chỉ ở `lakehouse_net`**, không publish):
  - Nhận HTTP tại `http://trino-proxy:8080`, chỉ cho `/v1/statement` (đường khác trả 403).
  - Gọi Trino HTTPS 8443, kiểm tra chứng chỉ bằng CA của dự án, xác thực bằng `airflow_service` (chỉ đọc `iceberg`, không thấy `oracle`). Header `X-Trino-User` của client bị ghi đè.
  - Đổi `nextUri` trong phản hồi về proxy để client đi tiếp qua proxy.
- Airflow nhận `TRINO_HTTP_URL=http://trino-proxy:8080`; DAG `daily_report` vốn đã đọc biến này, nên không phải sửa file nào của DO.
- Trino giữ nguyên: PASSWORD và cấm truy vấn qua HTTP.
- Điều kiện: `.env` phải có `TRINO_AIRFLOW_PASSWORD` khớp mật khẩu `airflow_service` trong `password.db`. Thiếu thì proxy dừng với thông báo rõ ràng; các service khác vẫn chạy.
- Rollback: xoá service `trino-proxy` và biến `TRINO_HTTP_URL`.

### Bước 4 — `bronze_ingestion_test` (xung đột DE ↔ DO)
- Platform chỉ có thể **tạm dừng DAG này** (`airflow dags pause bronze_ingestion_test`) để nó không lỗi và gửi mail mỗi ngày. Đây là thao tác vận hành, không sửa file.
- Báo trưởng nhóm (DE): DAG test của DO trỏ tới script DE đã xoá.

### Bước 5 — Kiểm chứng toàn tuyến
1. 4 DAG `*_pipeline` đều `success`, `sales_pipeline` tự chạy theo Dataset.
2. `audit.etl_run_log` có dòng `success` cho từng bảng; `dq_check_results` có kết quả.
3. `daily_report` gửi được mail (xem Mailpit 8025).
4. Superset SQL Lab đọc được `gold.*`; `superset_service` vẫn bị chặn ghi.
5. Cập nhật `docs/platform/bo-image-da-chot.md` mục 8.

## 3. Cần chủ dự án quyết định
1. Bước 2: dựng lại từ nguồn (khuyến nghị) hay ALTER + backfill.
2. Bước 3: chấp nhận mở HTTP nội bộ cho `daily_report` (khuyến nghị), hay để báo cáo lỗi cho tới khi DO tự chuyển sang `trino_default`.
3. Phạm vi "revert": các thay đổi image hôm nay đã kiểm chứng là không gây lỗi. Đề xuất **không** revert chúng, chỉ khôi phục dữ liệu ở bước 1 nếu cần.

## 4. Kết quả thực hiện (05–06/12/2026)

| Bước | Đã làm | Kết quả |
|---|---|---|
| 1 | `pg_dump` catalog `iceberg_catalog` → `backups/postgres/manual-truoc-ghep-noi-20261205-iceberg_catalog.dump` | ✅ |
| 2 | Đổi tên 23 bảng mô hình cũ sang `lakehouse.legacy_20261205.<layer>_<bảng>`; giữ `audit.*` và `*.test_connectivity`. Chạy lại 4 pipeline của DE | ✅ 4 DAG `success` ở mọi task |
| 3 | Thêm `trino-proxy`, Airflow nhận `TRINO_HTTP_URL` | ✅ `daily_report` chạy `success`, mail kèm 2 tệp tới Mailpit |
| 4 | Tạm dừng `bronze_ingestion_test`, `silver_transformation_test`, `gold_serving_test` | ✅ (cả 3 gọi code DE theo cách cũ: `--config`, script đã xoá; `gold_serving_test` còn phát Dataset `lakehouse://gold`) |
| 5 | Kiểm chứng toàn tuyến | ✅ Xem bảng dưới |

| Kiểm chứng | Kết quả |
|---|---|
| Schema 16 bảng so với DDL của DE | Khớp hết |
| Số dòng | Bronze/Silver/Gold customers 1.009.846; products 34.285; stores 600 → Silver/Gold 599 (logic dedup của DE, quarantine 0); sales 547.661 ở cả 3 tầng; `dim_date` 7.305 |
| SCD2 | `customers`, `products`, `stores`: mỗi khoá 1 dòng `is_current`, không có `valid_from` rỗng |
| Khoá ngoại `fact_sales` | 0 dòng mồ côi với `dim_customers`, `dim_stores`, `dim_products`, `dim_date` |
| Audit / DQ | 17 lượt `SUCCESS` trong `etl_run_log`; 21/21 DQ `PASS` |
| Proxy | Danh tính bị ghi đè thành `airflow_service`; đọc `iceberg` được; `oracle` và ghi `iceberg` bị chặn; `nextUri` đi qua proxy |
| Superset | Đọc được `gold.fact_sales`, `gold.dim_customers`, `silver.customers` qua `superset_service` |
| Service | 16 service `healthy`, các service init `Exited (0)` |

**Lưu ý vận hành:**
- Bảng mới và bảng cũ trong `legacy_20261205` **dùng chung đường dẫn** trên MinIO (Iceberg không cấm). **Không chạy `remove_orphan_files`** trên bucket `warehouse` khi còn giữ bảng legacy, vì thao tác này sẽ xoá file của bảng kia. Code DE/DO hiện không gọi thao tác này.
- Dọn legacy khi đã chắc chắn: `DROP TABLE lakehouse.legacy_20261205.<bảng> PURGE` chỉ xoá file mà metadata của chính bảng đó tham chiếu.
- Rollback toàn bộ bước 2: `pg_restore --clean` bản dump ở bước 1 vào `iceberg_catalog` (con trỏ bảng về như cũ; file cũ vẫn còn).
- `daily_report` vẫn ở trạng thái tạm dừng do DataOps đặt. Platform chỉ chạy thử bằng `airflow dags test`, không đổi trạng thái này.
- Đổi biến môi trường của Airflow thì phải tạo lại container scheduler. Việc này làm chết job Spark đang chạy (driver nằm trong scheduler), nên chỉ làm khi không có DAG đang chạy. Lần tạo lại lúc 17:25 UTC đã ngắt `gold_dim_date`, và Airflow tự chạy lại thành công.

**Bàn giao (không sửa code của họ):**
- DataOps: 3 DAG test `dataops_task1` đã bị tạm dừng vì không còn khớp code DE. Nếu cần giữ, chỉ cần gọi theo `dag_common.bronze_task/silver_task/gold_task`.
- DataOps: khi chuyển `daily_report` sang Connection `trino_default` (HTTPS) thì báo Platform gỡ `trino-proxy`.


# 06. Vận hành pipeline

Chạy, theo dõi, chạy bù và xử lý lại pipeline hằng ngày. Cấu trúc pipeline và cơ chế watermark: [03-kien-truc.md](03-kien-truc.md#2-nạp-tăng-dần-watermark). Khi có lỗi: [07-xu-ly-su-co.md](07-xu-ly-su-co.md).

Lệnh chạy trong PowerShell tại thư mục gốc repo. SQL chạy trong Superset SQL Lab, database `Trino - Iceberg`.

---

## 1. Các DAG và công tắc

| DAG | Công tắc | Lịch | Vai trò |
|---|---|---|---|
| `full_pipeline_DAG` | **Bật** | `@daily` 00:00 UTC (07:00 VN) | Điều phối: gọi `bronze` → `silver` → `gold`, tầng sau chỉ chạy khi tầng trước thành công |
| `bronze`, `silver`, `gold` | **Bật** | Không có lịch | Chỉ chạy khi DAG điều phối gọi. Bị tắt thì DAG điều phối **chờ mãi** (DAG con kẹt ở *queued*) |
| `customers_pipeline`, `stores_pipeline`, `products_pipeline`, `sales_pipeline` | **Tắt** | `@daily` / Dataset | Cách chạy cũ theo từng bảng. Bật song song sẽ ghi chồng lên cùng các bảng |
| `alert_smoke_test` | **Tắt** | — | Thử email ([mục 6](#6-email-thông-báo)); bật khi thử, xong tắt lại |

Kiểm tra công tắc:

```powershell
docker compose exec airflow-scheduler airflow dags list -o table
```

**Đúng khi thấy:** cột `paused` = `False` cho đúng 4 DAG `full_pipeline_DAG`, `bronze`, `silver`, `gold`; `True` cho các DAG còn lại.

Bật/tắt bằng lệnh:

```powershell
docker compose exec airflow-scheduler airflow dags unpause full_pipeline_DAG
docker compose exec airflow-scheduler airflow dags pause sales_pipeline
```

---

## 2. Chạy pipeline

**Theo lịch:** không cần làm gì; lượt chạy bắt đầu 07:00 mỗi ngày nếu máy và Docker đang bật. Máy tắt lúc 07:00 thì Airflow **không** chạy bù các ngày lỡ (`catchup=False`); lượt kế tiếp tự đọc hết phần chưa nạp.

**Chạy tay:** http://localhost:8083 → `full_pipeline_DAG` → **▶** → **Trigger DAG** (để trống 2 ô ngày) → **Trigger**. Hoặc:

```powershell
docker compose exec airflow-scheduler airflow dags trigger full_pipeline_DAG
```

**Đúng khi thấy:** sau một lúc, `full_pipeline_DAG` xanh, task `pipeline_completed` thành công.

Thời gian tham khảo: dữ liệu mẫu 10–15 phút; một lượt khoảng 1 triệu dòng sales 20–25 phút. Mỗi job Spark mất khoảng 1 phút chỉ để khởi động, và các job chạy **lần lượt** (pool `spark` 1 slot), nên thấy task màu xám / `scheduled` là bình thường.

**Trạng thái task nên hiểu:**

| Màu / trạng thái | Nghĩa |
|---|---|
| Xanh lá `success` | Ghi xong, kiểm tra chất lượng đạt (Silver/Gold có thể ghi 0 dòng, audit ghi `SKIPPED`) |
| Hồng `skipped` | Bronze: không có dữ liệu mới. **Đúng**, không phải lỗi |
| Vàng `up_for_retry` | Lỗi tạm thời, Airflow thử lại 1 lần |
| Đỏ `failed` | Lỗi; nếu do kiểm tra chất lượng thì không thử lại. Xem [07-xu-ly-su-co.md mục 3.1](07-xu-ly-su-co.md#31-pipeline-lỗi-giữa-chừng) |

Giới hạn thời gian: mỗi task 3 giờ (`execution_timeout`), mỗi lượt DAG 4 giờ (`dagrun_timeout`), đặt trong `infrastructure/airflow/plugins/dag_common.py`.

---

## 3. Xem kết quả và thời gian chạy

**Số dòng từng tầng:**

```sql
SELECT 'bronze' AS tang, count(*) AS so_dong FROM iceberg.bronze.sales
UNION ALL SELECT 'silver', count(*) FROM iceberg.silver.sales
UNION ALL SELECT 'gold', count(*) FROM iceberg.gold.fact_sales
```

Bronze có thể nhiều hơn Silver (Bronze giữ mọi bản của một dòng; dòng lỗi nằm ở quarantine).

**Nhật ký các job gần nhất:**

```sql
SELECT target_table, source_system, status, load_mode, rows_read, rows_written,
       round(duration_sec / 60.0, 1) AS phut, started_at, error_message
FROM iceberg.audit.etl_run_log
ORDER BY started_at DESC
LIMIT 30
```

**Theo lượt chạy** (tổng thời gian, số job lỗi):

```sql
SELECT batch_code, min(started_at) AS bat_dau, max(ended_at) AS ket_thuc, count(*) AS so_job,
       sum(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS so_job_loi
FROM iceberg.audit.etl_run_log
GROUP BY batch_code
ORDER BY bat_dau DESC
LIMIT 10
```

`batch_code` = run id của DAG con, dạng `manual__<logical_date>` **kể cả lượt chạy theo lịch**, chung cho Bronze, Silver, Gold của một lượt.

**Mốc nạp hiện tại:**

```sql
SELECT _source_system, max(updated_at) AS moc_oracle, max(_file_date) AS moc_csv
FROM iceberg.bronze.sales
GROUP BY 1
```

Trong Airflow: DAG → tab **Grid** (thời lượng từng task), **Gantt** (task nối tiếp hay chồng nhau). Kết quả kiểm tra chất lượng: [05-chat-luong-du-lieu.md mục 4](05-chat-luong-du-lieu.md#4-xem-kết-quả).

---

## 4. Xử lý lại một khoảng ngày (backfill)

| Nhu cầu | Cách làm |
|---|---|
| Lỡ vài ngày không chạy | Chạy `full_pipeline_DAG` **1 lần, không config** (hoặc đợi 07:00). Job tự đọc hết phần chưa nạp |
| Xử lý lại khoảng ngày **đã nạp** (nguồn sửa dữ liệu, sửa lỗi logic) | Trigger `full_pipeline_DAG` **kèm** `from_date` / `to_date` (bên dưới) |
| Dữ liệu đã nạp là rác, cần xoá chứ không ghi đè | Lùi lô: [07-xu-ly-su-co.md mục 3.2](07-xu-ly-su-co.md#32-lùi-một-lô-đã-nạp-sai) |

**Không dùng `airflow dags backfill`**: job đọc theo mốc chứ không theo `logical_date`, nên mỗi ngày backfill chỉ đọc "phần mới", không xử lý lại đúng ngày đó.

### Cách chạy

**Giao diện:** `full_pipeline_DAG` → **▶** → **Trigger DAG** → điền **Xử lý lại từ ngày** và **đến ngày** → **Trigger**.

**Dòng lệnh** (PowerShell 5.1 phải viết `\"` trong JSON):

```powershell
docker compose exec airflow-scheduler airflow dags trigger full_pipeline_DAG --conf '{\"from_date\":\"2026-12-05\",\"to_date\":\"2026-12-07\"}'
```

Chỉ muốn nạp lại Bronze: trigger DAG `bronze` với cùng config; Silver/Gold nhận dữ liệu ở lượt chạy sau.

### Điều gì xảy ra

1. **Bronze** bỏ qua mốc, đọc lại khoảng ngày và **ghi thêm** (`load_mode = 'reload'` trong audit):
   - Oracle: `updated_at >= from_date AND updated_at < to_date + 1 ngày`
   - CSV: các file `data/<bảng>/YYYY-MM-DD.csv` có ngày trong khoảng
2. **Silver, Gold** không cần làm gì: mốc của 2 tầng là thời điểm nạp, nên tự nhận các dòng vừa nạp lại rồi MERGE theo khoá. Bản cũ hơn không đè bản mới hơn; cột theo dõi không đổi thì SCD2 không sinh phiên bản mới.
3. **Quarantine** ghi thêm lần nữa các dòng lỗi của khoảng đó (đếm dòng lỗi theo `_batch_code`).

### Điều kiện

- 4 DAG `full_pipeline_DAG`, `bronze`, `silver`, `gold` đang bật.
- `to_date` **không vượt mốc đã nạp gần nhất** của từng nguồn (xem câu SQL "Mốc nạp hiện tại" ở mục 3). Vượt thì task Bronze **failed** có chủ ý: khoảng đó chưa từng nạp, nên đó là nạp mới chứ không phải xử lý lại; nạp theo cách này sẽ làm mốc nhảy qua các ngày ở giữa và các ngày đó bị bỏ sót mãi.
- Mỗi lượt 1 khoảng liền nhau; `max_active_runs=1` nên lượt sau xếp hàng chờ lượt trước.

### Kiểm tra

```sql
SELECT target_table, source_system, status, watermark_from, watermark_to, rows_read, rows_written, started_at
FROM iceberg.audit.etl_run_log
WHERE load_mode = 'reload'
ORDER BY started_at DESC
```

**Đúng khi thấy:** `watermark_from` / `watermark_to` = khoảng ngày đã chọn; các task Silver/Gold cùng `batch_code` đều `SUCCESS`.

---

## 5. Theo dõi tài nguyên

```powershell
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"
docker exec postgres sh -c "grep -E 'MemTotal|MemAvailable|SwapTotal|SwapFree' /proc/meminfo"
docker compose ps
docker system df
```

- `MemAvailable` < 500 MB mới đáng lo; swap đầy mà `MemAvailable` còn nhiều vẫn ổn.
- Máy 8 GB chạy lượt lớn: tắt tạm Trino và Superset (`docker compose stop trino superset superset-worker superset-beat`), chạy xong bật lại bằng `docker compose up -d`.
- Laptop vào chế độ ngủ thì Docker bị đóng băng nhưng Airflow vẫn tính giờ: khi chạy lượt dài, cắm sạc và tắt sleep.

| Giao diện | URL | Xem gì |
|---|---|---|
| Spark Master | http://localhost:8080 | Job đang chạy / đã xong, core và RAM được cấp |
| Spark Worker | http://localhost:8081 | Executor, log stdout/stderr |
| Airflow | http://localhost:8083 | DAG, task, log |
| MinIO Console | http://localhost:9001 | File Iceberg trong bucket `lakehouse` |

---

## 6. Email thông báo

Thư gửi tới `AIRFLOW_ALERT_EMAIL_TO`, mặc định vào **Mailpit** http://localhost:8025 (hộp thư thử, không gửi ra Internet). Code: `infrastructure/airflow/plugins/alert_email.py`.

| Thư | Ai gửi, khi nào | Nội dung |
|---|---|---|
| `[Lakehouse][SUCCESS] full_pipeline_DAG` | Chỉ `full_pipeline_DAG`, khi cả lượt thành công (DAG con không gửi thư thành công) | DAG, Status, Run ID, Batch |
| `[Lakehouse][LỖI DQ / LỖI KỸ THUẬT / QUÁ THỜI GIAN] <dag> › <task>: <bảng>` | Task hỏng hẳn: hết lượt thử lại, hoặc lỗi DQ (mã thoát 3, không thử lại). Lần thử chưa cuối không gửi | Loại lỗi, lần thử, link log của task; trạng thái dữ liệu (rollback đã xác nhận hay chưa); mức độ, Owner, người phối hợp, người điều phối; việc cần làm; SQL kiểm tra trên `audit` |
| `[Lakehouse][DỪNG] full_pipeline_DAG dừng ở tầng <tầng>` | `full_pipeline_DAG` khi lượt chạy dừng | Tầng dừng, tầng không chạy, link DAG con, người phụ trách |

Một lần lỗi = 2 thư (chi tiết của task + thư DỪNG). Batch = `run_id` của DAG con = `batch_code` trong `audit.etl_run_log`. Đổi người phụ trách: sửa `RESPONSIBLE` trong `alert_email.py`.

Mailpit lưu thư trong volume `mailpit_data` (`MP_DATABASE=/data/mailpit.db`): tạo lại container không mất thư; giữ tối đa 5.000 thư / 30 ngày. Chỉ mất khi `docker compose down -v`.

**Thử email:** bật `alert_smoke_test`, **Trigger DAG**, chọn `mode` = `success` / `failed` / `killed`. Mở Mailpit: `success` → 1 thư `[Lakehouse][SUCCESS] alert_smoke_test`; `failed` / `killed` → thư `[Lakehouse][LỖI KỸ THUẬT] alert_smoke_test › probe` + thư `[Lakehouse][DỪNG] alert_smoke_test`. Thử xong **tắt** `alert_smoke_test`.

**Gửi qua Gmail thật:**
1. Trong `.env`, bỏ `#` ở 6 dòng `AIRFLOW_ALERT_SMTP_*`, điền địa chỉ gửi.
2. `docker compose up -d airflow-scheduler airflow-webserver`
3. Airflow → **Admin → Connections** → tạo `airflow_alerts_gmail`: loại **SMTP**, host `smtp.gmail.com`, cổng `587`, Login = địa chỉ gửi, Password = **App Password** của Gmail.

Cảnh báo chất lượng dữ liệu (Superset): [05-chat-luong-du-lieu.md mục 5](05-chat-luong-du-lieu.md#5-cảnh-báo-tự-động-superset-alerts).

---

## 7. Dừng một lượt đang chạy

1. **Tắt** `full_pipeline_DAG` trước, nếu không lượt đang chờ sẽ tự chạy ngay sau khi dừng:
   ```powershell
   docker compose exec airflow-scheduler airflow dags pause full_pipeline_DAG
   ```
2. Airflow → ô task đang chạy → **Mark Failed** (Airflow dừng `spark-submit`).
3. Bật lại khi sẵn sàng: `airflow dags unpause full_pipeline_DAG`.

Lượt đã tắt quá lâu, bật lại bị `dagrun_timeout` ngay: **Mark failed** lượt đó rồi **Clear** để Airflow đặt lại giờ bắt đầu.

---

## 8. Tắt, bật hệ thống

```powershell
docker compose stop      # tắt, GIỮ dữ liệu
docker compose up -d     # bật lại
```

**Không** dùng `docker compose down -v` để dọn dẹp: lệnh này xoá volume, mất toàn bộ metadata Airflow, Superset, danh mục Iceberg và dữ liệu Oracle.

# Lệnh vận hành & giám sát lakehouse

Tổng hợp lệnh để theo dõi tài nguyên, thời gian chạy job, tìm nguyên nhân job chết/nghẽn và xoá dữ liệu để nạp lại từ đầu.

> Chạy ở thư mục gốc project. Nếu dùng **Git Bash**, chạy `export MSYS_NO_PATHCONV=1` trước (để `/opt/...` không bị đổi thành `D:/Git/opt/...`). PowerShell không cần.

---

## 1. Theo dõi RAM / CPU từng service

```bash
# Live, tự cập nhật (Ctrl+C để thoát): CPU %, RAM dùng / giới hạn, % RAM
docker stats

# Chụp 1 lần, gọn
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"

# RAM thật còn trống và swap của WSL/Docker
# (MemAvailable < 500MB mới đáng lo; swap đầy nhưng MemAvailable còn nhiều vẫn ổn)
docker exec postgres sh -c "grep -E 'MemTotal|MemAvailable|SwapTotal|SwapFree' /proc/meminfo"

# Trạng thái + health các service
docker compose ps

# Dung lượng đĩa Docker (image, container, volume, build cache)
docker system df
docker system df -v          # chi tiết từng volume

# Hai chỗ hay phình
docker exec spark-worker du -sh /opt/spark/work          # jar + log mỗi executor (tự dọn sau 1 ngày)
docker exec airflow-scheduler du -sh /opt/airflow/.ivy2 /tmp
```

**Giao diện web:**

| UI | URL | Xem gì |
|---|---|---|
| Spark Master | http://localhost:8080 | App đang chạy / đã xong, core & RAM được cấp, thời gian chạy |
| Spark Worker | http://localhost:8081 | Executor trên worker, log stdout/stderr |
| Airflow | http://localhost:8083 | DAG, task, log |
| MinIO Console | http://localhost:9001 | File Iceberg trong bucket `lakehouse` |

Giới hạn RAM/CPU của Docker (WSL2) đặt trong `C:\Users\<user>\.wslconfig` (mặc định 50% RAM máy, swap 2 GB). Sửa xong phải Quit Docker Desktop → `wsl --shutdown` → mở lại.

---

## 2. Xem thời gian chạy các job

**Airflow UI** (http://localhost:8083) → chọn DAG → tab **Grid** (thời lượng từng task) / **Gantt** (task chạy nối tiếp hay chồng nhau).

**CLI Airflow:**
```bash
# Các run của 1 DAG: trạng thái, giờ bắt đầu / kết thúc
docker exec airflow-scheduler airflow dags list-runs -d sales_pipeline -o table

# Từng task trong 1 run (lấy run_id từ lệnh trên)
docker exec airflow-scheduler airflow tasks states-for-dag-run sales_pipeline "<run_id>" -o table
```

**Bảng audit** — mỗi bảng mỗi lần chạy 1 dòng, có số dòng đọc/ghi và thời lượng (cần Trino đang chạy):
```bash
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "
SELECT job_name, target_table, status, rows_read, rows_written,
       round(duration_sec/60.0,1) AS phut, started_at, error_message
FROM iceberg.audit.etl_run_log
ORDER BY started_at DESC LIMIT 20"
```
Cột có sẵn: `batch_id, batch_code, dag_id, task_id, try_number, job_name, spark_app_id, source_system, source_object, target_table, load_mode, watermark_from, watermark_to, source_file_count, rows_read, rows_written, snapshot_id, status, error_message, started_at, ended_at, duration_sec`.

**Tiến độ job Spark đang chạy** (driver UI cổng 4040 không mở ra host → gọi từ trong container):
```bash
docker exec airflow-scheduler sh -c 'A=$(curl -s localhost:4040/api/v1/applications | python3 -c "import sys,json;print(json.load(sys.stdin)[0][\"id\"])"); curl -s "localhost:4040/api/v1/applications/$A/stages?status=active" | python3 -c "import sys,json;[print(\"stage\",s[\"stageId\"],s[\"numCompleteTasks\"],\"/\",s[\"numTasks\"]) for s in json.load(sys.stdin)]"'
```

---

## 3. Biết job bị chết hay nghẽn ở đâu

### Bước 1 — Airflow báo trạng thái gì?
`failed` / `up_for_retry` / `upstream_failed` → dùng lệnh `states-for-dag-run` ở trên hoặc xem màu ô trên Grid.

### Bước 2 — Đọc log task (có sẵn trên máy, không cần bật Docker)
```bash
# Đường dẫn: infrastructure/airflow/logs/dag_id=<dag>/run_id=<run>/task_id=<task>/attempt=<n>.log
grep -E "ERROR|Exception|Marking task as|exited with code|Lost executor|failed [0-9]+ times" \
  "infrastructure/airflow/logs/dag_id=sales_pipeline/run_id=<run_id>/task_id=silver_sales/attempt=1.log"
```

### Bước 3 — Executor Spark chết vì sao (mã thoát)
```bash
docker logs spark-worker 2>&1 | grep "finished with state"
```

| Mã thoát | Ý nghĩa | Xử lý |
|---|---|---|
| `KILLED exitStatus 143` / `0` | **Bình thường** — app xong, driver tắt executor | — |
| `EXITED ... code 52` | **Executor hết heap (OOM)** | Tăng `spark.executor.memory` (`spark-defaults.conf`); nếu cần tăng worker `--memory` và RAM WSL |
| `EXITED ... code 134` | **JVM crash** (lỗi cũ do Iceberg vectorized reader) | Đọc `hs_err_pid*.log`; kiểm tra còn `spark.sql.iceberg.vectorization.enabled=false` |
| `EXITED ... code 137` | Process bị kill vì máy hết RAM | Giảm service đang bật / tăng RAM WSL |

```bash
# Chi tiết lỗi 1 executor (app_id lấy ở lệnh trên, số cuối là thứ tự executor)
docker exec spark-worker sh -c "grep -A8 'OutOfMemoryError\|Exception' /opt/spark/work/<app_id>/0/stderr | head -30"
docker exec spark-worker sh -c "ls /opt/spark/work/<app_id>/*/hs_err*.log"    # nếu crash 134
```
Container đã dừng vẫn lấy được file: `docker cp spark-worker:/opt/spark/work/<app_id>/0/stderr ./stderr.txt`.

### Bước 4 — Nhận biết job bị nghẽn (không chết nhưng không chạy tiếp)
- Chạy lệnh xem stage (mục 2) vài lần, cách 1–2 phút: **số task xong không tăng** → nghẽn.
- Xem RAM (mục 1): `MemAvailable` rất thấp + swap đầy → mọi thứ chạy cực chậm. Tắt bớt service không cần (Superset, Trino, Oracle khi không chạy bronze).
- Airflow kill task vì "zombie" (task không gửi được heartbeat):
  ```bash
  docker logs airflow-scheduler 2>&1 | grep -iE "zombie|externally set|SIGTERM" | tail
  ```
- Task vượt `execution_timeout` (3h, `DAG_ARGS` trong `plugins/dag_common.py`) → fail với `AirflowTaskTimeout` trong log.

### Dừng một task đang chạy
Airflow UI → ô task → **Mark Failed** (Airflow gửi SIGTERM, spark-submit bị kill). Nếu run kế tiếp đang chờ sẽ tự chạy ngay → muốn chặn thì **pause DAG** trước:
```bash
docker exec airflow-scheduler airflow dags pause sales_pipeline
docker exec airflow-scheduler airflow dags unpause sales_pipeline
```

---

## 4. Xoá dữ liệu để nạp lại từ đầu

### Cách 1 — Qua Trino (đơn giản, từng bảng; cần Trino đang chạy)
```bash
<<<<<<< HEAD
# Mỗi entity có 1 bảng Bronze chung cho 2 nguồn; chỉ xoá 1 nguồn thì lọc theo _source_system
docker exec -it trino trino --execute "DELETE FROM iceberg.bronze.sales WHERE _source_system = 'csv'"
=======
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "DELETE FROM iceberg.bronze.sales_csv"
>>>>>>> 2e0d647152fd33f339b02fbf2f880c883ae81350
```

### Cách 2 — Script Spark xoá cả loạt (cách đã dùng ngày 29/11)
In số dòng trước/sau và snapshot id để rollback. Tạo file `truncate_lakehouse.py`:
```python
from pyspark.sql import SparkSession

TABLES = [
    *[f"lakehouse.bronze.{e}" for e in ("customers", "products", "stores", "sales")],
    *[f"lakehouse.silver.{e}" for e in ("customers", "products", "stores", "sales")],
    "lakehouse.quarantine.silver_rejects",
]
spark = SparkSession.builder.appName("truncate_lakehouse").getOrCreate()
for t in TABLES:
    snap = spark.sql(f"SELECT snapshot_id FROM {t}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()
    before = spark.table(t).count()
    spark.sql(f"DELETE FROM {t}")
    print(f"{t}: {before} -> {spark.table(t).count()} rows, snapshot truoc khi xoa: {snap[0][0] if snap else None}")
spark.stop()
```
Chạy (cần `postgres`, `minio`, `iceberg-rest`, `airflow-scheduler` đang chạy):
```bash
docker cp truncate_lakehouse.py airflow-scheduler:/tmp/truncate_lakehouse.py
docker exec airflow-scheduler spark-submit --master "local[2]" /tmp/truncate_lakehouse.py
```
Chỉ xoá một phần: sửa list `TABLES`, hoặc dùng Cách 1 với `WHERE _source_system = '...'` để xoá riêng 1 nguồn.

### Sau khi xoá — chạy lại pipeline
Bật `oracle-db` nếu đã xoá dữ liệu nguồn Oracle, rồi:
```bash
# Chạy 3 bảng master; sales_pipeline tự chạy khi cả 3 xong (Dataset)
for dag in customers_pipeline stores_pipeline products_pipeline; do docker exec airflow-scheduler airflow dags trigger $dag; done
```
Bảng trống → watermark rỗng → ingestor tự nạp toàn bộ (ghi đè). Chỉ xoá 1 bảng thì trigger DAG của bảng đó (`<bảng>_pipeline`). Nạp lại khối lớn (vd ~10M dòng sales) nên tắt Superset/Trino để dành RAM.

### ⚠️ Lưu ý khi xoá
- **Xoá bronze thì xoá luôn silver + quarantine**: watermark silver (`_ingested_at`) lấy từ chính bảng silver; chỉ xoá bronze thì silver MERGE dữ liệu mới đè lên cũ, dòng không còn trong nguồn mới vẫn nằm lại silver.
- **Không xoá `audit.etl_run_log`** (lịch sử chạy).
- `DELETE FROM` chỉ tạo snapshot mới → **khôi phục được**:
  ```bash
  # Tìm snapshot trước lần xoá
  docker exec -it trino trino --execute "SELECT snapshot_id, committed_at, operation FROM iceberg.bronze.\"sales\$snapshots\" ORDER BY committed_at DESC"
  # Trino
<<<<<<< HEAD
  docker exec -it trino trino --execute "CALL iceberg.system.rollback_to_snapshot('bronze', 'sales', <snapshot_id>)"
=======
  docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "CALL iceberg.system.rollback_to_snapshot('bronze', 'sales_csv', <snapshot_id>)"
>>>>>>> 2e0d647152fd33f339b02fbf2f880c883ae81350
  # hoặc Spark SQL
  # CALL lakehouse.system.rollback_to_snapshot('bronze.sales', <snapshot_id>)
  ```
- **Không dùng `docker compose down -v` để "xoá dữ liệu"** — xoá luôn volume Postgres = mất metadata Airflow, Superset và Iceberg catalog. Dừng stack thì dùng `docker compose stop`.

# Vận hành phần Data Platform

> Chủ sở hữu: Data Platform. Tài liệu chung `docs/lenh-van-hanh-giam-sat.md` do DE/DO quản lý. File này chỉ gồm thao tác vận hành của các thành phần Platform.

## 1. Tên DB catalog Iceberg đang dùng

- Mặc định trong repo, DB là `iceberg_catalog_lakehouse` và warehouse là `s3://lakehouse/`.
- Máy có thể dùng file override qua `COMPOSE_FILE` trong `.env` để trỏ sang DB và warehouse khác, ví dụ `iceberg_catalog` và `s3://warehouse/`.

Kiểm tra cấu hình thật đang chạy trước mọi thao tác sao lưu hoặc khôi phục:

```bash
docker compose config | grep -E 'CATALOG_URI|CATALOG_WAREHOUSE'
```

Trong các lệnh bên dưới, `<DB catalog>` là tên DB lấy từ `CATALOG_URI`.

## 2. Giới hạn RAM từng container

`mem_limit` được đặt trong `docker-compose.yml` theo số đo thực tế tháng 12/2026:

| Service | Giới hạn |
|---|---|
| Oracle | 2.5G |
| Trino | 2.5G |
| `spark-worker` | 3.5G |
| `airflow-scheduler` (chứa cả Spark driver) | 3G |
| Các service khác | 64M–1.5G |

Service vượt giới hạn thì chỉ service đó bị kill rồi được `restart: unless-stopped` dựng lại.

```bash
# Container nào vừa bị kill vì vượt mem_limit? (true = OOM)
docker inspect -f '{{.Name}} OOMKilled={{.State.OOMKilled}} Restarts={{.RestartCount}}' $(docker ps -aq)
```

Nếu một service bị OOM lặp lại:
1. Tăng `mem_limit` của service đó. Với JVM thì tăng cả heap: Trino ở `jvm.config`, Spark ở `spark-defaults.conf`.
2. Chạy `docker compose up -d <service>`.

Về log:
- Log Docker tự xoay vòng 5 file × 10MB cho mỗi container (`x-logging`).
- Log task Airflow nằm ở `infrastructure/airflow/logs` và **chưa** tự dọn.

## 3. Tạo lại container an toàn

Spark chạy `deploy-mode client`, nên driver nằm trong `airflow-scheduler`. Tạo lại scheduler (đổi biến môi trường, đổi image) sẽ **giết job Spark đang chạy**. Trước khi tạo lại, kiểm tra không có DAG run nào đang chạy:

```bash
for d in customers_pipeline stores_pipeline products_pipeline sales_pipeline daily_report; do
  docker exec airflow-scheduler airflow dags list-runs -d $d --state running -o plain
done
docker compose up -d --build --remove-orphans
```

## 4. `trino-proxy` (cầu nối cho `daily_report` của DataOps)

`daily_report` gọi Trino qua HTTP bằng `TRINO_HTTP_URL` và chỉ gửi header `X-Trino-User`. Trino chỉ nhận HTTPS kèm mật khẩu. `trino-proxy` nối hai bên như sau:
- Chỉ nằm trong `lakehouse_net` và chỉ cho đường `/v1/statement`.
- Xác thực với Trino bằng `airflow_service` (chỉ đọc `iceberg`). Danh tính client gửi lên bị ghi đè.

Điều kiện: `.env` có `TRINO_AIRFLOW_PASSWORD` khớp mật khẩu `airflow_service` trong `password.db`. Thiếu biến này thì proxy dừng kèm thông báo lỗi, còn các service khác vẫn chạy.

Kiểm tra:

```bash
docker compose ps trino-proxy
docker compose logs --tail 20 trino-proxy
```

Khi DataOps chuyển `daily_report` sang Connection `trino_default` (HTTPS), gỡ proxy như sau:
1. Xoá service `trino-proxy` và biến `TRINO_HTTP_URL` trong Compose.
2. Chạy `docker compose up -d --remove-orphans`.

## 5. Sao lưu & khôi phục

### Có gì được sao lưu

| Thành phần | Cơ chế | Giữ bao lâu | Ở đâu |
|---|---|---|---|
| Postgres: **mọi database** (catalog Iceberg, `airflow`, `superset`, …) và role | Service `pg-backup` chạy `pg_dump -Fc` mỗi 24h. Đặt `BACKUP_DATABASES` nếu muốn giới hạn | 14 ngày (`BACKUP_RETENTION_DAYS`) | `./backups/postgres/<UTC timestamp>/` trên host; vẫn còn khi chạy `down -v` |
| File dữ liệu và metadata Iceberg trên MinIO | Versioning bucket (`minio-init`) | Bản cũ giữ 7 ngày (ILM) | Trong MinIO |
| Lịch sử bảng | Snapshot Iceberg | Giữ toàn bộ (chưa có job dọn) | Trong bảng |

```bash
docker compose ps pg-backup            # healthy = có bản sao lưu thành công trong 36h qua
ls backups/postgres                    # thư mục *.partial là bản đang chạy hoặc bị lỗi
docker compose logs --tail 20 pg-backup
```

> File dump chứa dữ liệu và hash mật khẩu role, không được chép lên nơi công khai. `backups/` nằm trong `.gitignore`.

### Diễn tập khôi phục (không đụng DB thật), nên làm hằng tháng

```bash
TS=<thư mục trong backups/postgres>
DB=<DB catalog>
docker compose cp backups/postgres/$TS/$DB.dump postgres:/tmp/restore.dump
docker compose exec -T postgres psql -U postgres -c "DROP DATABASE IF EXISTS restore_drill" -c "CREATE DATABASE restore_drill"
docker compose exec -T postgres pg_restore -U postgres -d restore_drill --no-owner /tmp/restore.dump
docker compose exec -T postgres psql -U postgres -d restore_drill -c "SELECT table_namespace, count(*) FROM iceberg_tables GROUP BY 1"
docker compose exec -T postgres psql -U postgres -c "DROP DATABASE restore_drill"
```

Kết quả đúng: có đủ các namespace `bronze`, `silver`, `quarantine`, `gold`, `audit`, với số bảng như hệ thống đang chạy.

### Khôi phục catalog Iceberg thật (khi DB catalog hỏng hoặc bị xoá)

```bash
# 1. Dừng mọi thứ ghi vào catalog (kiểm tra không có DAG đang chạy, xem mục 3)
docker compose stop airflow-scheduler airflow-webserver trino trino-proxy iceberg-rest superset superset-worker superset-beat
# 2. Nạp lại DB catalog từ bản sao lưu
TS=<thư mục trong backups/postgres>
DB=<DB catalog>
docker compose cp backups/postgres/$TS/$DB.dump postgres:/tmp/restore.dump
docker compose exec -T postgres pg_restore -U postgres -d $DB --clean --if-exists --no-owner --role=iceberg /tmp/restore.dump
# 3. Bật lại
docker compose up -d
```

Sau khi khôi phục:
- Catalog trỏ về trạng thái tại lúc sao lưu.
- Watermark được tính từ chính bảng, nên **trigger lại các pipeline là nạp bù đủ**.
- Nếu file metadata mà bản sao lưu trỏ tới đã bị ghi đè trên MinIO, lấy lại bản cũ bằng `mc ls --versions` và `mc undo` trước khi bật Trino.

DB `airflow` và `superset` khôi phục theo cách tương tự: dừng service tương ứng, rồi thay tên DB.

### Rollback cơ chế sao lưu

- `docker compose stop pg-backup`. Thao tác này không ảnh hưởng dữ liệu.
- Tắt versioning: `mc version suspend local/<bucket>` và `mc ilm rule rm --all --force local/<bucket>`.

## 6. Cảnh báo về namespace `legacy_20261205`

Ngày 05/12, các bảng theo mô hình dữ liệu cũ được đổi tên sang `lakehouse.legacy_20261205.<layer>_<bảng>` để giữ lại. Các bảng này **dùng chung đường dẫn file** với bảng mới trên MinIO.

- **Không chạy `remove_orphan_files`** trên bucket warehouse khi còn giữ các bảng legacy, vì thao tác này sẽ xoá file của bảng kia.
- Khi chắc chắn không cần nữa, dọn bằng `DROP TABLE lakehouse.legacy_20261205.<bảng> PURGE`. Lệnh này chỉ xoá file mà metadata của chính bảng đó tham chiếu.

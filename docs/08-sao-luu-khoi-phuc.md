# 08. Sao lưu và khôi phục

Lệnh chạy trong PowerShell tại thư mục gốc repo.

---

## 1. Có gì được sao lưu

| Thành phần | Cơ chế | Giữ bao lâu | Nằm ở |
|---|---|---|---|
| Postgres: **mọi database** (`iceberg_catalog_lakehouse`, `airflow`, `superset`, …) và danh sách role | Service `pg-backup`: `pg_dump -Fc` mỗi 24 giờ | 14 ngày (`BACKUP_RETENTION_DAYS`) | `backups/postgres/<giờ UTC>/` trên máy; còn nguyên sau `down -v` |
| File dữ liệu và metadata Iceberg trên MinIO | Versioning bucket (`minio-init` bật) | Bản cũ giữ 7 ngày | Trong MinIO |
| Lịch sử từng bảng Iceberg | Snapshot | Giữ toàn bộ (chưa có job dọn) | Trong bảng |
| **Oracle nguồn** (schema `LAKEHOUSE`) | **Không tự động.** Người giữ dữ liệu thật tự chạy Data Pump ([mục 3](#3-oracle-nguồn-data-pump)) | Tuỳ người giữ | Máy người giữ dữ liệu |

Catalog Iceberg là "mục lục" của mọi bảng: mất DB này thì file trên MinIO còn nhưng không bảng nào đọc được. Vì vậy sao lưu Postgres là quan trọng nhất.

`backups/` nằm trong `.gitignore`. File dump chứa dữ liệu, hash mật khẩu role, và (với Oracle) dữ liệu cá nhân khách hàng: **không** chép lên nơi công khai.

---

## 2. Postgres

### 2.1. Kiểm tra sao lưu đang chạy

```powershell
docker compose ps pg-backup
Get-ChildItem backups/postgres | Sort-Object Name -Descending | Select-Object -First 3
docker compose logs --tail 20 pg-backup
```

**Đúng khi thấy:** `pg-backup` `(healthy)` (= có bản thành công trong 36 giờ qua); thư mục mới nhất có tên dạng `20261209T083542Z`, bên trong có `<db>.dump` và `globals.sql`. Thư mục đuôi `.partial` là bản đang chạy hoặc bị lỗi (tự xoá sau 60 phút).

### 2.2. Diễn tập khôi phục (không đụng DB thật), nên làm hằng tháng

```powershell
$TS = '<thư mục mới nhất trong backups/postgres>'
docker compose cp "backups/postgres/$TS/iceberg_catalog_lakehouse.dump" postgres:/tmp/restore.dump
docker compose exec -T postgres psql -U postgres -c "DROP DATABASE IF EXISTS restore_drill" -c "CREATE DATABASE restore_drill"
docker compose exec -T postgres pg_restore -U postgres -d restore_drill --no-owner /tmp/restore.dump
docker compose exec -T postgres psql -U postgres -d restore_drill -c "SELECT table_namespace, count(*) FROM iceberg_tables GROUP BY 1 ORDER BY 1"
docker compose exec -T postgres psql -U postgres -d iceberg_catalog_lakehouse -c "SELECT table_namespace, count(*) FROM iceberg_tables GROUP BY 1 ORDER BY 1"
docker compose exec -T postgres psql -U postgres -c "DROP DATABASE restore_drill"
```

**Đúng khi thấy:** hai bảng đếm (bản khôi phục và DB thật) có đủ namespace `audit`, `bronze`, `silver`, `gold`, `quarantine` với số bảng giống nhau. Diễn tập ngày 06/12/2026 đạt: [platform/bien-ban-dien-tap-khoi-phuc.md](platform/bien-ban-dien-tap-khoi-phuc.md).

### 2.3. Khôi phục catalog thật (DB catalog hỏng hoặc bị xoá)

1. Kiểm tra không có lượt DAG nào đang chạy ([06-van-hanh-pipeline.md mục 7](06-van-hanh-pipeline.md#7-dừng-một-lượt-đang-chạy)), rồi dừng mọi thứ ghi/đọc catalog:
   ```powershell
   docker compose stop airflow-scheduler airflow-webserver trino iceberg-rest superset superset-worker superset-beat
   ```
2. Nạp lại DB catalog:
   ```powershell
   $TS = '<thư mục trong backups/postgres>'
   docker compose cp "backups/postgres/$TS/iceberg_catalog_lakehouse.dump" postgres:/tmp/restore.dump
   docker compose exec -T postgres pg_restore -U postgres -d iceberg_catalog_lakehouse --clean --if-exists --no-owner --role=iceberg /tmp/restore.dump
   ```
3. Bật lại: `docker compose up -d`.

Sau khi khôi phục:
- Catalog về trạng thái lúc sao lưu. Mốc nạp tính từ chính bảng, nên **trigger lại `full_pipeline_DAG` là nạp bù đủ** phần sau thời điểm sao lưu.
- Nếu file metadata mà bản sao lưu trỏ tới đã bị ghi đè trên MinIO, lấy lại bản cũ ([mục 4](#4-minio-versioning)) trước khi bật Trino.

DB `airflow` và `superset` khôi phục cùng cách: dừng service tương ứng, thay tên DB và `--role` (`airflow` / `superset`).

---

## 3. Oracle nguồn (Data Pump)

Nhóm chốt ngày 08/12/2026: dữ liệu Oracle thật chỉ nằm trên máy DE. Volume `oracle_data` mất là mất nguồn, nên người giữ dữ liệu phải tự tạo bản dump.

Các lệnh dùng xác thực hệ điều hành (`/ as sysdba`), **không gõ mật khẩu vào lệnh**.

**Xuất** (DB vẫn chạy, chỉ đọc):

```powershell
docker compose exec -T -e ORACLE_PDB_SID=XEPDB1 oracle-db bash -c 'expdp \"/ as sysdba\" schemas=LAKEHOUSE directory=DATA_PUMP_DIR dumpfile=lakehouse_src.dmp logfile=lakehouse_src_exp.log reuse_dumpfiles=yes'
$F = (docker compose exec -T oracle-db bash -c 'ls /opt/oracle/admin/XE/dpdump/*/lakehouse_src.dmp').Trim()
New-Item -ItemType Directory -Force backups/oracle | Out-Null
docker compose cp "oracle-db:$F" "backups/oracle/lakehouse_src_$(Get-Date -Format yyyyMMdd).dmp"
Get-FileHash backups/oracle/lakehouse_src_*.dmp
```

**Đúng khi thấy:** log `expdp` kết thúc bằng `successfully completed`, có số dòng `exported` cho từng bảng; file `.dmp` nằm trong `backups/oracle/`.

**Diễn tập** (nhập vào schema tạm, không đụng dữ liệu thật):

```powershell
docker compose exec -T -e ORACLE_PDB_SID=XEPDB1 oracle-db bash -c 'impdp \"/ as sysdba\" directory=DATA_PUMP_DIR dumpfile=lakehouse_src.dmp remap_schema=LAKEHOUSE:LAKEHOUSE_KIEMTRA'
# so số dòng "imported" với "exported" của bước xuất, rồi xoá schema tạm:
docker compose exec -T -e ORACLE_PDB_SID=XEPDB1 oracle-db bash -c 'echo "drop user lakehouse_kiemtra cascade;" | sqlplus -s / as sysdba'
```

**Khôi phục thật** lên một Oracle mới, còn trống: chép file vào thư mục `DATA_PUMP_DIR` bằng `docker compose cp`, chạy lệnh `impdp` ở trên nhưng **bỏ** `remap_schema`. Lỗi `ORA-31684: Object type USER ... already exists` bỏ qua được (image đã tạo sẵn user).

---

## 4. MinIO versioning

Mỗi lần một file trong bucket `lakehouse` bị ghi đè hoặc xoá, MinIO giữ bản cũ 7 ngày. Dùng khi file metadata Iceberg bị ghi đè nhầm (hiếm; thường chỉ cần lùi snapshot ở [mục 5](#5-snapshot-iceberg)).

```powershell
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc ls --versions local/lakehouse/<đường dẫn>'
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc undo local/lakehouse/<đường dẫn file>'
```

---

## 5. Snapshot Iceberg

Mỗi lần ghi (kể cả `DELETE`, `rollback_to_snapshot`) tạo một snapshot mới; snapshot cũ còn nguyên. Vì vậy mọi thao tác lùi đều cứu lại được.

**Xem lịch sử một bảng** (SQL Lab):

```sql
SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor
FROM iceberg.silver."sales$history"
ORDER BY made_current_at DESC
```

**Đọc bảng tại một thời điểm** (time travel, chỉ đọc):

```sql
SELECT count(*) FROM iceberg.silver.sales FOR TIMESTAMP AS OF TIMESTAMP '2026-12-08 00:00:00 UTC'
```

Lùi bảng về snapshot cũ (ghi): [07-xu-ly-su-co.md mục 3.2](07-xu-ly-su-co.md#32-lùi-một-lô-đã-nạp-sai).

---

## 6. Giữ bao lâu và dọn dẹp

| Thứ có thể phình | Cơ chế dọn | Tự động? | Giữ |
|---|---|---|---|
| Log task Airflow (`infrastructure/airflow/logs`) | `airflow-log-cleanup` | Mỗi lần `docker compose up -d`; chạy tay: `docker compose run --rm airflow-log-cleanup` | 30 ngày (`AIRFLOW_LOG_RETENTION_DAYS`) |
| Log container Docker | `x-logging` trong compose | Có | 5 file × 10 MB mỗi container |
| Bản sao lưu Postgres | `pg-backup` | Có | 14 ngày |
| Bản cũ của file trên MinIO | Versioning + ILM | Có | 7 ngày |
| Thư mục tạm Spark worker | `spark.worker.cleanup` | Có | 24 giờ |
| Build cache Docker | `docker builder prune` | Không; chạy khi đĩa đầy | — |
| Lịch sử chạy trong DB Airflow | `docker compose exec airflow-scheduler airflow db clean --clean-before-timestamp <ngày> --yes` | Không; vài tháng một lần | Tuỳ chọn |
| Snapshot và file nhỏ của bảng Iceberg | `expire_snapshots`, `rewrite_data_files` | **Chưa có** | — |

Khi có job `expire_snapshots`: snapshot bị dọn thì không lùi về được nữa. Giữ ít nhất số ngày đủ để phát hiện một lô sai (đề xuất ≥ 7 ngày, bằng thời gian giữ bản cũ của MinIO).

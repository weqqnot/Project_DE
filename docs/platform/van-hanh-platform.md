# Vận hành phần Data Platform

> Bản đồ toàn bộ hạ tầng (mỗi service để làm gì): [`ban-do-ha-tang.md`](ban-do-ha-tang.md). Xử lý lỗi: [`runbook-ha-tang.md`](runbook-ha-tang.md).
>
> Chủ sở hữu: Data Platform. Tài liệu chung `docs/lenh-van-hanh-giam-sat.md` do DE/DO quản lý. File này chỉ gồm thao tác vận hành của các thành phần Platform.

## 1. Bucket và DB catalog Iceberg (chốt 06/12/2026)

**Dùng bucket `lakehouse` với DB catalog `iceberg_catalog_lakehouse`**, đúng như cấu hình trong repo.

| | `lakehouse` (đang dùng) | `warehouse` (dự phòng, chỉ đọc) |
|---|---|---|
| Ai dùng | Repo, máy mọi thành viên, đề bài ("MinIO có bucket lakehouse") | Chỉ máy của Platform, qua file override ngoài repo, từ 27/11 đến 06/12 |
| DB catalog | `iceberg_catalog_lakehouse` | `iceberg_catalog` |
| Dữ liệu | Dựng lại ngày 06/12 bằng 4 pipeline của DE | Bản đúng mô hình mới ngày 05/12, cùng các namespace test |

Vì sao chọn `lakehouse`:
1. Code DE/DO **không ghi tên bucket nào**. Spark chỉ gọi catalog `lakehouse`, còn vị trí lưu do `iceberg-rest` quyết định (`CATALOG_WAREHOUSE`). Đổi bucket vì thế không phải sửa code của họ.
2. Ai clone repo về cũng chạy ra đúng cấu hình này, không phụ thuộc file riêng của một máy.
3. File override cũ còn **thay luôn** `spark-defaults.conf` và `iceberg.properties` của repo bằng bản cũ: ghi cứng mật khẩu root MinIO, tải jar qua Maven lúc chạy, không giới hạn RAM cho driver. Bỏ override thì cấu hình đã chốt của Platform mới thực sự có hiệu lực.

Bucket `warehouse` vẫn được giữ, vì hai lý do:
- `docs/healthcheck_all.py` của DO kiểm tra bucket này có tồn tại.
- Nó là bản dự phòng.

User ứng dụng `lakehouse-app` vẫn có quyền trên cả hai bucket (`MINIO_APP_BUCKETS=warehouse,lakehouse` trong `.env`) để quay lại được khi cần.

**Quay lại `warehouse`:** bỏ dấu `#` trước dòng `COMPOSE_FILE` trong `.env` (bản sao lưu ở `backups/env/`), rồi chạy `docker compose up -d --remove-orphans`.

Trước mọi thao tác sao lưu hoặc khôi phục, kiểm tra cấu hình đang có hiệu lực:

```bash
docker compose config | grep -E 'CATALOG_URI|CATALOG_WAREHOUSE'
```

Trong các lệnh bên dưới, `<DB catalog>` là tên DB lấy từ `CATALOG_URI`.

## 2. RAM: chuẩn theo máy yếu nhất của nhóm (12 GB)

### 2.1. Cấu hình WSL trên từng máy

Docker Desktop chạy trong WSL2. Mặc định WSL chỉ được dùng 50% RAM máy, nên máy 12 GB chỉ còn khoảng 6 GB cho Docker, **không đủ** chạy stack. Mỗi thành viên tạo file `C:\Users\<tên>\.wslconfig` theo quy tắc:

> **RAM cho WSL = tổng RAM máy − 4 GB** (để Windows còn chỗ chạy), **tối đa 12 GB**; swap 4 GB.

| RAM máy | `memory=` | `swap=` |
|---|---|---|
| 12 GB | `8GB` | `4GB` |
| 16 GB | `12GB` | `4GB` |
| 20 GB trở lên | `12GB` | `4GB` |

```ini
[wsl2]
memory=8GB
swap=4GB
```

Áp dụng theo thứ tự:
1. Quit Docker Desktop.
2. Chạy `wsl --shutdown`.
3. Mở lại Docker Desktop.
4. Kiểm tra bằng `docker info --format '{{.MemTotal}}'`.

Rollback: xoá file `.wslconfig`.

### 2.2. Số đo thật trên máy giả lập 12 GB (06/12/2026)

Điều kiện đo:
- WSL giới hạn 8 GB + 4 GB swap.
- Dựng lại **toàn bộ** 4 pipeline từ bảng rỗng: 1 triệu khách hàng, 550 nghìn dòng sales.
- Đo mỗi 5 giây.

| Service | Giới hạn (`mem_limit`) | Đỉnh đo được | Ghi chú |
|---|---|---|---|
| `spark-worker` | 3.5G | 2.8 GB | Executor 2 GB do DE đặt (`spark.executor.memory`), không đổi |
| `oracle-db` | 2.5G | 2.0 GB | Nguồn dữ liệu |
| `airflow-scheduler` | 3G | 1.8 GB | Chứa cả Spark driver 1 GB |
| `minio` | 1G | 0.9 GB | `GOMEMLIMIT=512MiB` |
| `trino` | 1.5G | 0.7 GB | Heap 1 GB (`jvm.config`), mỗi truy vấn tối đa 640 MB |
| `airflow-webserver` | 1.5G | 0.7 GB | 2 gunicorn worker |
| Superset (web, worker, beat) | 1.5G / 1G / 512M | 0.9 GB tổng | |
| `iceberg-rest` | 640M | 0.2 GB | Heap 384 MB |
| `spark-master` | 512M | 0.2 GB | `SPARK_DAEMON_MEMORY=256m` |
| Còn lại (Postgres, Valkey, Mailpit, proxy, backup) | | 0.15 GB | |

Kết quả:
- 4 pipeline `success`, chạy 29 phút (máy WSL 9.6 GB chạy 23 phút).
- Không container nào bị OOM hay khởi động lại.
- Lúc nặng nhất, máy còn 1.1 GB trống và dùng 3 GB swap.

**Máy 12 GB chạy được nhưng sát ngưỡng.** Vì phải dùng swap nên log có cảnh báo thật, không phải nhiễu (đo lại 08/12/2026, WSL 8 GB):
- `oracle-db`: `WARNING: Heavy swapping observed on system in last 5 mins` và `VKTM detected a time stall`.
- `trino`: `RemoteNodeMemory ... has not returned in ...s` (node chậm trả lời vì bị swap).

Lúc rảnh stack đã dùng khoảng 5.6 GB; khi job Spark chạy, executor 2 GB và driver 1 GB đẩy tổng lên quá 8 GB.
Vì vậy **cấu hình khuyến nghị là máy 16 GB trở lên (WSL 12 GB)**: tiêu chí "không cảnh báo" chỉ kiểm trên cấu hình này.
Máy 12 GB vẫn dùng được để học và demo, nhưng chấp nhận hai cảnh báo trên.

Khi chạy pipeline lớn mà không cần Superset, có thể tạm dừng Superset để có thêm khoảng 0.9 GB:

```bash
docker compose stop superset superset-worker superset-beat   # tạm dừng
docker compose start superset superset-worker superset-beat  # bật lại
```

Cảnh báo Alerts & Reports của DO cũng dừng trong thời gian đó.

### 2.3. Khi một service bị kill

Service vượt `mem_limit` thì chỉ service đó bị kill, rồi được `restart: unless-stopped` dựng lại.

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

## 4. Lối đọc Trino cho DAG và script (HTTPS)

Mọi DAG hoặc script chạy trong Airflow muốn đọc Trino đều đi **một lối duy nhất**: HTTPS cổng 8443, có mật khẩu.
- Tài khoản: Connection `trino_default` (biến `AIRFLOW_CONN_TRINO_DEFAULT`), user `airflow_service`, chỉ đọc `iceberg`, không thấy `oracle`.
- Chứng chỉ để kiểm TLS: file ở đường dẫn `TRINO_CA_CERT`.
- Thư viện `trino` đã có sẵn trong image Airflow.
- Điều kiện: `.env` có `TRINO_AIRFLOW_PASSWORD` khớp mật khẩu `airflow_service` trong `password.db`.
- Mẫu code đang chạy thật: biến `TRINO_TRONG_CONTAINER` trong `infrastructure/scripts/platform_check.py` (mục 5–7 của script dùng lối này).

**Ngày 07/12/2026: đã gỡ `trino-proxy`.** Proxy là cầu nối HTTP không mật khẩu, chỉ phục vụ DAG `daily_report` của DataOps.
- Lý do gỡ: đề bài không yêu cầu báo cáo email tự động; Superset Alerts & Reports đã gửi báo cáo; bớt một đường HTTP không mật khẩu và bớt một nơi giữ mật khẩu `airflow_service`.
- `daily_report` vẫn nằm trong repo và **đang tắt**. Nếu bật lên khi chưa chuyển sang HTTPS thì DAG sẽ lỗi. DataOps có thể bỏ DAG này hoặc chuyển sang lối HTTPS ở trên.
- Rollback: `git revert` commit gỡ proxy, rồi `docker compose up -d`.

## 5. Sao lưu & khôi phục

### Có gì được sao lưu

| Thành phần | Cơ chế | Giữ bao lâu | Ở đâu |
|---|---|---|---|
| Postgres: **mọi database** (catalog Iceberg, `airflow`, `superset`, …) và role | Service `pg-backup` chạy `pg_dump -Fc` mỗi 24h. Đặt `BACKUP_DATABASES` nếu muốn giới hạn | 14 ngày (`BACKUP_RETENTION_DAYS`) | `./backups/postgres/<UTC timestamp>/` trên host; vẫn còn khi chạy `down -v` |
| File dữ liệu và metadata Iceberg trên MinIO | Versioning bucket (`minio-init`) | Bản cũ giữ 7 ngày (ILM) | Trong MinIO |
| Lịch sử bảng | Snapshot Iceberg | Giữ toàn bộ (chưa có job dọn) | Trong bảng |
| **Oracle nguồn (schema `LAKEHOUSE`)** | **Không có sao lưu tự động.** Người giữ dữ liệu thật (DE) tự chạy `expdp`, xem mục "Sao lưu Oracle nguồn" ngay dưới | Tuỳ người giữ | Máy của người giữ dữ liệu |

### Sao lưu Oracle nguồn (Data Pump), làm trên máy đang giữ dữ liệu thật

Nhóm chốt **phương án C** ngày 08/12/2026: dữ liệu Oracle thật chỉ nằm trên máy DE; máy khác dùng dữ liệu mẫu hoặc stack thử (`docs/dung-may-moi.md` bước 9). Volume `oracle_data` mất là mất nguồn, nên phải có bản dump để khôi phục.

Các lệnh dưới đây dùng xác thực hệ điều hành (`/ as sysdba` cùng `ORACLE_PDB_SID=XEPDB1`), nên **không gõ mật khẩu vào lệnh** và mật khẩu không lọt vào lịch sử shell. Đã chạy thử trên stack thử ngày 08/12/2026: xuất 4 bảng, 3.425 dòng, mất 91 giây; nhập lại vào schema tạm đủ cả 4 bảng.

```bash
# 1. Xuất (DB vẫn chạy, chỉ đọc). File nằm trong thư mục DATA_PUMP_DIR của PDB.
docker compose exec -T -e ORACLE_PDB_SID=XEPDB1 oracle-db bash -c \
  'expdp \"/ as sysdba\" schemas=LAKEHOUSE directory=DATA_PUMP_DIR dumpfile=lakehouse_src.dmp logfile=lakehouse_src_exp.log reuse_dumpfiles=yes'
# 2. Chép ra máy, ghi checksum
F=$(docker compose exec -T oracle-db bash -c 'ls /opt/oracle/admin/XE/dpdump/*/lakehouse_src.dmp')
docker compose cp "oracle-db:$F" backups/oracle/lakehouse_src_$(date +%Y%m%d).dmp
sha256sum backups/oracle/lakehouse_src_*.dmp
```

Diễn tập khôi phục, không đụng dữ liệu thật: nhập vào một schema tạm, đếm dòng, rồi xoá schema tạm.

```bash
docker compose exec -T -e ORACLE_PDB_SID=XEPDB1 oracle-db bash -c \
  'impdp \"/ as sysdba\" directory=DATA_PUMP_DIR dumpfile=lakehouse_src.dmp remap_schema=LAKEHOUSE:LAKEHOUSE_KIEMTRA'
# so số dòng "imported" với "exported" của bước xuất, rồi:
docker compose exec -T -e ORACLE_PDB_SID=XEPDB1 oracle-db bash -c 'echo "drop user lakehouse_kiemtra cascade;" | sqlplus -s / as sysdba'
```

Khôi phục thật lên một Oracle **mới, còn trống** (máy khác, hoặc sau khi mất volume): chép file vào thư mục `DATA_PUMP_DIR` bằng `docker compose cp`, rồi chạy lại lệnh `impdp` ở trên nhưng **bỏ** `remap_schema`. User `LAKEHOUSE` đã được image tạo sẵn, nên `impdp` báo `ORA-31684: Object type USER ... already exists`. Lỗi này bỏ qua được.

> File dump chứa toàn bộ dữ liệu nguồn, trong đó có PII của khách hàng. `backups/` nằm trong `.gitignore`. Không chép file dump lên nơi công khai.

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
docker compose stop airflow-scheduler airflow-webserver trino iceberg-rest superset superset-worker superset-beat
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

## 6. Cảnh báo về namespace legacy

Các bảng theo mô hình dữ liệu cũ được đổi tên (không xoá) để giữ lại:
- Bucket `lakehouse` (đang dùng): `lakehouse.legacy_20261206.<layer>_<bảng>`, gồm 21 bảng, làm ngày 06/12.
- Bucket `lakehouse`: `lakehouse.legacy_20261206b.<layer>_<bảng>`, gồm 14 bảng mô hình mới, cất lại trước lần thử máy 12 GB ngày 06/12.
- Bucket `warehouse` (dự phòng): `legacy_20261205`, làm ngày 05/12.

Các bảng legacy **dùng chung đường dẫn file** với bảng mới trên MinIO.

- **Không chạy `remove_orphan_files`** trên bucket warehouse khi còn giữ các bảng legacy, vì thao tác này sẽ xoá file của bảng kia.
- Khi chắc chắn không cần nữa, dọn bằng `DROP TABLE lakehouse.legacy_20261205.<bảng> PURGE`. Lệnh này chỉ xoá file mà metadata của chính bảng đó tham chiếu.

## 7. Đánh giá image (06/12/2026)

Tiêu chí chọn image:
- Nguồn gốc rõ ràng, còn được vá lỗi bảo mật.
- Đủ tính năng.
- Không ảnh hưởng code DE/DO.

| Image | Tình trạng | Quyết định | Lý do |
|---|---|---|---|
| `bitnamilegacy/minio:2025.4.22` | Không còn được vá | **Giữ, có ghi rủi ro** | MinIO Community Edition đã dừng phát hành image từ 10/2025 và lưu trữ repo từ 04/2026. Thay thế (SeaweedFS, Garage, RustFS, fork `pgsty/silo`) phải chuyển dữ liệu và **làm hỏng `docs/healthcheck_all.py` của DO**, vì script này gọi `mc` trong container `minio`. MinIO chỉ mở cổng trên `127.0.0.1`, đã tách user ứng dụng. Ghi vào báo cáo là việc phải làm khi lên production |
| `tabulario/iceberg-rest:1.6.0` | Không còn cập nhật | **Giữ** | Bản chính thức `apache/iceberg-rest-fixture` là image dùng cho kiểm thử và **không có driver PostgreSQL** (apache/iceberg#14802). Chuyển sang Polaris, Lakekeeper hoặc Nessie phải chuyển catalog, rủi ro cao trước hạn 12/12. Image không mở cổng ra ngoài; khớp client Iceberg 1.6.1 của DE |
| `lakehouse-superset:3.1.0` | Hết hỗ trợ | **Giữ** | Nâng lên 4.x/5.x có thể làm hỏng `setup_alerts_reports.py` và `ops_dashboard.py` của DO |
| `trinodb/trino:455` | Cũ nhưng là image chính thức | Giữ | Hoạt động ổn, đã có TLS, mật khẩu và phân quyền |
| `postgres:16.16-alpine`, `valkey/valkey:8.1.9-alpine`, `nginx:1.28.3-alpine`, `axllent/mailpit:v1.34.1` | Image chính thức, có cố định phiên bản | Giữ | |
| `gvenzl/oracle-xe:21-slim` (build thành `lakehouse-oracle-xe:21-slim`, chỉ sửa quyền `oradism`) | Image cộng đồng phổ biến | Giữ | Nguồn dữ liệu của DE |
| `lakehouse-spark`, `lakehouse-airflow` | Tự build, jar kiểm SHA-256 | Giữ | Xem `bo-image-da-chot.md` |

Nguồn tham khảo:
- MinIO: https://vonng.com/en/db/minio-is-dead/ và https://www.stablebuild.com/blog/minio-images-disappeared-from-docker-hub
- Iceberg REST fixture: https://github.com/apache/iceberg/issues/14802

## 8. Chống phình dữ liệu khi dùng lâu dài

| Thứ có thể phình | Cơ chế dọn | Tự động? | Giữ bao lâu |
|---|---|---|---|
| Log task Airflow (`infrastructure/airflow/logs`) | Service `airflow-log-cleanup`: chạy 1 lần rồi thoát, **không tốn RAM** | Mỗi lần `docker compose up -d`; chạy tay: `docker compose run --rm airflow-log-cleanup` | 30 ngày (`AIRFLOW_LOG_RETENTION_DAYS`) |
| Log container Docker | `x-logging` trong compose | Có | 5 file × 10 MB mỗi container |
| Bản sao lưu Postgres | `pg-backup` | Có | 14 ngày |
| Bản cũ của object trên MinIO | Versioning + ILM (`minio-init`) | Có | 7 ngày |
| Thư mục tạm của Spark worker | `spark.worker.cleanup` | Có | 24 giờ |
| Build cache Docker | `docker builder prune` | Không, chạy tay khi đĩa đầy | — |
| Bảng metadata Airflow (lịch sử chạy) | `docker compose exec airflow-scheduler airflow db clean --clean-before-timestamp <ngày> --yes` | Không, chạy tay vài tháng một lần | Tuỳ chọn |
| Snapshot và file nhỏ của bảng Iceberg | `expire_snapshots`, `rewrite_data_files` | **Chưa có**; việc của DE (đã bàn giao) | — |
| Bảng legacy (`legacy_20261206`, `legacy_20261206b`) | `DROP TABLE ... PURGE` (xem mục 6) | Không; chỉ làm khi nhóm chắc chắn không cần | — |

Theo dõi: `python infrastructure/scripts/platform_check.py`, mục 10, báo FAIL khi log Airflow vượt 1 GB.

Log kiểm thử của DataOps (`tests/dataops_task1/logs`) **không** được gắn vào `airflow-log-cleanup`, nên không bao giờ bị xoá.

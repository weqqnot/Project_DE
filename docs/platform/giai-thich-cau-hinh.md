# Giải thích file cấu hình hạ tầng

Các file cấu hình của Data Platform **không chứa comment**. Mọi giải thích nằm ở đây, xếp theo file. Trong mỗi file, mục con mang đúng tên khoá hoặc tên service trong file đó, để tra bằng Ctrl+F.

Mỗi mục trả lời tối đa 3 câu hỏi: **để làm gì**, **vì sao chọn giá trị này**, **rollback** (cách quay lại nếu thay đổi gây lỗi). Mục nào không có rollback thì đó là cấu hình gốc, không phải thay đổi.

Khi sửa một file cấu hình, sửa luôn mục tương ứng ở đây trong cùng commit.

Danh sách file:
1. [`docker-compose.yml`](#1-docker-composeyml)
2. [`docker-compose.test.yml`](#2-docker-composetestyml)
3. [`.env.example`](#3-envexample)
4. [`.gitignore`](#4-gitignore)
5. [Dockerfile](#5-dockerfile)
6. [`infrastructure/spark/conf/spark-defaults.conf`](#6-spark-defaultsconf)
7. [Trino: `infrastructure/trino/`](#7-trino)
8. [Script khởi tạo và vận hành (`.sh`)](#8-script-sh)
9. [Python cấu hình](#9-python-cấu-hình)

---

## 1. `docker-compose.yml`

### Khung chung

**`networks`: 2 mạng tách theo chức năng.**
- `lakehouse_net` là lớp dữ liệu: Oracle, MinIO, Postgres, REST catalog, Spark, Airflow, Trino, Mailpit.
- `bi_net` là lớp khai thác: Superset (web, worker, beat) và Redis (Valkey). Từ mạng này chỉ thấy được Trino, Postgres, Mailpit.
- Hệ quả: Superset không gọi thẳng được MinIO, Oracle, REST catalog hay Spark. Mọi truy vấn phải đi qua Trino, nơi có xác thực và phân quyền.
- Không service nào mở cổng ra ngoài `127.0.0.1`.

**`x-logging`: xoay vòng log Docker.** Mỗi container giữ tối đa 5 file × 10 MB. Mặc định `json-file` không giới hạn, chạy lâu sẽ đầy đĩa.

**`x-s3-env`: khoá MinIO cho Spark, Trino và REST catalog.**
- Dùng user ứng dụng `MINIO_APP_ACCESS_KEY`, do `minio-init` tạo, với policy `lakehouse-rw`: chỉ thao tác object trong bucket `lakehouse`. Root key chỉ dùng cho console và `minio-init`.
- Cú pháp `${BIEN:?...}` làm `docker compose` báo lỗi ngay nếu `.env` thiếu biến.
- Rollback: trỏ lại `${MINIO_ROOT_USER}` / `${MINIO_ROOT_PASSWORD}`.

**`x-spark-common`, `x-superset-common`:** phần chung của các service cùng image (build, image, mạng). Riêng `x-superset-common` mount `./infrastructure/superset` vào `/app/pythonpath`, vì Superset tự nạp `superset_config.py` từ thư mục này.

### `x-airflow-common` (dùng cho `airflow-init`, `airflow-webserver`, `airflow-scheduler`)

| Khoá | Để làm gì / vì sao | Rollback |
|---|---|---|
| `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD` | Lấy chuỗi kết nối DB từ `render_db_conn.py`, để mật khẩu có ký tự đặc biệt vẫn ghép đúng (mục 9) | |
| `AIRFLOW__CORE__FERNET_KEY` | **Bắt buộc.** Thiếu key thì Airflow lưu mật khẩu Connection/Variable dạng rõ trong Postgres. `.env.example` có sẵn key lab; sinh key mới: mục 3. Đổi key: đặt `moi,cu` rồi chạy `airflow rotate-fernet-key` | |
| `AIRFLOW_CONN_SMTP_DEFAULT` | Connection `smtp_default` trỏ tới Mailpit. Thiếu nó, Airflow 2.9 đọc `[smtp] smtp_user/smtp_password` và in `section/key [smtp/smtp_user] not found` kèm `RemovedInAirflow3Warning` (Airflow 3 bỏ cách này). Login/mật khẩu ở đây **không phải bí mật**: Mailpit nhận mọi tài khoản. Muốn gửi qua SMTP thật (Gmail…), đặt `AIRFLOW_ALERT_SMTP_CONN_ID` sang connection riêng (mục 3) | Xoá dòng này và 2 biến `MP_SMTP_AUTH_*` của `mailpit` |
| `AIRFLOW__WEBSERVER__WORKERS: 2` | Mặc định 4 worker gunicorn tốn khoảng 1,2 GB RAM; 2 là đủ cho lab | |
| `AIRFLOW__WEBSERVER__WORKER_REFRESH_BATCH_SIZE: "0"` | Mặc định cứ 6000 giây webserver giết worker cũ, tạo worker mới, và mỗi lần gunicorn in `[ERROR] Worker (pid:..) was sent SIGTERM!`. DAG đã được lưu vào DB nên webserver không cần nạp lại code. `0` = tắt (theo `config.yml` của Airflow 2.9.3) | Xoá dòng (về mặc định 1) |
| `AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER: "True"` | Mỗi task chạy trong tiến trình Python mới thay vì `fork()`. Python 3.12 cảnh báo `DeprecationWarning: ... use of fork() may lead to deadlocks` ở mọi task. Đổi lại mỗi task khởi động chậm hơn khoảng 1–2 giây | Xoá dòng |
| `AIRFLOW_CONN_TRINO_DEFAULT`, `TRINO_CA_CERT` | Cách chuẩn để DAG/script đọc Trino: HTTPS 8443, mật khẩu, tài khoản `airflow_service` chỉ đọc `iceberg` (`etc/rules.json`). Dùng `BaseHook.get_connection("trino_default")` kèm CA ở `TRINO_CA_CERT`. Code mẫu: `infrastructure/scripts/platform_check.py` | |
| `AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK` | Scheduler mở `/health` ở cổng 8974 (chỉ trong container) cho healthcheck | |
| `AIRFLOW__SCHEDULER__PARSING_PROCESSES: "1"` | Phân tích file DAG tuần tự (mặc định 2 tiến trình song song). Khi DB còn trống, 2 DAG cùng khai báo Dataset `lakehouse://...` được phân tích cùng lúc, cả hai INSERT vào bảng dataset, gây lỗi `duplicate key ... idx_uri_unique` và `Failed to write serialized DAG` (Airflow 2.9.3). Repo chỉ có khoảng 9 file DAG nên chạy tuần tự không chậm đáng kể | Xoá dòng (về 2) |

**Mount (`volumes`):**
- `./infrastructure/airflow/dags`: thư mục DAG chính.
- Mount `./tests/dataops_task1/dags` đã gỡ ngày 08/12/2026. DataOps đã xoá các DAG test trong đó. Hai file helper còn lại không có DAG, không ai import, nên Airflow chỉ in `No viable dags retrieved from .../task1_common.py` mỗi lượt quét. Rollback: thêm lại dòng mount.
- `./infrastructure/trino/.auth/public`: chỉ chứa chứng chỉ CA công khai (do `init-auth.sh` chép ra). **Không** mount `password.db`.
- Đã bỏ ngày 09/12/2026 vì không dùng: mount `./tests/jobs`, `./tests/gold`, `./tests/silver` (test pytest chạy trên máy host; `tests/dags` gọi `jobs` không được mount vào Airflow) và volume `airflow_ivy` (mục 6). Rollback: thêm lại dòng mount.

### `oracle-db`

- **Để làm gì:** chỉ là **nguồn dữ liệu**. Spark đọc qua JDBC, Trino đọc qua catalog `oracle`; không ai ghi vào.
- **Image:** gốc `gvenzl/oracle-xe:21.3.0-slim`, không tự build. Pin `21.3.0` (bản XE cuối cùng) để mỗi lần pull ra cùng một image. Lý do chọn: `bo-image-da-chot.md` mục 3.1. Rollback về image tự build cũ: `git revert` commit "Oracle dùng image gốc".
- **`stop_grace_period: 60s`:** thời gian chờ Oracle tắt êm trước khi Docker SIGKILL. Docker Desktop trên máy nhóm chỉ chờ khoảng 3 giây (đo ngày 08/12: `docker stop` mất 3,8 s rồi exit 137). Khi đó Oracle bị kill giữa lúc `shutdown immediate`, lần khởi động sau phải tự phục hồi (crash recovery). Rollback: xoá dòng.
- Kết quả kiểm thử: `nghiem-thu/kiem-thu-oracle-2026-12-09.md`.

### `minio`

- **`mem_limit: 1g`:** theo ngân sách RAM cho máy 12 GB (`van-hanh-platform.md` mục 2).
- **`GOMEMLIMIT: 512MiB`:** MinIO viết bằng Go. Biến này báo Go dọn rác sớm khi bộ nhớ chạm 512 MB, thay vì giữ khoảng 700 MB cache. Dữ liệu lab nhỏ nên không ảnh hưởng tốc độ.

### `minio-init`

- Chạy 1 lần rồi thoát: tạo bucket (`mc mb --ignore-existing`), bật versioning và luật dọn bản cũ, tạo user ứng dụng (chi tiết: `init-minio.sh`, mục 8). Vì vậy service `minio` không cần `MINIO_DEFAULT_BUCKETS` (đã bỏ ngày 09/12/2026; rollback: thêm lại `MINIO_DEFAULT_BUCKETS: lakehouse`).
- **`MINIO_APP_BUCKETS`:** các bucket user ứng dụng được dùng, cách nhau dấu phẩy. Phải gồm bucket của `CATALOG_WAREHOUSE`. Ví dụ máy đang dùng bucket `warehouse`: `warehouse,lakehouse`.

### `postgres`

- **`stop_grace_period: 30s`:** cùng lý do với `oracle-db` (Docker Desktop chỉ chờ khoảng 3 giây), tránh bị kill giữa checkpoint khi đang ghi nhiều. Rollback: xoá dòng.
- **`AIRFLOW_DB_PASSWORD`, `SUPERSET_DB_PASSWORD`, `ICEBERG_CATALOG_DB_PASSWORD`:** truyền vào để `init/01-init-databases.sh` tạo user và DB `airflow`, `superset`, `iceberg_catalog_lakehouse` (chỉ chạy lần đầu của volume). Tên user và DB ghi cứng trong script, nên không truyền biến tên.
- **Cổng `${POSTGRES_HOST_PORT:-5432}`:** đổi được nếu máy đã có Postgres chiếm 5432.
- **Healthcheck `pg_isready -h 127.0.0.1`:** kiểm qua TCP, không qua Unix socket. Lần khởi tạo đầu, image chạy một server **tạm** chỉ nghe socket để chạy `init/*.sh`, rồi tắt. Nếu kiểm qua socket, healthcheck báo healthy ở pha tạm (service phụ thuộc khởi động quá sớm), và lần kiểm trùng lúc server tạm tắt sinh log `FATAL: the database system is shutting down`. Rollback: bỏ `-h 127.0.0.1`.
- **Mạng `bi_net`:** Superset lưu metadata ở DB `superset`.

### `pg-backup`

- Sao lưu Postgres (catalog Iceberg, Airflow, Superset) mỗi 24 giờ ra `./backups/postgres` trên máy thật. Chi tiết: `pg_backup.sh`, mục 8.
- **`stop_grace_period: 30s`:** cho lượt `pg_dump` đang chạy kịp xong. Script có `trap`, nên khi rảnh thì thoát ngay. Rollback: xoá dòng.
- **`BACKUP_DATABASES` để trống** = sao lưu mọi database. An toàn khi tên DB catalog bị đổi.
- **Healthcheck:** `unhealthy` nếu lần sao lưu thành công gần nhất (`/backups/.last_success`) đã quá 36 giờ (2160 phút).

### `iceberg-rest`

- Catalog REST cho Spark và Trino. Danh mục bảng lưu trong Postgres (`JdbcCatalog`), file dữ liệu trên MinIO (`S3FileIO`).
- **`<<: *s3-env`:** khoá MinIO để S3FileIO ghi metadata bảng.
- **`JAVA_TOOL_OPTIONS: -Xmx384m`:** catalog chỉ đọc/ghi con trỏ bảng, không xử lý dữ liệu.
- **`CATALOG_WAREHOUSE: s3://lakehouse/`:** bucket gốc trên MinIO.
- **Không publish cổng 8181:** REST catalog không có xác thực, chỉ dùng trong `lakehouse_net`.
- **Healthcheck:** image không có `curl`/`wget`, nên dùng `bash /dev/tcp` gọi `GET /v1/config`; healthy khi trả HTTP 200.

### `spark-master`, `spark-worker`

- **`SPARK_DAEMON_MEMORY: 256m`:** heap của tiến trình Master/Worker. Master chỉ điều phối; Worker chỉ quản lý executor (executor chạy JVM riêng, RAM do `spark.executor.memory` trong `spark-defaults.conf` quyết định). Mặc định 1 GB là thừa.
- **Không publish 7077:** Spark standalone không có xác thực. Airflow submit job qua `lakehouse_net`.
- **Healthcheck:** như `iceberg-rest`, gọi `GET /` của Web UI qua `bash /dev/tcp`.
- **Worker `--cores 2 --memory 2G`**, `SPARK_WORKER_OPTS` dọn thư mục app cũ sau 1 ngày.

### `trino-auth-init`

- Chạy 1 lần trước `trino`, `superset-init`, `airflow-webserver`, `airflow-scheduler`: chạy `init-auth.sh` để tạo chứng chỉ, shared secret và 3 tài khoản Trino từ `TRINO_*_PASSWORD` trong `.env`. Nhờ vậy clone về chỉ cần copy `.env` rồi `up`.
- **Image `httpd:2.4.71`:** có sẵn `htpasswd` (băm bcrypt) và `openssl`.
- **Chạy bằng root:** trên Linux, Docker tự tạo thư mục `.auth` thuộc root, user khác không ghi được. Cuối script `chown` về `1000:1000` (user `trino`).
- **`network_mode: none`:** không cần mạng.
- Rollback: xoá service này và các `depends_on` tới nó, rồi tạo `.auth` bằng tay theo commit trước.

### `trino`

- **`mem_limit: 1536m`:** heap Java 1 GB (`jvm.config`) cộng khoảng 0,5 GB ngoài heap.
- **`entrypoint`:** đọc `/run/trino-auth/shared_secret` vào biến `TRINO_INTERNAL_SHARED_SECRET` rồi chạy `run-trino` (lệnh gốc của image). Không dùng `env_file` vì Compose đọc `env_file` ngay lúc nạp project, khi `trino-auth-init` chưa kịp tạo file. Rollback: xoá `entrypoint`, thêm lại `env_file: .auth/trino.env`.
- **`environment`:** catalog `iceberg` và `oracle` đọc khoá qua `${ENV:...}` trong `etc/catalog/*.properties`.
- **Healthcheck:** dùng sẵn `HEALTHCHECK` của image `trinodb/trino` (gọi `/v1/info` qua HTTP 8080 nội bộ).
- **Mạng `bi_net`:** cửa duy nhất để Superset đọc dữ liệu (HTTPS 8443, tài khoản `superset_service`).

### `airflow-init`

- Chạy 1 lần: `airflow db migrate`, tạo pool, tạo admin.
- **Mật khẩu admin đi qua `environment`**, bash đọc lúc chạy (`$$VAR`). Compose không chèn nguyên văn mật khẩu vào nội dung lệnh (trước đây mật khẩu nằm trong script `bash -c` suốt thời gian init).
- **`airflow pools set spark 1`:** mọi job Spark (`pool="spark"` trong `plugins/dag_common.py`) chạy lần lượt, vì worker chỉ có 2 core / 2 GB.
- **Chỉ tạo admin khi chưa có**, không dùng `|| true`: lỗi thật khi tạo user sẽ làm init FAILED thay vì bị nuốt.

### `airflow-webserver`

- **`stop_grace_period: 30s`:** cho gunicorn kịp đóng worker (cùng lý do với `oracle-db`). Rollback: xoá dòng.
- **`command: rm -f ...airflow-webserver.pid && exec airflow webserver`:** `docker compose stop` giữ file pid cũ trong container. Lần `start` sau, gunicorn thấy pid đó (đã bị tiến trình khác dùng lại), in `Already running on PID ..`, treo 120 giây rồi tự khởi động lại. Xoá file pid trước khi chạy (container chỉ có 1 webserver). Rollback: `command: webserver`.
- **`entrypoint: dumb-init --single-child`:** chỉ tiến trình `airflow webserver` nhận SIGTERM rồi tự đóng gunicorn theo thứ tự. Mặc định dumb-init gửi SIGTERM cho cả nhóm, worker gunicorn chết trước master, sinh `[ERROR] Worker (pid:N) was sent SIGTERM!`. Rollback: xoá dòng `entrypoint`.

### `airflow-scheduler`

- **`mem_limit: 3g`:** Spark chạy `deploy-mode client`, driver nằm trong container này.
- **`stop_grace_period: 30s`:** cho LocalExecutor kịp đóng. Rollback: xoá dòng.
- **`depends_on`:** job Spark cần `iceberg-rest` và `spark-master` sẵn sàng.
- **`entrypoint: dumb-init --single-child`:** mặc định (`DUMB_INIT_SETSID=1`) dumb-init gửi SIGTERM cho cả nhóm tiến trình. Tiến trình Manager giữ hàng đợi của LocalExecutor chết cùng lúc với scheduler, khi dừng có `ERROR - Exception when executing Executor.end` kèm `BrokenPipeError`. Với `--single-child`, chỉ scheduler nhận SIGTERM rồi tự đóng executor và các tiến trình con đúng thứ tự. Vẫn chỉ nên dừng khi không có DAG đang chạy (`van-hanh-platform.md` mục 5). Rollback: xoá dòng `entrypoint`.

### `airflow-log-cleanup`

- Dọn log task Airflow cũ hơn 30 ngày (Airflow không tự dọn). **Chạy 1 lần rồi thoát**, không tốn RAM:
  - tự động mỗi lần `docker compose up -d`;
  - bằng tay: `docker compose run --rm airflow-log-cleanup`.
- Dùng lại image Airflow: có sẵn `find` và chạy cùng user 50000 với file log.
- Chỉ gắn thư mục log của Airflow; log kiểm thử của DataOps không nằm trong container này.
- `restart: "no"` (chạy xong là dừng), `network_mode: none` (không cần mạng), `depends_on: airflow-init` (để image Airflow đã được build).
- Rollback: xoá service. Log không bị ảnh hưởng.

### `superset-init`

- Chạy 1 lần: `superset db upgrade`, tạo admin, `superset init`, rồi `dang_ky_trino.py` tạo kết nối `Trino - Iceberg` (mục 9).
- **`volumes`** ghi lại mount `./infrastructure/superset` của `x-superset-common` vì khai báo `volumes` ở service sẽ thay cả danh sách chung, cộng thêm `.auth/public` (chỉ CA công khai) ở `/trino-ca`.
- Volume `superset_home` đã bỏ ngày 09/12/2026: bên trong chỉ có cache pip; mọi dữ liệu Superset nằm trong Postgres. Máy đã chạy bản cũ có thể xoá volume thừa: `docker volume rm <project>_superset_home <project>_airflow_ivy`.
- **`TRINO_SUPERSET_PASSWORD`:** mật khẩu `superset_service`, lưu vào Secure extra của kết nối (Superset mã hoá bằng `SUPERSET_SECRET_KEY`).
- **Chỉ tạo admin khi chưa có** (giống `airflow-init`): gọi lại `create-admin` sẽ in `Error! User already exists` mỗi lần `up`. Rollback: gọi `create-admin` kèm `|| true` như cũ.

### `superset`

- **`stop_grace_period: 30s`:** cho gunicorn kịp đóng worker. Rollback: xoá dòng.

### `redis`

- **Image Valkey** (`valkey/valkey:8.1.9-alpine`): bản fork giấy phép BSD-3 của Redis 7.2, tương thích giao thức `redis://`. Là broker Celery cho Superset Alerts & Reports.
- Giữ tên service `redis` để `superset_config.py` không phải đổi host.
- **Mật khẩu ghi vào file cấu hình trong `/tmp` (quyền 600)**, không đưa lên dòng lệnh, nên không lộ qua `ps`.
- Rollback: image `redis:7-alpine`, bỏ `command`/`user`.

### `superset-worker`, `superset-beat`

- Celery worker và beat cho Alerts & Reports (Luồng 3 trong `luong-superset-chi-tiet.md`).
- **`superset-worker` `stop_grace_period: 30s`:** cho Celery tắt êm (warm shutdown). Rollback: xoá dòng.
- **Ghi đè healthcheck của image:** healthcheck gốc gọi webserver `:8088`, mà container Celery không có, nên luôn `unhealthy`. Worker: `celery inspect ping`. Beat không mở cổng nào, nên kiểm tiến trình trong pidfile còn sống.

### `mailpit`

- SMTP và Web UI xem email báo cáo, cảnh báo local. Web UI: http://localhost:8025. SMTP nội bộ: `mailpit:1025`.
- **Mạng:** `lakehouse_net` (Airflow gửi mail) và `bi_net` (Superset gửi mail).
- **`MP_ALLOWED_HOSTS: localhost:8025`:** chỉ nhận Host header `localhost`, chặn DNS rebinding và bỏ cảnh báo `listening ... without --ui-auth-file or --allowed-hosts`. Host lạ bị trả 403. SMTP 1025 không bị ảnh hưởng. Rollback: xoá biến.
- **`MP_SMTP_AUTH_ACCEPT_ANY`, `MP_SMTP_AUTH_ALLOW_INSECURE`:** nhận lệnh AUTH với mọi tài khoản (kể cả không xác thực, Superset vẫn gửi như cũ), để Airflow dùng connection `smtp_default` thay cho `[smtp]` đã lỗi thời. Mức bảo mật không đổi: trước đây SMTP cũng không xác thực, cổng 1025 chỉ bind `127.0.0.1` và mạng nội bộ. `ALLOW_INSECURE` cho phép AUTH PLAIN khi không có TLS (mạng nội bộ). Rollback: xoá 2 biến và `AIRFLOW_CONN_SMTP_DEFAULT`.

---

## 2. `docker-compose.test.yml`

**Stack thử cô lập**, chỉ để kiểm thử, không dùng cho stack chính. File này đè lên `docker-compose.yml` để dựng một bản sao tách biệt:
- `name: lakehouse_test`: tên project cố định, nên kể cả quên `-p`, volume và network vẫn mang tiền tố `lakehouse_test_` và không đụng dữ liệu stack chính. Biến `COMPOSE_PROJECT_NAME` trong `.env` của worktree cũng phải là `lakehouse_test`.
- Tên container có tiền tố `t-`, không trùng stack chính.
- Cổng host cộng thêm 10000 (`ports: !override`), không tranh cổng.
- `oracle-db` mount thêm `infrastructure/testdata/sinh-ra/oracle-init` vào `/container-entrypoint-initdb.d`. Image gvenzl chạy các file `*.sql` ở đây **một lần**, khi volume Oracle còn trống, để nạp **dữ liệu giả**.

Luôn chạy trong **một thư mục riêng** (git worktree), để các bind mount (`./backups`, `./infrastructure/airflow/logs`, `./infrastructure/trino/.auth`, `./data`) cũng tách khỏi stack chính. Hướng dẫn đầy đủ: `stack-thu.md`.

```powershell
docker compose -f docker-compose.yml -f docker-compose.test.yml up -d --build
docker compose -f docker-compose.yml -f docker-compose.test.yml down -v   # xoá sạch stack thử
```

Máy 12 GB (WSL 8 GB) không đủ RAM chạy song song 2 stack: dừng stack chính trước bằng `docker compose stop` (dữ liệu vẫn giữ). Rollback: xoá file này; stack chính không phụ thuộc nó.

---

## 3. `.env.example`

Copy thành `.env` rồi điền giá trị thật. `.env` không được commit. Mọi giá trị `change-me` phải đổi.

| Biến | Ý nghĩa | Ràng buộc |
|---|---|---|
| `COMPOSE_PROJECT_NAME` | Tiền tố tên volume, network | Stack thử phải là `lakehouse_test` |
| `ORACLE_PASSWORD` | Mật khẩu SYS/SYSTEM của Oracle | Đổi trên volume đã có: phải `ALTER USER` |
| `ORACLE_APP_USER`, `ORACLE_APP_USER_PASSWORD` | User sở hữu schema nguồn; Spark và Trino đọc bằng user này | |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | Tài khoản quản trị MinIO (console, `minio-init`) | |
| `MINIO_APP_ACCESS_KEY`, `MINIO_APP_SECRET_KEY` | User ứng dụng (Spark, Trino, REST catalog), chỉ có quyền trên bucket của `MINIO_APP_BUCKETS`; `minio-init` tự tạo | Secret key tối thiểu 8 ký tự |
| `MINIO_APP_BUCKETS` | Bucket user ứng dụng được đọc/ghi, cách nhau dấu phẩy | Phải gồm bucket của `CATALOG_WAREHOUSE` |
| `POSTGRES_USER`, `POSTGRES_PASSWORD` | Tài khoản quản trị Postgres | |
| `POSTGRES_HOST_PORT` | Cổng Postgres trên máy | Mặc định `5433`, để không đụng PostgreSQL cài sẵn trên Windows (5432) |
| `AIRFLOW_DB_PASSWORD` | Mật khẩu user DB `airflow` | Được phép có ký tự đặc biệt (`render_db_conn.py` mã hoá) |
| `SUPERSET_DB_PASSWORD` | Mật khẩu user DB `superset` | **Không** chứa `@ : / ? #`: Superset/Alembic tự ghép lại URI ở nhiều chỗ |
| `ICEBERG_CATALOG_DB_PASSWORD` | Mật khẩu user DB `iceberg` (catalog) | |
| `BACKUP_RETENTION_DAYS`, `BACKUP_INTERVAL_SECONDS` | `pg-backup`: giữ bao nhiêu ngày, bao lâu sao lưu một lần | Mặc định 14 ngày, 86400 giây |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | Tài khoản admin web Airflow | |
| `AIRFLOW__WEBSERVER__SECRET_KEY` | Khoá ký session web Airflow | |
| `AIRFLOW_ALERT_EMAIL_TO` | Hộp thư nhận email DAG thành công/thất bại | Mặc định gửi vào Mailpit (http://localhost:8025) |
| `AIRFLOW__CORE__FERNET_KEY` | **Bắt buộc.** Khoá mã hoá mật khẩu Connection/Variable trong DB Airflow; để trống thì `docker compose` báo lỗi | DB cũ đã có dữ liệu mã hoá: giữ đúng khoá cũ |
| `TRINO_HOCVIEN_PASSWORD` | Mật khẩu tài khoản Trino `hocvien` (người dùng tự gõ SQL) | Chỉ dùng ở lần `up` đầu; đổi sau đó: `docs/xac-thuc-trino.md` mục 7 |
| `TRINO_SUPERSET_PASSWORD` | Mật khẩu `superset_service`; `superset-init` ghi vào kết nối `Trino - Iceberg` | Như trên |
| `TRINO_AIRFLOW_PASSWORD` | Mật khẩu `airflow_service`; cấp cho DAG/script qua Connection `trino_default` | Như trên. **Không** chứa `"` hoặc `\` (nằm trong JSON) |
| `REDIS_PASSWORD` | Mật khẩu broker Celery (service `redis` = Valkey) | **Không** chứa `"` hoặc `\` (nằm trong file cấu hình Valkey) |
| `SUPERSET_ADMIN_USER`, `SUPERSET_ADMIN_PASSWORD` | Tài khoản admin Superset | |
| `SUPERSET_SECRET_KEY` | Khoá ký session Superset | |

**Giá trị lab sẵn trong `.env.example`:** mọi mật khẩu và Fernet key đều có sẵn để clone về là chạy được. Chúng công khai trên Git nên chỉ dùng cho lab (mọi cổng chỉ mở trên `127.0.0.1`). Dùng ở nơi khác thì đổi hết **trước lần `up` đầu**. Stack thử (`stack_thu.ps1`) tự thay mọi mật khẩu và khoá bằng giá trị ngẫu nhiên.

**Sinh `AIRFLOW__CORE__FERNET_KEY` mới:**

```bash
python -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

Đổi khoá: đặt `moi,cu` rồi chạy `airflow rotate-fernet-key`.

**Gửi email cảnh báo qua Gmail (tuỳ chọn).** Không có trong `.env.example`. Thêm vào `.env` khi cần, và lưu app password trong Airflow Connection `airflow_alerts_gmail`:

```
AIRFLOW_ALERT_SMTP_CONN_ID=airflow_alerts_gmail
AIRFLOW_ALERT_SMTP_HOST=smtp.gmail.com
AIRFLOW_ALERT_SMTP_PORT=587
AIRFLOW_ALERT_SMTP_SSL=False
AIRFLOW_ALERT_SMTP_STARTTLS=True
AIRFLOW_ALERT_SMTP_FROM=your-address@gmail.com
```

---

## 4. `.gitignore`

| Mẫu | Vì sao không commit |
|---|---|
| `.env`, `infrastructure/trino/.auth/` | Chứa mật khẩu, khoá, chứng chỉ thật |
| `infrastructure/airflow/logs/*` (trừ `.gitkeep`) | Log runtime của Airflow, không phải code |
| `data/*` | CSV nguồn của từng máy |
| `infrastructure/testdata/sinh-ra/` | Dữ liệu **giả** do `sinh_du_lieu_thu.py` sinh, chỉ cho stack thử |
| `backups/` | Bản sao lưu Postgres: có dữ liệu và hash mật khẩu |
| `__pycache__/`, `*.pyc`, `.DS_Store`, `Thumbs.db`, `.vscode/`, `.idea/`, `.claude` | File sinh tự động của Python, hệ điều hành, editor |
| `tests/dataops_task2/sql/`, `src/monitoring/`, `dashboard.md` | Của DataOps (xem `ban-giao/don-repo-2026-12-09.md`) |
| `docs/platform/Tài liệu.md` | Bản nháp đề cương báo cáo, làm riêng và nộp bằng docx |

---

## 5. Dockerfile

### `infrastructure/airflow/Dockerfile`

- **OpenJDK 17:** cần JVM để `spark-submit` chạy từ container Airflow (`deploy-mode client`). Java 17 khớp Spark 3.5.5 trên `spark-master`/`spark-worker`.
- **Jar Iceberg, AWS bundle, Oracle JDBC tải sẵn lúc build** vào `/opt/spark-jars`, không tải từ Maven lúc `spark-submit`. Job vẫn chạy khi mất Internet hoặc Maven lỗi. `spark-defaults.conf` nạp qua `spark.jars`; driver (container này) tự gửi jar cho executor.
- **Kiểm SHA-256** để phát hiện file hỏng hoặc bị thay. Đổi phiên bản: sửa URL và SHA-256 (tính lại từ file đã tải, đối chiếu `.sha1` trên repo1.maven.org), sửa cả `spark.jars`.
- **Pin `apache-airflow==2.9.3`** để pip không tự nâng major version khi resolve provider. Gói `trino`: client cho DAG/script đọc Trino.

### `infrastructure/spark/Dockerfile`

- **Base `apache/spark:3.5.5-scala2.12-java17-python3-ubuntu`:** cùng Spark 3.5.5 với `pyspark==3.5.5` của driver, cùng Java 17. Bản cũ `apache/spark:3.5.5` chạy Ubuntu 20.04 và Java 11. Rollback: `docker compose build --build-arg SPARK_IMAGE=apache/spark:3.5.5 spark-master spark-worker`.
- **Cài Python 3.12:** image gốc có Python 3.10, còn driver (Airflow) dùng 3.12. PySpark bắt buộc driver và executor khớp phiên bản Python. Build từ source python.org, không dùng PPA (từng cài nhầm gói khi PPA không có `python3.12`).
- **`PYTHON_SHA256`:** lấy từ file đã kiểm chữ ký GPG của release manager Python 3.12 (Thomas Wouters, fingerprint `7169 605F 62C7 5135 6D05 4A26 A821 E680 E5FA 6305`) ngày 05/12/2026. Đổi phiên bản: tải `.tgz` và `.tgz.asc`, chạy `gpg --verify`, rồi cập nhật cả `PYTHON_VERSION` lẫn `PYTHON_SHA256`.

### `infrastructure/superset/Dockerfile`

- **Driver Trino `trino==0.340.0`, `sqlalchemy-trino==0.5.0`:** pin đúng phiên bản đang chạy ổn định (12/2026) để mỗi lần build ra cùng một image. Trước đây không pin nên pip tự lấy bản mới nhất.
- **`google-auth==2.45.0`:** gói `shillelagh` có sẵn trong image đăng ký dialect `gsheets` nhưng thiếu phụ thuộc này, nên mỗi lần Superset liệt kê driver (trang Database, SQL Lab) đều in `Unable to load SQLAlchemy dialect ...: No module named 'google'`. Bản 2.45.0 là bản mới nhất chưa in `FutureWarning "Python 3.9 past its end of life"` (2.47+ có). Loại kết nối Google Sheets vẫn bị chặn trong `superset_config.py`. Rollback: bỏ `google-auth==2.45.0`, build lại.
- **`sed ... exec gunicorn`:** `run-server.sh` của image gọi gunicorn không có `exec`, nên PID 1 là bash, bỏ qua SIGTERM, mỗi lần dừng bị SIGKILL (exit 137, request đang xử lý bị cắt). Thêm `exec` để gunicorn là PID 1 và tắt êm. Lệnh `grep` sau đó làm build báo lỗi nếu image đổi script. Rollback: xoá lệnh `RUN` này.

---

## 6. `spark-defaults.conf`

Spark nạp file này qua `SPARK_CONF_DIR`; code không đặt cấu hình Spark.

- **Không khai báo khoá MinIO ở đây.** AWS SDK tự đọc `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` từ khối `x-s3-env` của container Airflow (driver) và `spark-worker` (executor).
- **Warehouse** do `iceberg-rest` quyết định (`CATALOG_WAREHOUSE`), client không khai báo lại.
- **`spark.sql.iceberg.vectorization.enabled=false`:** bắt buộc giữ. Bộ đọc vectorized làm hỏng cột chuỗi hoặc làm JVM crash (`tests/testkit.py` cũng đặt như vậy).
- **`spark.sql.debug.maxToStringFields=200`:** bảng Silver/Gold có khoảng 30–40 cột. Mặc định 25 làm Spark cắt chuỗi mô tả plan và in `WARN SparkStringUtils: Truncated the string representation of a plan` ở mọi job. Chỉ ảnh hưởng chuỗi trong log/Spark UI, không ảnh hưởng kết quả. Rollback: xoá dòng.
- **`spark.driver.memory=1g`:** driver chạy trong `airflow-scheduler` (`mem_limit 3g`); giữ 1g để không làm scheduler hết bộ nhớ.
- **`spark.pyspark.python=/usr/local/bin/python3.12`:** driver và executor phải cùng Python 3.12; khoá này áp dụng cho cả hai.
- **`spark.jars`:** Iceberg dùng S3FileIO (AWS SDK v2 trong `iceberg-aws-bundle`), không cần `hadoop-aws` / `aws-java-sdk-bundle` (s3a). Jar có sẵn trong image Airflow (`/opt/spark-jars`); driver tự phân phối cho executor. Rollback (tải từ Maven như cũ), thay dòng `spark.jars` bằng:

```
spark.jars.packages=org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.apache.iceberg:iceberg-aws-bundle:1.6.1,com.oracle.database.jdbc:ojdbc11:23.4.0.24.05
spark.jars.ivy=/opt/airflow/.ivy2
```

Cách cũ này cần thêm lại cache Ivy (đã bỏ ngày 09/12/2026 vì không còn dùng): dòng `RUN mkdir -p /opt/airflow/.ivy2` cuối Airflow Dockerfile (để thư mục thuộc user `airflow`), và named volume `airflow_ivy` mount vào `/opt/airflow/.ivy2` trong `x-airflow-common`.

---

## 7. Trino

### `etc/config.properties`

- **HTTP 8080** chỉ dùng nội bộ: discovery cục bộ và healthcheck của image.
- **HTTPS 8443 + `PASSWORD`:** client kết nối qua HTTPS và xác thực bằng mật khẩu. `allow-insecure-over-http=false` chặn đăng nhập qua HTTP.
- **`internal-communication.shared-secret`:** đọc từ biến môi trường; `entrypoint` của service `trino` nạp biến này từ `.auth/files/shared_secret` (do `init-auth.sh` sinh).
- **`query.max-memory=640MB`:** bộ nhớ cho một câu truy vấn. Heap Java 1 GB, Trino giữ khoảng 30% heap cho việc khác. Dữ liệu lab: `fact_sales` khoảng 550 nghìn dòng, các câu GROUP BY/JOIN cần dưới 200 MB.

### `etc/jvm.config`

- **`-XX:+EnableDynamicAgentLoading`:** giống `jvm.config` mặc định của image `trinodb/trino:455`. Cho JOL nạp agent lúc chạy để ước lượng bộ nhớ. Thiếu cờ này, JDK in 4 dòng `WARNING: A Java agent has been loaded dynamically...`. Rollback: xoá dòng.

### `etc/access-control.properties`

- Phân quyền theo file (`rules.json`, file-based system access control). Đọc lại `rules.json` mỗi 60 giây, sửa quyền không cần restart.
- `rules.json`: tài khoản dịch vụ (`superset_service`, `airflow_service`) chỉ đọc `iceberg` và bị chặn `oracle`. Người dùng khác (ví dụ `hocvien`) chỉ đọc `oracle`, toàn quyền `iceberg`. Catalog `system` chỉ đọc.
- Rollback: xoá file và restart `trino` để về mặc định `allow-all`.

### `etc/catalog/iceberg.properties`, `etc/catalog/oracle.properties`

- Khoá đọc từ biến môi trường của container `trino` (`${ENV:...}`), do `docker-compose.yml` truyền từ `.env` (khối `x-s3-env` và `ORACLE_APP_USER*`). Không có mật khẩu trong file.

### `init-auth.sh`

Chạy trong service `trino-auth-init` mỗi lần `up`. Tạo file xác thực trong `infrastructure/trino/.auth/` (không commit). Mỗi phần chỉ làm khi chưa có, nên chạy lại nhiều lần vẫn an toàn.
- Sinh `files/shared_secret` (khoá nội bộ của Trino). `trino.env` của bản cũ không còn được dùng.
- Sinh CA và chứng chỉ server (`localhost`, `trino`) khi chưa có `files/tls/trino.pem`. Ký xong thì xoá khoá ký CA và các file trung gian, chỉ giữ `ca.crt` và `trino.pem`.
- Chép **chỉ chứng chỉ CA công khai** sang `.auth/public/` cho container khác (Airflow, Superset) dùng. `umask 077` ở đầu script làm thư mục mới thành 700, khiến Airflow (uid 50000) không đọc được CA. Vì vậy `public/` được mở 755 (chỉ chứa CA công khai); khoá riêng vẫn ở `files/` (700).
- Tạo 3 tài khoản trong `password.db` bằng `htpasswd -i` (đọc mật khẩu từ stdin, không lộ trên dòng lệnh). Tài khoản đã có thì **giữ hash cũ**, bỏ qua.
- `chown -R 1000:1000 files`: trả quyền cho user `trino`.

---

## 8. Script `.sh`

### `infrastructure/backup/pg_backup.sh` (container `pg-backup`)

Postgres giữ 3 thứ quan trọng:
- **Catalog Iceberg:** "mục lục" chỉ tới mọi bảng trên MinIO. Mất DB này là không tìm lại được bảng nào.
- **`airflow`:** lịch sử chạy pipeline, Connection, Variable.
- **`superset`:** kết nối, câu SQL đã lưu, cảnh báo.

Vòng lặp mỗi ngày:
1. Tạo thư mục tạm `/backups/<giờ UTC>.partial`.
2. Dump từng database (file `.dump`) và danh sách user/role (`globals.sql`).
3. Xong hết mới đổi tên bỏ đuôi `.partial`. Thư mục nào không có `.partial` chắc chắn là bản đầy đủ.
4. Xoá bản cũ hơn `RETENTION_DAYS` ngày, và bản dở dang `.partial` quá 60 phút.

Chi tiết:
- `/backups` gắn ra `./backups/postgres` trên máy thật, nên vẫn còn khi chạy `docker compose down -v`. Khôi phục: `van-hanh-platform.md` mục 5.
- `set -u`: gặp biến chưa khai báo thì dừng ngay (tránh gõ sai tên biến). `umask 077`: file sao lưu có dữ liệu và hash mật khẩu, chỉ chủ file được đọc.
- `BACKUP_DATABASES` trống thì lấy mọi database trừ `postgres` và template. Tên DB catalog có thể khác giữa các máy (`iceberg_catalog_lakehouse` hoặc `iceberg_catalog`), lấy tất cả thì không sót.
- Lỗi thì thử lại sau 5 phút (`RETRY_SECONDS=300`) thay vì chờ cả ngày. Ví dụ khi Docker khởi động lại, container này có thể chạy trước khi Postgres sẵn sàng.
- Thành công thì `touch /backups/.last_success`; healthcheck báo `unhealthy` nếu file này quá 36 giờ chưa được cập nhật.
- **`trap ... INT TERM`:** script chạy ở PID 1, không có `trap` thì bỏ qua tín hiệu và bị SIGKILL. `sleep ... & wait $!` để tín hiệu ngắt được ngay cả lúc đang chờ. Đang `pg_dump` thì `sh` đợi lệnh xong mới chạy `trap`, nên bản sao lưu không bị cắt giữa chừng (`stop_grace_period 30s`).

### `infrastructure/airflow-log-cleanup/clean_logs.sh` (container `airflow-log-cleanup`)

Mỗi lần task Airflow chạy, nó ghi một file `./infrastructure/airflow/logs/dag_id=.../run_id=.../task_id=.../attempt=N.log`. Airflow không tự xoá, dùng lâu sẽ đầy đĩa. Script làm 3 việc:
1. Xoá file log cũ hơn `AIRFLOW_LOG_RETENTION_DAYS` ngày (mặc định 30).
2. Xoá thư mục đã trống (không xoá chính `/logs`).
3. In dung lượng log còn lại.

An toàn: container chỉ thấy thư mục log của Airflow (gắn vào `/logs`). Log kiểm thử của DataOps (`tests/dataops_task1/logs`) không được gắn vào, nên không thể bị xoá nhầm.

### `infrastructure/minio/init-minio.sh` (container `minio-init`)

Chạy mỗi lần `docker compose up`, bằng root key:
1. Với mỗi bucket trong `MINIO_APP_BUCKETS`: tạo bucket, bật **versioning** và luật ILM giữ bản cũ (noncurrent) 7 ngày, dọn delete marker hết hạn. Versioning giúp khôi phục file Iceberg bị xoá hoặc ghi đè nhầm (ví dụ xoá nhầm bảng, hay khôi phục catalog từ `pg_dump` cũ).
2. Tạo user ứng dụng `MINIO_APP_ACCESS_KEY` với policy `lakehouse-rw`: chỉ đọc/ghi/xoá object và multipart upload trong các bucket trên (quyền tối thiểu cho S3FileIO và Trino native S3). Không tạo/xoá bucket, không quản trị IAM.

Chi tiết:
- **Idempotent:** chạy lại chỉ cập nhật lại cùng cấu hình, mật khẩu, danh sách bucket.
- **Hàm `retry`:** entrypoint Bitnami bật MinIO tạm để tạo bucket, tắt, rồi mới khởi động thật; healthcheck có thể báo healthy trong pha tạm. Vì vậy mỗi lệnh được thử lại tối đa 20 lần × 3 giây. Lỗi của các lần thử chưa cuối (ví dụ `connection refused`) là dự kiến, nên được giữ vào file và chỉ in ra khi hết 20 lần. Không in `$*` vì lệnh `alias set` chứa mật khẩu root; chỉ in tên lệnh.
- Rollback: đặt lại `x-s3-env` về `MINIO_ROOT_*`; `mc admin user remove local <key>`; `mc version suspend local/<bucket>` và `mc ilm rule rm --all --force local/<bucket>`.

### `infrastructure/postgres/init/01-init-databases.sh`

Chạy một lần khi volume Postgres còn trống. Tạo user và database (nếu chưa có):

| Database | User | Mật khẩu |
|---|---|---|
| `airflow` | `airflow` | `AIRFLOW_DB_PASSWORD` |
| `superset` | `superset` | `SUPERSET_DB_PASSWORD` |
| `iceberg_catalog_lakehouse` | `iceberg` | `ICEBERG_CATALOG_DB_PASSWORD` |

---

## 9. Python cấu hình

### `infrastructure/superset/superset_config.py`

- **`SQLALCHEMY_DATABASE_URI`:** `SUPERSET_DB_PASSWORD` không được chứa `@ : / ? #`, vì Superset/Alembic tự ghép lại URI (README mục 2).
- **`_REDIS_AUTH`, `ReportsCeleryConfig`:** broker Celery (service `redis`, image Valkey) bắt buộc mật khẩu `REDIS_PASSWORD`. Dùng `quote()` để mật khẩu có ký tự đặc biệt vẫn ghép URL đúng. Thiếu biến thì kết nối không mật khẩu như trước. Celery dùng DB 0 (broker) và 1 (kết quả).
- **`RATELIMIT_STORAGE_URI`:** bộ đếm giới hạn tần suất đăng nhập (flask-limiter) lưu trên Valkey DB 2 thay vì RAM từng tiến trình. Hết cảnh báo `Using the in-memory storage for tracking rate limits`, các worker dùng chung một bộ đếm. Rollback: xoá dòng.
- **`DBS_AVAILABLE_DENYLIST`:** không cho tạo kết nối Google Sheets (kết nối ra Internet, dự án không dùng). Driver `gsheets` vẫn nạp được (nhờ `google-auth` trong Dockerfile) để Superset không cảnh báo khi liệt kê driver. Rollback: xoá dòng.
- **`SMTP_*`:** gửi mail qua Mailpit nội bộ.

### `infrastructure/superset/dang_ky_trino.py`

Chạy ở cuối `superset-init`. Mở app Superset, nếu chưa có kết nối tên `Trino - Iceberg` thì tạo: URI `trino://superset_service@trino:8443/iceberg`, CA lấy từ `/trino-ca/ca.crt`, mật khẩu `TRINO_SUPERSET_PASSWORD` đặt trong `encrypted_extra` (Superset tự mã hoá), bật Expose in SQL Lab. Đã có thì bỏ qua. Thay cho script cũ `infrastructure/scripts/dang_ky_trino_superset.py` (chạy trên máy host). Rollback: xoá dòng `python /app/pythonpath/dang_ky_trino.py` trong `superset-init` rồi tạo kết nối bằng tay trên giao diện.

### `infrastructure/airflow/config/render_db_conn.py`

In chuỗi kết nối DB cho Airflow (`AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD`). Dùng `quote_plus` để mật khẩu chứa ký tự đặc biệt của URL (`@ : / ...`) không làm vỡ URI. Vì vậy `AIRFLOW_DB_PASSWORD` không bị giới hạn ký tự như `SUPERSET_DB_PASSWORD`.

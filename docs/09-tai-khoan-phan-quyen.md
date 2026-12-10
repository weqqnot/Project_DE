# 09. Tài khoản và phân quyền

Tài liệu chỉ ghi **tên tài khoản và tên biến**, không ghi mật khẩu. Mật khẩu nằm trong `.env` ([02-cau-hinh-env.md](02-cau-hinh-env.md)) hoặc trong `infrastructure/trino/.auth/files/password.db` (bcrypt).

---

## 1. Tổng quan

| Hệ thống | Tài khoản | Ai dùng | Quyền | Mật khẩu ở |
|---|---|---|---|---|
| Airflow http://localhost:8083 | `AIRFLOW_ADMIN_USER` | Người vận hành | Role `Admin` | `AIRFLOW_ADMIN_PASSWORD` |
| Superset http://localhost:8088 | `SUPERSET_ADMIN_USER` | Người vận hành, người dùng SQL Lab | Admin | `SUPERSET_ADMIN_PASSWORD` |
| Trino https://localhost:8082 | `hocvien` | Người gõ SQL trực tiếp (CLI, trình duyệt) | Toàn quyền `iceberg`; chỉ đọc `oracle`, `system` | `password.db` |
| Trino (nội bộ `trino:8443`) | `superset_service` | Kết nối `Trino - Iceberg` của Superset | Chỉ đọc `iceberg`, `system`; không thấy `oracle` | `password.db`; bản sao `TRINO_SUPERSET_PASSWORD` |
| Trino (nội bộ) | `airflow_service` | Airflow Connection `trino_default` | Như `superset_service` | `password.db`; bản sao `TRINO_AIRFLOW_PASSWORD` |
| MinIO http://localhost:9001 | `MINIO_ROOT_USER` | Quản trị, `minio-init` | Toàn quyền MinIO | `MINIO_ROOT_PASSWORD` |
| MinIO (API 9000) | `MINIO_APP_ACCESS_KEY` (`lakehouse-app`) | Spark, Trino, Iceberg REST | Policy `lakehouse-rw`: đọc/ghi/xoá file trong bucket `MINIO_APP_BUCKETS`; không quản trị, không tạo/xoá bucket | `MINIO_APP_SECRET_KEY` |
| Oracle `localhost:1521/XEPDB1` | `SYS`, `SYSTEM`, `PDBADMIN` | Quản trị | DBA | `ORACLE_PASSWORD` |
| Oracle | `ORACLE_APP_USER` (`LAKEHOUSE`) | Spark (đọc Bronze), Trino catalog `oracle` | Chủ schema nguồn (`CONNECT`, `RESOURCE`) | `ORACLE_APP_USER_PASSWORD` |
| PostgreSQL `localhost:5432` | `POSTGRES_USER` | Quản trị, `pg-backup` | Superuser | `POSTGRES_PASSWORD` |
| PostgreSQL (nội bộ) | `airflow`, `superset`, `iceberg` | Airflow, Superset, Iceberg REST | Chủ DB `airflow`, `superset`, `iceberg_catalog_lakehouse` tương ứng | `AIRFLOW_DB_PASSWORD`, `SUPERSET_DB_PASSWORD`, `ICEBERG_CATALOG_DB_PASSWORD` |
| Valkey (nội bộ) | — | `superset-worker`, `superset-beat` | Mật khẩu chung (`requirepass`) | `REDIS_PASSWORD` |

Mọi cổng chỉ mở trên `127.0.0.1`: máy khác trong mạng không truy cập được.

---

## 2. Ai ghi vào lakehouse bằng tài khoản gì

```
Spark job ──(lakehouse-app)──► MinIO bucket lakehouse        file Parquet + metadata
          └─(REST)──► iceberg-rest ──(role iceberg)──► Postgres   danh mục bảng
Trino ────(lakehouse-app)──► MinIO;  ──► iceberg-rest           đọc (và ghi nếu user được phép)
Superset ─(superset_service)──► Trino                            chỉ đọc
```

- Mọi lần ghi bảng của pipeline đi qua Spark, dùng tài khoản MinIO ứng dụng (`AWS_ACCESS_KEY_ID` = `MINIO_APP_ACCESS_KEY` trong compose), không dùng root.
- Người dùng Superset **không ghi được** vào lakehouse, kể cả khi là admin Superset, vì Trino chỉ cho `superset_service` đọc.

---

## 3. PostgreSQL và Oracle

- Mỗi ứng dụng một role riêng, chỉ là chủ DB của mình (`infrastructure/postgres/init/01-init-databases.sh`). Script này chỉ chạy khi volume `postgres_data` còn trống.
- Oracle: schema nguồn do image tạo theo `ORACLE_APP_USER`. Pipeline chỉ **đọc** Oracle, nhưng hiện dùng chính tài khoản chủ schema (xem [mục 6](#6-rủi-ro-đã-biết-và-đề-xuất)).

---

## 4. Trino

**Xác thực:** Trino chỉ nhận HTTPS (cổng nội bộ 8443, ra máy 8082) với tên + mật khẩu. Mật khẩu lưu dạng bcrypt trong `infrastructure/trino/.auth/files/password.db`; chứng chỉ ở `.auth/files/tls/`. Cả thư mục `.auth/` bị Git bỏ qua. Tạo lần đầu: [01-cai-dat.md bước 5](01-cai-dat.md#bước-5-tạo-chứng-chỉ-và-tài-khoản-trino).

**Phân quyền** theo catalog, file `infrastructure/trino/etc/rules.json` (luật đầu tiên khớp được áp dụng):

| Người dùng | `iceberg` | `oracle` | `system` |
|---|---|---|---|
| `superset_service`, `airflow_service` | chỉ đọc | không thấy | chỉ đọc |
| Mọi người khác (`hocvien`) | toàn quyền | chỉ đọc | chỉ đọc |

`access-control.properties` trỏ tới `rules.json`. Xoá file này thì Trino quay về cho phép tất cả: không xoá.

**Kiểm tra quyền đang có:**

```powershell
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "SHOW CATALOGS"
```

**Đúng khi thấy:** `hocvien` thấy `iceberg`, `oracle`, `system`. Trong SQL Lab (`superset_service`), `SHOW CATALOGS` chỉ thấy `iceberg`, `system`.

### Thêm người dùng Trino

```powershell
$authFolder = (Resolve-Path 'infrastructure/trino/.auth').Path
$authMount = "type=bind,source=$authFolder,target=/work"
docker run --rm -it --user 1000:1000 --mount $authMount --entrypoint htpasswd httpd:2.4.71 -B -C 10 /work/files/password.db <tên mới>
```

Người dùng mới có quyền như `hocvien` (luật "mọi người khác"). Muốn chỉ cho đọc: thêm tên vào luật đầu tiên trong `rules.json` (`"user": "superset_service|airflow_service|<tên mới>"`), rồi `docker compose restart trino`.

---

## 5. Superset

- Hiện chỉ có tài khoản admin. Superset dùng làm cửa truy vấn (SQL Lab) và chạy cảnh báo chất lượng dữ liệu, không làm dashboard.
- Thêm người dùng: **Settings → List Users → +**. Người chỉ cần gõ SQL: role `Gamma` + `sql_lab`, và quyền `database access on [Trino - Iceberg]`.
- Dù role Superset là gì, dữ liệu vẫn chỉ đọc được qua `superset_service`.

---

## Đổi mật khẩu

| Tài khoản | Cách đổi |
|---|---|
| Trino `hocvien`, `superset_service`, `airflow_service` | Lệnh `htpasswd` bên dưới. Trino đọc lại file sau khoảng 5 giây, không cần khởi động lại |
| Airflow admin | Airflow → góc phải trên → **Your Profile → Reset my password**; hoặc `docker compose exec airflow-scheduler airflow users reset-password -u <tên>` (lệnh hỏi mật khẩu) |
| Superset admin | Superset → **Settings → Info → Reset my password** |
| Oracle, Postgres, MinIO, Fernet key | [02-cau-hinh-env.md mục 3](02-cau-hinh-env.md#3-đổi-mật-khẩu-sau-khi-đã-chạy) |

**Trino:**

```powershell
$authFolder = (Resolve-Path 'infrastructure/trino/.auth').Path
$authMount = "type=bind,source=$authFolder,target=/work"
docker run --rm -it --user 1000:1000 --mount $authMount --entrypoint htpasswd httpd:2.4.71 -B -C 10 /work/files/password.db hocvien
```

Thay `hocvien` bằng tên cần đổi. Lệnh hỏi mật khẩu 2 lần (không đưa mật khẩu lên dòng lệnh). **Không** thêm `-c`: tuỳ chọn này tạo lại file và xoá mọi tài khoản khác.

Sau khi đổi:
- `superset_service`: sửa `TRINO_SUPERSET_PASSWORD` trong `.env`, chạy `python infrastructure/scripts/dang_ky_trino_superset.py --env-file .env`.
- `airflow_service`: sửa `TRINO_AIRFLOW_PASSWORD` trong `.env`, chạy `docker compose up -d airflow-scheduler airflow-webserver`.

**Đúng khi thấy:** đăng nhập bằng mật khẩu mới thành công (lệnh `SHOW CATALOGS` ở mục 4); mật khẩu cũ báo `Invalid credentials`.

**Thay chứng chỉ Trino:** đổi tên thư mục `.auth/files/tls` thành tên dự phòng, chạy lại khối lệnh ở [01-cai-dat.md bước 5](01-cai-dat.md#bước-5-tạo-chứng-chỉ-và-tài-khoản-trino) (tài khoản cũ được giữ), `docker compose restart trino`, rồi chạy lại `dang_ky_trino_superset.py` để Superset nhận chứng chỉ mới.

---

## 6. Rủi ro đã biết và đề xuất

Kết quả rà soát trực tiếp trên hệ thống ngày 09/12/2026. Các mục dưới là **đề xuất, chưa làm**.

| Hiện trạng | Rủi ro | Đề xuất |
|---|---|---|
| Pipeline và Trino đọc Oracle bằng tài khoản chủ schema `LAKEHOUSE` | Lỗi code hoặc người dùng Trino có thể sửa/xoá dữ liệu nguồn (Trino đã chặn ở `rules.json`, Spark thì không) | Tạo user Oracle chỉ có `SELECT` trên 4 bảng nguồn cho Spark và Trino |
| `PDBADMIN` đang mở, có `PDB_DBA` | Thêm một tài khoản quản trị dùng chung mật khẩu `ORACLE_PASSWORD` | Khoá `PDBADMIN` nếu không dùng |
| Profile Oracle `DEFAULT` không giới hạn số lần đăng nhập sai | Dò mật khẩu không bị chặn | Đặt `FAILED_LOGIN_ATTEMPTS` |
| Spark và Trino dùng chung một tài khoản MinIO đọc/ghi | Không tách được quyền đọc và ghi | Thêm tài khoản MinIO chỉ đọc cho Trino |
| Postgres còn DB cũ `iceberg_catalog`, MinIO còn bucket cũ `warehouse` | Nhầm catalog/bucket khi cấu hình sai | Xoá khi nhóm chắc chắn không cần |
| Superset chỉ có 1 tài khoản admin dùng chung | Không biết ai chạy câu nào | Tạo tài khoản riêng cho từng người |

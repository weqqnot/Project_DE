# Bộ image đã chốt cho hạ tầng Lakehouse — 05/12/2026

> Chủ sở hữu: Data Platform. Căn cứ: yêu cầu đầu ra và tiêu chí chấm trong `docs/DataLakehouse_BigDataPlatform_Fresher.pdf`, phân tích ứng viên trong `docs/platform/danh-gia-va-lua-chon-image.md`.
> Số liệu RAM đo trên máy lab (Docker 9.6 GiB, 8 vCPU) lúc rảnh. Giới hạn đặt bằng `mem_limit` trong `docker-compose.yml`.

## 1. Nguyên tắc chọn

1. **Đúng yêu cầu đầu ra:** đề bài bắt buộc MinIO (object storage), Apache Iceberg (table format), Spark (ETL), Trino (SQL), Bronze → Silver → Gold. Công cụ mở rộng của nhóm là Superset (không dùng dashboard). Không dùng công cụ của nhóm khác (Ranger, OpenMetadata, Grafana/Prometheus, dbt).
2. **Chạy cùng nhau ổn định:** giữ đúng các cặp phiên bản đang chạy được với code DE/DO (Spark 3.5.5 ↔ `pyspark` 3.5.5 ↔ Iceberg 1.6.1; Python 3.12 ở driver và executor). Không thay đổi nào bắt DE/DO sửa code.
3. **Mã nguồn mở, miễn phí, còn được duy trì.** Nếu bắt buộc giữ image cũ thì ghi rõ lý do, cách giảm rủi ro và lộ trình thay.
4. **Bảo mật và phân quyền theo lớp:** mạng tách lớp, xác thực ở mọi cổng người dùng, tài khoản dịch vụ quyền tối thiểu, bí mật chỉ nằm trong `.env`.
5. **Tái lập được:** mọi image pin phiên bản cụ thể, không dùng `latest` hay tag trôi.

## 2. Bộ image

| # | Service | Image | Thay đổi hôm nay | Giấy phép |
|---|---|---|---|---|
| 1 | `oracle-db` | `gvenzl/oracle-xe:21.3.0-slim` | Giữ (image gốc) | Oracle Free Use (không mã nguồn mở, miễn phí) |
| 2 | `minio`, `minio-init` | `bitnamilegacy/minio:2025.4.22-debian-12-r2` | Giữ; thêm user ứng dụng quyền tối thiểu | AGPLv3 |
| 3 | `postgres`, `pg-backup` | `postgres:16.16-alpine` | Pin từ `16-alpine` | PostgreSQL License |
| 4 | `iceberg-rest` | `tabulario/iceberg-rest:1.6.0` | Giữ | Apache-2.0 |
| 5 | `spark-master`, `spark-worker` | `lakehouse-spark:3.5.5` ← `apache/spark:3.5.5-scala2.12-java17-python3-ubuntu` | Đổi biến thể Java 17 / Ubuntu 22.04; kiểm SHA-256 Python | Apache-2.0 |
| 6 | `trino` | `trinodb/trino:455` | Giữ | Apache-2.0 |
| 7 | `airflow-*` | `lakehouse-airflow:2.9.3` ← `apache/airflow:2.9.3` | Giữ | Apache-2.0 |
| 8 | `superset*` | `lakehouse-superset:3.1.0` ← `apache/superset:3.1.0` | Pin driver Trino | Apache-2.0 |
| 9 | `redis` | `valkey/valkey:8.1.9-alpine` | **Thay** `redis:7-alpine`; bật mật khẩu | BSD-3-Clause |
| 10 | `mailpit` | `axllent/mailpit:v1.34.1` | Pin từ `latest` | MIT |
| 12 | ~~`trino-proxy`~~ | ~~`nginx:1.28.3-alpine`~~ | **Đã gỡ ngày 07/12** (xem mục 3.12) | — |
| 11 | (chạy 1 lần) | `httpd:2.4.71` | Pin từ `2.4` (chỉ dùng `htpasswd`) | Apache-2.0 |

### 2.1. Ma trận tương thích (đã chạy cùng nhau)

| Cặp | Phiên bản | Ràng buộc |
|---|---|---|
| Spark cluster ↔ driver trong Airflow | Spark 3.5.5 ↔ `pyspark` 3.5.5 | Phải cùng bản Spark |
| Python driver ↔ executor | 3.12.4 ↔ 3.12.4 | PySpark bắt buộc cùng minor |
| Java driver ↔ executor | 17 ↔ 17 | Đồng nhất từ hôm nay (trước là 17 ↔ 11) |
| Iceberg client ↔ REST catalog | `iceberg-spark-runtime-3.5_2.12` 1.6.1 ↔ REST 1.6.0 | Cùng REST spec, cùng dòng 1.6 |
| Trino ↔ Iceberg | Trino 455 connector `iceberg` (REST catalog, native S3) | Đọc/ghi được bảng Spark tạo |
| Superset ↔ Trino | `trino` 0.340.0 (SQLAlchemy dialect) ↔ Trino 455 qua HTTPS 8443 | — |
| Superset Celery ↔ broker | Celery 5.2.2 ↔ Valkey 8.1.9 (giao thức Redis) | Giữ tên service `redis` |
| Airflow ↔ Trino | `trino` 0.328.0 ↔ Trino 455 (Connection `trino_default`) | — |

### 2.2. Đối chiếu tiêu chí chấm

| Tiêu chí | Điểm | Image đáp ứng |
|---|---|---|
| Kiến trúc & Data Zones | 15 | MinIO (bucket `lakehouse`, prefix theo zone), REST catalog (namespace bronze/silver/gold/quarantine/audit) |
| Deploy Docker & cấu hình | 20 | Cả 11 image: pin phiên bản, healthcheck, giới hạn RAM, 2 mạng, bí mật trong `.env` |
| Pipeline Spark / Iceberg | 15 | Spark 3.5.5 Java 17 + jar Iceberg 1.6.1 có sẵn trong image Airflow |
| Truy vấn & DQ | 10 | Trino 455: TLS, mật khẩu, phân quyền theo catalog |
| Vận hành, troubleshooting | 10 | Healthcheck mọi service, log xoay vòng, `pg-backup`, MinIO versioning |
| Tài liệu & vấn đáp | 30 | Tài liệu này + đánh giá ứng viên |

## 3. Chi tiết từng image

### 3.1. Oracle — `gvenzl/oracle-xe:21.3.0-slim` (image gốc, không tự build)

Oracle trong dự án **chỉ làm nguồn dữ liệu**: Spark đọc qua JDBC, Trino đọc qua catalog `oracle`, không ai ghi vào. Vì vậy image chỉ cần khởi động ổn định, giữ dữ liệu trong volume và cho đọc qua cổng 1521.

**Tiêu chí chọn**

1. Đề bài bắt buộc nguồn là Oracle.
2. Không bắt DE sửa code: `src/ingestion/bronze_ingestor.py:48` và `infrastructure/trino/etc/catalog/oracle.properties` dùng `oracle-db:1521/XEPDB1`.
3. Driver tương thích: Airflow/Spark dùng `ojdbc11-23.4` (`infrastructure/airflow/Dockerfile`), đọc được Oracle 19c trở lên, gồm XE 21c.
4. Vừa máy nhóm: `mem_limit` 2,5 GB.
5. Có sẵn `healthcheck.sh` và tự tạo user ứng dụng (`APP_USER`), để compose ngắn.
6. Không phải chuyển dữ liệu: volume `oracle_data` đang có dữ liệu nguồn, trên máy DE cũng vậy (phương án C).

**Các ứng viên**

| Image | Còn được vá | Giữ `XEPDB1` | Chuyển dữ liệu | Kết luận |
|---|---|---|---|---|
| **`gvenzl/oracle-xe:21.3.0-slim`** | Không (XE 21c là bản XE cuối) | Có sẵn | Không | **Chọn** |
| `gvenzl/oracle-free:23.26.4-slim` (Oracle AI Database Free) | Có | Có, nhờ `ORACLE_DATABASE=XEPDB1` (image tạo thêm PDB và tạo `APP_USER` trong đó) | Có: volume XE không mở được bằng bản 23, phải `expdp`/`impdp`, cả trên máy DE | Lộ trình sau 12/12 |
| `container-registry.oracle.com/database/free` (chính hãng) | Có | Không, chỉ có `FREEPDB1` | Có | Loại: không có `APP_USER`/`healthcheck.sh`, compose dài hơn |
| `gvenzl/oracle-free:*-faststart` | Có | Có | Có | Loại: image lớn hơn chỉ để khởi động nhanh, nguồn ít khi khởi động lại |
| `gvenzl/oracle-free:*-full` hoặc bản thường | Có | Có | Có | Loại: thêm tính năng (Java, Text…) mà nguồn dữ liệu không dùng |

**Vì sao bỏ image tự build (08/12 → 09/12/2026).** Từ 08/12 dự án từng build `lakehouse-oracle-xe:21-slim`: đặt setuid root cho `oradism`, thêm `cap_add: SYS_NICE` và script `startdb/`. Ba thứ đó **chỉ để tắt cảnh báo trong alert log** (`ORA-00800`, `ORA-00600 [OSDEP_INTERNAL]`, shared server), không làm Oracle đọc dữ liệu đúng hơn. Với một nguồn dữ liệu, chúng thêm phần phải giải thích mà không đem lại gì. Nay dùng image gốc, các cảnh báo đó được ghi vào danh sách chấp nhận (`docs/platform/nghiem-thu/canh-bao-duoc-chap-nhan.md`). Pin `21.3.0-slim` thay vì `21-slim`: cùng một image (ID `ecdf4302ac3d`, build 30/09/2024), nhưng tên gắn với phiên bản.

- **Công nghệ bên trong:** Oracle Linux 8, Oracle Database XE 21c (CDB `XE` + PDB `XEPDB1`), listener TNS.
- **Giải quyết vấn đề gì:** mô phỏng hệ thống nguồn giao dịch để luyện ingest JDBC tăng dần theo `updated_at`.
- **Thành phần chức năng:** listener (`tnslsnr`), tiến trình nền `ora_*` (PMON, DBWn, LGWR…), PDB `XEPDB1`, schema ứng dụng `lakehouse` với 4 bảng `CUSTOMERS`, `STORES`, `PRODUCTS`, `SALES`.
- **Cổng / mạng:** 1521, chỉ publish `127.0.0.1:1521`; mạng `lakehouse_net`.
- **Bảo mật / phân quyền:** chạy user `oracle`, không root, không thêm capability. `ORACLE_PASSWORD` cho SYS/SYSTEM; `APP_USER` sở hữu schema `lakehouse`. Qua Trino, catalog `oracle` **chỉ đọc** với mọi user và bị chặn hẳn với tài khoản dịch vụ (`rules.json`). Còn lại: user `lakehouse` vẫn có quyền ghi trong schema của mình (image cấp role `RESOURCE`); bước tiếp theo là tài khoản chỉ đọc cho Spark và Trino.
- **Tài nguyên:** XE tự giới hạn 2 CPU, 2 GB RAM, 12 GB dữ liệu người dùng; `mem_limit` 2,5 GB.
- **Điểm yếu:** không mã nguồn mở; XE 21c không còn bản vá. **Giảm thiểu:** chỉ mở `127.0.0.1`, dữ liệu giả lập. **Lộ trình:** `gvenzl/oracle-free:23.26.x-slim` + `ORACLE_DATABASE=XEPDB1` sau hạn nộp.
- **Nguồn:** [README gvenzl/oci-oracle-free](https://github.com/gvenzl/oci-oracle-free/blob/main/README.md), [Oracle Database Free FAQ](https://www.oracle.com/database/free/faq/), [gvenzl/oracle-xe](https://hub.docker.com/r/gvenzl/oracle-xe).

### 3.2. Object storage — `bitnamilegacy/minio:2025.4.22-debian-12-r2`

- **Vì sao chọn:** đề bài **bắt buộc MinIO**. Đây là bản đã chạy ổn định với Spark (S3FileIO), Trino (native S3) và REST catalog trong dự án. Bản 2025-04-22 là bản cuối còn **đủ console quản trị** (từ 05/2025 MinIO cộng đồng bỏ quản trị IAM trên console). Image Bitnami chạy non-root, có sẵn `mc` cho `minio-init` và healthcheck `mc ready local`.
- **Vì sao không chọn khác:**
  - `minio/minio` chính thức: ngừng phát hành image từ 10/2025.
  - Bản vá CVE-2025-62506 (`RELEASE.2025-10-15T17-29-55Z`) chỉ có ở bản build của bên thứ ba (Chainguard, ImageGenius, fork `pgsty/minio`). Các bản này đổi đường dẫn dữ liệu, user và cách cấu hình → phải chuyển volume, không làm kịp hôm nay.
  - RustFS và SeaweedFS không phải MinIO nên không đúng đề bài.
- **Công nghệ bên trong:** Debian 12; MinIO server (Go) với API tương thích S3, erasure coding, versioning, ILM, IAM theo chuẩn AWS; client `mc`.
- **Giải quyết vấn đề gì:** lưu trữ object rẻ, mở rộng được cho file Parquet và metadata Iceberg. Tách lưu trữ khỏi tính toán: Spark và Trino cùng đọc một bản dữ liệu.
- **Thành phần chức năng:** S3 API (9000), console (9001), bucket `lakehouse` (versioning bật, ILM giữ bản cũ 7 ngày), IAM user `lakehouse-app` + policy `lakehouse-rw`. Danh sách bucket cấu hình bằng `MINIO_APP_BUCKETS` (mặc định `lakehouse`). Máy nào để catalog ở bucket khác (ví dụ `warehouse`) phải khai báo bucket đó trong `.env`, nếu không MinIO sẽ trả 403. `minio-init` tự thử lại từng lệnh, vì entrypoint Bitnami khởi động MinIO hai lần.
- **Cổng / mạng:** 9000, 9001 publish `127.0.0.1`; mạng `lakehouse_net` (Superset không thấy MinIO).
- **Bảo mật / phân quyền:**
  - Chạy uid 1001, không phải root.
  - **Từ hôm nay**, Spark, Trino và REST catalog dùng user ứng dụng `MINIO_APP_ACCESS_KEY`. Policy `lakehouse-rw` chỉ cho liệt kê bucket và đọc/ghi/xoá object trong `lakehouse`; không tạo/xoá bucket, không quản trị IAM.
  - Root key chỉ dùng cho console và `minio-init`.
- **Tài nguyên:** đo ~440 MB; `mem_limit` 1.5 GB.
- **Điểm yếu:**
  - Image đóng băng, không còn bản vá.
  - Dính CVE-2025-62506 (leo thang quyền qua service account/STS có session policy). Hệ thống **không dùng** service account/STS. User ứng dụng là IAM user thường, cổng chỉ mở `127.0.0.1`.
  - Không mã hoá at-rest (cần KMS).

  **Lộ trình:** image MinIO bản đã vá (từ `RELEASE.2025-10-15`), hoặc chuyển sang RustFS nếu đề bài cho phép.

### 3.3. PostgreSQL — `postgres:16.16-alpine`

- **Vì sao chọn:** Docker Official Image, PostgreSQL 16 còn hỗ trợ tới 11/2028. Một instance phục vụ 3 DB metadata (catalog Iceberg, Airflow, Superset), đủ nhẹ cho PC. Pin bản vá `16.16` để mọi máy chạy giống nhau.
- **Vì sao không chọn khác:** lên 17/18 phải `pg_upgrade` dữ liệu catalog đang có. Bitnami PostgreSQL đã thành legacy. MySQL thì Airflow/Superset/JdbcCatalog đều chạy được, nhưng nhóm đã dựng xong trên Postgres.
- **Công nghệ bên trong:** Alpine 3.24 (musl), PostgreSQL 16.16, `docker-entrypoint.sh` chạy script trong `/docker-entrypoint-initdb.d` ở lần khởi tạo đầu.
- **Giải quyết vấn đề gì:** lưu trạng thái giao dịch ACID cho con trỏ bảng Iceberg (JdbcCatalog), lịch sử chạy Airflow và metadata Superset.
- **Thành phần chức năng:** DB `iceberg_catalog_lakehouse`, `airflow`, `superset`; script `01-init-databases.sh` tạo user riêng cho từng DB; `pg-backup` (cùng image) chạy `pg_dump` mỗi 24h.
- **Cổng / mạng:** 5432, publish `127.0.0.1:${POSTGRES_HOST_PORT}`; ở cả `lakehouse_net` và `bi_net` (Superset cần DB metadata của nó).
- **Bảo mật / phân quyền:** tiến trình server chạy uid 70 (`postgres`). Mỗi ứng dụng có user và DB riêng (`airflow`, `superset`, `iceberg`); superuser chỉ dùng cho khởi tạo và sao lưu. Mật khẩu xác thực SCRAM.
- **Tài nguyên:** đo ~60 MB; `mem_limit` 1 GB.
- **Điểm yếu:** một instance chung là điểm lỗi đơn (giảm thiểu: `pg-backup` + runbook khôi phục). `pg-backup` chạy root trong container (chỉ ghi vào `./backups`).

### 3.4. Iceberg REST catalog — `tabulario/iceberg-rest:1.6.0`

- **Vì sao chọn:** cùng dòng 1.6 với client Iceberg 1.6.1 của DE nên tương thích chắc chắn. Image này đang giữ toàn bộ con trỏ bảng của lakehouse (JdbcCatalog trên Postgres). Gọn: 1 fat jar, cấu hình bằng biến `CATALOG_*`.
- **Vì sao không chọn khác:**
  - **Apache Polaris** (RBAC đầy đủ, OAuth2) là đích đến: phải đăng ký lại mọi bảng và cấu hình OAuth2 cho Spark/Trino → cần kiểm thử, không làm kịp hôm nay.
  - **Lakekeeper** cần thêm OpenFGA và một IdP OIDC.
  - `apache/iceberg-rest-fixture` là image dùng cho kiểm thử.
  - Hive Metastore nặng hơn và thuộc thế hệ cũ.
- **Công nghệ bên trong:** Ubuntu 22.04, OpenJDK 17, Iceberg `RESTCatalogServlet` (Jetty) bọc `JdbcCatalog` + `S3FileIO`.
- **Giải quyết vấn đề gì:** một catalog dùng chung cho mọi engine. Commit nguyên tử, tức là đổi con trỏ metadata trong một giao dịch Postgres, nên Spark và Trino luôn thấy cùng một phiên bản bảng.
- **Thành phần chức năng:** REST API `/v1/config`, `/v1/namespaces`, `/v1/.../tables`; JdbcCatalog (bảng `iceberg_tables` trong Postgres); S3FileIO ghi metadata lên MinIO.
- **Cổng / mạng:** 8181, **không publish**; chỉ `lakehouse_net`.
- **Bảo mật / phân quyền:** chạy user `iceberg` (1000). **Không có xác thực và không có phân quyền.** Giảm thiểu bằng mạng: không mở cổng ra host, Superset không cùng mạng. Người dùng cuối chỉ chạm dữ liệu qua Trino, nơi có xác thực + `rules.json`.
- **Tài nguyên:** đo ~140 MB; `mem_limit` 1 GB (JVM tự lấy ~25% làm heap).
- **Điểm yếu:** không có bản mới từ 08/2024; không auth; không tự có healthcheck (đã thêm bằng bash `/dev/tcp`). **Lộ trình:** Apache Polaris.

### 3.5. Spark — `apache/spark:3.5.5-scala2.12-java17-python3-ubuntu` (+ Python 3.12)

- **Vì sao chọn:** image chính thức do Apache Spark phát hành. Cùng bản Spark 3.5.5 với `pyspark` trong image Airflow (driver), nên không lệch phiên bản. Biến thể Java 17 / Ubuntu 22.04 khớp Java của driver và thay cho Ubuntu 20.04 (hết hỗ trợ chuẩn) + Java 11. Dòng 3.5 có bản vá bảo mật tới 11/2027.
- **Vì sao không chọn khác:**
  - Spark 3.5.8 thì phải nâng `pyspark` cùng lúc.
  - Spark 4.x cần Iceberg ≥ 1.10, ảnh hưởng code và test của DE.
  - Bitnami Spark đã thành legacy.
  - Image `spark` (Docker Official) có cùng nội dung nhưng ít tag hơn.
- **Công nghệ bên trong:** Ubuntu 22.04, OpenJDK 17.0.14, Spark 3.5.5 (Scala 2.12), Hadoop client 3.3.4; Python 3.12.4 build từ mã nguồn, **kiểm SHA-256 lấy từ file đã xác minh chữ ký GPG** của release manager Python.
- **Giải quyết vấn đề gì:** ETL phân tán: đọc Oracle/CSV, biến đổi, MERGE vào bảng Iceberg theo Bronze/Silver/Gold.
- **Thành phần chức năng:**
  - Master (cluster manager standalone, UI 8080).
  - Worker (2 core / 2 GB cho executor, UI 8081, tự dọn thư mục app sau 1 ngày).
  - Executor chạy Python 3.12. Driver nằm trong container `airflow-scheduler` (deploy-mode client).
- **Cổng / mạng:** 7077 (RPC) **không publish**; UI 8080/8081 publish `127.0.0.1`; mạng `lakehouse_net`.
- **Bảo mật / phân quyền:** chạy user `spark` (185). Standalone **không xác thực** (`spark.authenticate` tắt). Giảm thiểu: 7077 không mở ra host, chỉ Airflow trong `lakehouse_net` submit được. Credential S3 là user ứng dụng MinIO.
- **Tài nguyên:** worker cấp 2 core / 2 GB cho executor; `mem_limit` worker 3.5 GB, master 1.25 GB; executor memory 2g, driver memory 1g.
- **Điểm yếu:** image lớn (~660 MB + Python tự build); build lâu vì biên dịch Python có PGO; không có HA cho master.

### 3.6. Trino — `trinodb/trino:455`

- **Vì sao chọn:** image chính thức. Có connector Iceberg (REST catalog, native S3) và Oracle, xác thực mật khẩu file, access control theo file, healthcheck sẵn. Bản 455 đã được kiểm chứng với bộ truy vấn của DE/DO và Superset.
- **Vì sao không chọn khác:**
  - Bản mới (≥ 476 cần JDK 24) có thay đổi phá vỡ cấu hình, phải kiểm thử lại toàn bộ truy vấn.
  - Starburst Galaxy/Enterprise là trả phí.
  - Presto (PrestoDB) có cộng đồng Iceberg nhỏ hơn.
  - Ranger plugin là công cụ của nhóm 1.
- **Công nghệ bên trong:** RHEL 9.4 UBI, JDK 22.0.2 đóng gói sẵn, khoảng 60 plugin (dùng `iceberg`, `oracle`, `password-authenticators`).
- **Giải quyết vấn đề gì:** SQL phân tán ANSI trên dữ liệu lakehouse và liên kết (federation) với Oracle, không phải chép dữ liệu.
- **Thành phần chức năng:** coordinator kiêm worker (1 node), catalog `iceberg` và `oracle`, catalog hệ thống `system`; xác thực PASSWORD (file bcrypt), TLS, shared secret nội bộ, access control file `rules.json`.
- **Cổng / mạng:** HTTPS 8443 publish `127.0.0.1:8082`; HTTP 8080 chỉ nội bộ (healthcheck, từ chối truy vấn có mật khẩu). Ở cả `lakehouse_net` và `bi_net`: Trino là **cửa duy nhất** từ lớp khai thác vào dữ liệu.
- **Bảo mật / phân quyền:** chạy user `trino` (1000).
  - `superset_service`, `airflow_service`: chỉ đọc `iceberg`, không thấy `oracle`.
  - User khác (vd `hocvien`): đọc/ghi `iceberg`, chỉ đọc `oracle`.
  - `system`: chỉ đọc.
- **Tài nguyên:** `-Xmx1536M`, `query.max-memory` 1 GB; đo ~720 MB; `mem_limit` 2.5 GB.
- **Điểm yếu:**
  - JDK 22 đã ngừng cập nhật.
  - Image 1.08 GB vì kèm nhiều plugin không dùng.
  - Chạy 1 node nên không có HA.

  **Lộ trình:** nâng bản Trino mới sau hạn nộp và build image chỉ giữ plugin cần dùng.

### 3.7. Airflow — `apache/airflow:2.9.3` (+ Java 17, jar, provider)

- **Vì sao chọn:** image chính thức. DAG và plugin của DE/DO viết cho API Airflow 2 (Datasets, `SparkSubmitOperator`, `sla`). Image tự build thêm Java 17 để chạy driver Spark, 3 jar Iceberg/Oracle có kiểm SHA-256 (không tải Maven lúc chạy), provider Spark 5.2.1 và client `trino`.
- **Vì sao không chọn khác:**
  - Airflow 3 phá vỡ tương thích DAG: đổi import sang `airflow.sdk`, task không truy cập DB metadata, bỏ SLA. Code là của DE/DO.
  - Airflow 2.11 cũng đã EOL nên không có lợi.
  - Dagster/Prefect: viết lại toàn bộ.
- **Công nghệ bên trong:** Debian 12, Python 3.12.4, Airflow 2.9.3 (`LocalExecutor`), OpenJDK 17.0.21, `pyspark` 3.5.5, `dumb-init`.
- **Giải quyết vấn đề gì:** điều phối pipeline theo lịch và theo Dataset, retry, pool `spark` (1 slot) chống chạy chồng, email cảnh báo.
- **Thành phần chức năng:** `airflow-init` (migrate DB, tạo pool, tạo admin), webserver (UI, 2 gunicorn worker), scheduler (kiêm executor và driver Spark, health server 8974).
- **Cổng / mạng:** UI 8083 → 8080 publish `127.0.0.1`; 8974 nội bộ; mạng `lakehouse_net`.
- **Bảo mật / phân quyền:**
  - Chạy uid 50000.
  - RBAC Flask-AppBuilder (Admin/Op/User/Viewer).
  - **Fernet key bắt buộc** (mã hoá Connection/Variable).
  - Mật khẩu admin không còn nằm trong command.
  - Chỉ mount CA công khai của Trino, không mount `password.db`.
- **Tài nguyên:** scheduler 3 GB (chứa driver Spark 1g), webserver 1.5 GB; đo ~440 MB và ~730 MB.
- **Điểm yếu:** Airflow 2.x hết hỗ trợ từ 22/04/2026. Driver Spark nằm chung container scheduler. **Lộ trình:** lên Airflow 3 cùng DE/DO.

### 3.8. Superset — `apache/superset:3.1.0` (+ driver Trino)

- **Vì sao chọn:** công cụ mở rộng của nhóm theo đề bài. Bản 3.1.0 đang chạy SQL Lab, RBAC và Alerts & Reports với script của DO (`setup_alerts_reports.py`). Driver `trino` 0.340.0 và `sqlalchemy-trino` 0.5.0 nay được **pin** để build lặp lại được.
- **Vì sao không chọn khác:** Superset 6.x có Python mới hơn và bản vá, nhưng nhảy 3 major, phải kiểm thử lại script và cấu hình của DO → sau hạn nộp. Metabase, Redash là công cụ khác, không đúng đề.
- **Công nghệ bên trong:** Debian 12, Python 3.9.18, Flask + Flask-AppBuilder 4.3.10, SQLAlchemy 1.4, gunicorn 21.2, Celery 5.2.2.
- **Giải quyết vấn đề gì:** cửa khai thác dữ liệu cho người dùng nghiệp vụ: SQL Lab, phân quyền theo schema/bảng, cảnh báo và báo cáo định kỳ không cần dashboard.
- **Thành phần chức năng:** `superset-init` (upgrade DB, tạo admin, `superset init`), web (8088), `superset-worker` (Celery chạy alert/report), `superset-beat` (lịch).
- **Cổng / mạng:** 8088 publish `127.0.0.1`; **chỉ `bi_net`**: thấy Trino, Postgres, Valkey, Mailpit; không thấy MinIO, Oracle, REST catalog, Spark.
- **Bảo mật / phân quyền:**
  - Chạy user `superset` (1000).
  - RBAC FAB (Admin, Alpha, Gamma, `sql_lab`, role tự tạo theo Luồng 2), `SECRET_KEY` từ `.env`.
  - Kết nối Trino bằng `superset_service`, nên cả khi Superset bị chiếm quyền thì Trino vẫn chỉ cho đọc `iceberg`.
- **Tài nguyên:** web 1.5 GB, worker 1 GB, beat 512 MB; đo ~180, ~300 và ~175 MB.
- **Điểm yếu:** Python 3.9 đã hết hỗ trợ; bản 3.1 cũ. `ENABLE_TEMPLATE_PROCESSING` bật (Jinja trong SQL), cần xác nhận với DO trước khi tắt.

### 3.9. Broker Celery — `valkey/valkey:8.1.9-alpine` (thay `redis:7-alpine`)

- **Vì sao chọn:** từ bản 7.4, Redis chuyển sang giấy phép RSALv2/SSPLv1 (không phải mã nguồn mở theo OSI). Valkey là fork BSD-3 từ Redis 7.2.4 do Linux Foundation quản lý, tương thích giao thức `redis://`, nên Celery không phải đổi gì. Giữ tên service `redis` nên `superset_config.py` không đổi host.
- **Vì sao không chọn khác:**
  - Redis 8 (có thêm AGPLv3) vẫn bị ràng buộc giấy phép.
  - RabbitMQ đúng chuẩn broker hơn nhưng phải đổi cấu hình Celery và thêm Erlang.
  - Valkey 9.x mới hơn nhưng 8.1 an toàn hơn với Celery 5.2.
- **Công nghệ bên trong:** Alpine, Valkey 8.1.9 (C, jemalloc), lưu trữ trong bộ nhớ có snapshot RDB.
- **Giải quyết vấn đề gì:** hàng đợi tác vụ (DB 0) và nơi lưu kết quả (DB 1) cho Celery chạy Alerts & Reports.
- **Cổng / mạng:** 6379 **không publish**; chỉ `bi_net`.
- **Bảo mật / phân quyền:** **bật `requirepass`** (`REDIS_PASSWORD` trong `.env`). Mật khẩu được ghi vào file cấu hình quyền 600 trong `/tmp`, không nằm trên dòng lệnh. Kết nối không mật khẩu bị từ chối (`NOAUTH`). Chạy user `valkey` (999), không root. Có ACL user nếu cần tách quyền sâu hơn.
- **Tài nguyên:** đo ~10 MB; `mem_limit` 256 MB.
- **Điểm yếu:** 1 node, không có HA (Sentinel/cluster). Mất broker chỉ làm lỡ một lượt alert, không mất dữ liệu lakehouse.

### 3.10. SMTP thử nghiệm — `axllent/mailpit:v1.34.1`

- **Vì sao chọn:** MIT, rất nhẹ (18 MB), có web UI xem thư, healthcheck `readyz` sẵn. Dùng để kiểm thử email cảnh báo của Airflow/Superset mà không gửi thư thật.
- **Vì sao không chọn khác:** MailHog đã ngừng phát triển. SMTP thật (Gmail) cần tài khoản và lộ bí mật; vẫn cấu hình được qua `.env` khi cần.
- **Công nghệ / thành phần:** Alpine, binary Go: SMTP 1025, web UI và API 8025, kho thư trong bộ nhớ.
- **Cổng / mạng:** 1025, 8025 publish `127.0.0.1`; ở cả 2 mạng (Airflow và Superset đều gửi thư).
- **Bảo mật / phân quyền:** không có đăng nhập (có thể bật basic auth). Chỉ mở `127.0.0.1`. Chạy root trong container.
- **Tài nguyên:** đo ~10 MB; `mem_limit` 128 MB.
- **Điểm yếu:** chỉ dành cho lab; production thay bằng SMTP relay thật có TLS + xác thực.

### 3.11. Công cụ tạo mật khẩu Trino — `httpd:2.4.71`

- **Vì sao chọn:** cần `htpasswd -B -C 10` (bcrypt) để tạo `password.db` cho Trino. Image Apache httpd chính thức có sẵn lệnh này. Chạy một lần, xoá ngay (`--rm`), chạy bằng `--user 1000:1000`.
- **Vì sao không chọn khác:** cài `htpasswd` trên Windows rất rườm rà; image Python + `bcrypt` phải tự viết script.
- **Điểm yếu:** image 45 MB chỉ để dùng 1 lệnh.

### 3.12. Proxy Trino nội bộ — `nginx:1.28.3-alpine`

> **Đã gỡ ngày 07/12/2026.** Đề bài không yêu cầu báo cáo email tự động, Superset Alerts & Reports đã làm việc này, và proxy là một đường HTTP không mật khẩu. DAG nào cần đọc Trino dùng Connection `trino_default` (HTTPS), xem `van-hanh-platform.md` mục 4. Phần dưới giữ lại để tham khảo.

- **Vì sao chọn (lúc đó):** DAG `daily_report` (DataOps) gọi Trino bằng HTTP không mật khẩu qua biến `TRINO_HTTP_URL`, trong khi Trino bắt mật khẩu qua HTTPS. Proxy bắc cầu giữa hai bên mà không phải sửa DAG và không phải hạ bảo mật Trino. nginx là Docker Official Image; dòng 1.28 là bản stable; Alpine nhỏ (~50 MB).
- **Vì sao không chọn khác:**
  - Bật `allow-insecure-over-http` của Trino: mọi container cùng mạng (cả Superset qua `bi_net`) tự xưng được bất kỳ user nào.
  - Trino Gateway: nặng, cần DB riêng.
  - HAProxy hoặc Envoy: không có sẵn `sub_filter` để đổi `nextUri`.
- **Công nghệ / thành phần:** nginx reverse proxy; `proxy_ssl_verify` với CA dự án; `sub_filter` đổi `https://trino:8443` thành `http://trino-proxy:8080` trong JSON phản hồi; `envsubst` điền thông tin xác thực lúc khởi động.
- **Cổng / mạng:** 8080, không publish; **chỉ `lakehouse_net`**.
- **Bảo mật / phân quyền:**
  - Chạy uid 101 (không root). File cấu hình có thông tin xác thực nằm ở `/tmp` với quyền 600.
  - Chỉ chuyển `/v1/statement`; đường khác trả 403.
  - Luôn dùng `airflow_service` (chỉ đọc `iceberg`, không thấy `oracle`), ghi đè header user của client.
- **Tài nguyên:** `mem_limit` 64 MB.
- **Điểm yếu:**
  - Trong `lakehouse_net`, ai gọi được proxy cũng đọc được `iceberg` mà không cần mật khẩu. Các container trong mạng này vốn đã có khoá MinIO nên không có thêm quyền nào.
  - Lộ trình: khi DO chuyển `daily_report` sang Connection `trino_default` thì gỡ proxy.

## 4. Tổng hợp mạng và cổng

| Service | Cổng trong container | Publish ra host | `lakehouse_net` | `bi_net` |
|---|---|---|---|---|
| oracle-db | 1521 | 127.0.0.1:1521 | ✅ | |
| minio | 9000 (S3), 9001 (console) | 127.0.0.1:9000, 9001 | ✅ | |
| postgres | 5432 | 127.0.0.1:${POSTGRES_HOST_PORT} | ✅ | ✅ |
| iceberg-rest | 8181 | — | ✅ | |
| spark-master | 7077 (RPC), 8080 (UI) | 127.0.0.1:8080 (UI) | ✅ | |
| spark-worker | 8081 (UI) | 127.0.0.1:8081 | ✅ | |
| trino | 8443 (HTTPS), 8080 (HTTP nội bộ) | 127.0.0.1:8082 → 8443 | ✅ | ✅ |
| airflow-webserver | 8080 | 127.0.0.1:8083 | ✅ | |
| airflow-scheduler | 8974 (health) | — | ✅ | |
| superset | 8088 | 127.0.0.1:8088 | | ✅ |
| redis (Valkey) | 6379 | — | | ✅ |
| mailpit | 1025, 8025 | 127.0.0.1:1025, 8025 | ✅ | ✅ |

## 5. Phân quyền theo lớp

| Lớp | Cơ chế | Ai được gì |
|---|---|---|
| Mạng | 2 mạng Docker, chỉ publish `127.0.0.1` | Superset chỉ thấy Trino/Postgres/Valkey/Mailpit; REST, Spark RPC, Valkey không mở ra host |
| Object storage | MinIO IAM | `lakehouse-app`: object trong bucket `lakehouse`; root: quản trị |
| Catalog | (chưa có) | Bù bằng lớp mạng; lộ trình Polaris RBAC |
| Truy vấn | Trino PASSWORD + TLS + `rules.json` | Tài khoản dịch vụ chỉ đọc `iceberg`; người dùng đọc/ghi `iceberg`, chỉ đọc `oracle` |
| Khai thác | Superset RBAC | Theo role (Luồng 2 trong `docs/luong-superset-chi-tiet.md`) |
| Điều phối | Airflow RBAC + Fernet | Admin/Op/User/Viewer; bí mật Connection được mã hoá |
| Metadata DB | User Postgres riêng mỗi ứng dụng | Mỗi ứng dụng chỉ có DB của mình |
| Broker | Valkey `requirepass` | Chỉ Superset có mật khẩu |

## 6. Tài nguyên

| Service | RAM lúc rảnh (đo) | `mem_limit` |
|---|---|---|
| oracle-db | ~1.9 GB | 2.5 GB |
| minio | ~440 MB | 1.5 GB |
| postgres | ~60 MB | 1 GB |
| iceberg-rest | ~140 MB | 1 GB |
| spark-master / worker | ~265 / ~250 MB | 1.25 / 3.5 GB |
| trino | ~720 MB | 2.5 GB |
| airflow-scheduler / webserver | ~440 / ~730 MB | 3 / 1.5 GB |
| superset / worker / beat | ~180 / ~300 / ~175 MB | 1.5 GB / 1 GB / 512 MB |
| redis (Valkey) / mailpit / pg-backup | ~10 / ~10 / ~1 MB | 256 / 128 / 256 MB |

Lúc rảnh cả stack dùng ~5.6 GB. Máy cần **tối thiểu 10 GB RAM cấp cho Docker** để chạy job Spark (executor 2 GB + driver 1 GB) mà không swap. Không giới hạn CPU: worker Spark tự giới hạn 2 core, Oracle XE 2 CPU.

## 7. Thay đổi hôm nay và rollback

| Thay đổi | Rollback |
|---|---|
| Spark → biến thể Java 17 + kiểm SHA-256 Python | `docker compose build --build-arg SPARK_IMAGE=apache/spark:3.5.5 spark-master spark-worker` |
| Redis → Valkey + mật khẩu | `image: redis:7-alpine`, bỏ `user`/`entrypoint`/`environment`; `superset_config.py` tự bỏ mật khẩu khi thiếu `REDIS_PASSWORD` |
| Tách `bi_net` | Đưa Superset/Redis về `lakehouse_net` |
| User ứng dụng MinIO | Đặt `x-s3-env` về `MINIO_ROOT_*` |
| Pin Postgres / Mailpit / driver Superset / httpd | Đổi lại tag cũ |

## 8. Kết quả kiểm chứng trên máy lab (05/12/2026)

| Kiểm tra | Kết quả |
|---|---|
| `docker compose ps -a` | 16 service `healthy` (gồm `trino-proxy`), 3 service init `Exited (0)` |
| Executor Spark | Python 3.12.4, OpenJDK 17.0.14 (chạy code Python trên executor) |
| Iceberg qua REST + MinIO bằng user ứng dụng | Tạo bảng, INSERT, MERGE, `DROP … PURGE` trong namespace tạm: **PASS** |
| Đọc bảng thật bằng user ứng dụng | `gold.fact_sales` 547.661 dòng, `gold.dim_customers` 1.009.846, `silver.sales` 547.661, `audit.etl_run_log` 174 |
| Quyền user ứng dụng MinIO | Đọc/ghi/xoá object: được. Tạo bucket, quản trị IAM: **bị chặn** |
| Cách ly mạng từ container Superset | Thấy `trino`, `postgres`, `redis`, `mailpit`; **không thấy** `minio`, `oracle-db`, `iceberg-rest`, `spark-master` |
| Valkey | Không mật khẩu → `NOAUTH`; Celery worker ping qua broker có mật khẩu → `1 node online` |
| Image Spark | SHA-256 Python khớp (`sha256sum -c` OK lúc build) |
| Superset SQL Lab → Trino (người dùng chạy thật) | `SELECT … current_user` trên kết nối `Trino - Iceberg` (HTTPS 8443, user `superset_service`): **success** |
| Quyền `superset_service` trên Trino | Đọc `iceberg.gold.fact_sales` (547.661 dòng): được. Đọc catalog `oracle`, `CREATE TABLE`, `DELETE` trên `iceberg`: **bị chặn** (`PERMISSION_DENIED`) |

Pipeline đầy đủ của DE/DO (06/12): 4 DAG `*_pipeline` và `daily_report` đều `success` trên bộ image này. Số liệu kiểm chứng ở `docs/platform/pham-vi-va-ke-hoach-data-platform.md` mục 1.

## Nguồn

- Đề bài: `docs/DataLakehouse_BigDataPlatform_Fresher.pdf` (trang 8, 13, 15)
- Phân tích ứng viên và nguồn tham khảo: `docs/platform/danh-gia-va-lua-chon-image.md`
- CVE-2025-62506 (MinIO): https://nvd.nist.gov/vuln/detail/CVE-2025-62506 · https://asec.ahnlab.com/en/91238/
- Spark image chính thức: https://hub.docker.com/_/spark/tags · https://apache.googlesource.com/spark-docker
- Valkey: https://valkey.io/download/ · https://hub.docker.com/r/valkey/valkey

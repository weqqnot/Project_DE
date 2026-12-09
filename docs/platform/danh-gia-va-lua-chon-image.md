# Đánh giá và lựa chọn Docker image — Data Platform

> **Quyết định cuối cùng ở `docs/platform/bo-image-da-chot.md`.** Lưu ý: đề bài bắt buộc MinIO, nên RustFS/SeaweedFS chỉ là hướng tham khảo.

> Ngày: 05/12/2026. Phạm vi: image của mọi service trong `docker-compose.yml` và 3 Dockerfile tự build.
> Tiêu chí ưu tiên (theo yêu cầu): **mã nguồn mở, miễn phí** nhưng **đủ tính năng**, **tin cậy cao** (được duy trì, có bản vá), **bảo mật tốt**, **phân quyền đầy đủ**. Kèm điều kiện của đề bài: không dùng công cụ mở rộng của nhóm khác (Ranger, OpenMetadata, Grafana/Prometheus, dbt), và mọi thay đổi phải **tương thích với code DE/DataOps** (không sửa `src/`, `dags/`, `tests/`).
> Số liệu "hiện trạng" đo trực tiếp trên máy (`docker image inspect`, `docker exec`, `docker top`). Thông tin vòng đời lấy từ nguồn ở cuối tài liệu. Mục nào chưa kiểm chứng được ghi rõ **[cần kiểm chứng]**.

## 1. Hiện trạng image đang dùng

| Service | Image | Hệ điều hành gốc | Thành phần chính bên trong | Tiến trình chạy bằng | Kích thước | Ngày build image |
|---|---|---|---|---|---|---|
| `oracle-db` | `gvenzl/oracle-xe:21-slim` | Oracle Linux 8.10 | Oracle Database XE 21c | `oracle` (54321) | 755 MB | 30/09/2024 |
| `minio`, `minio-init` | `bitnamilegacy/minio:2025.4.22-debian-12-r2` | Debian 12 | MinIO RELEASE.2025-04-22, `mc` 2025-04-16 | uid 1001 (gid 0) | 105 MB | 17/05/2025 |
| `postgres`, `pg-backup` | `postgres:16-alpine` (tag trôi) | Alpine 3.24 | PostgreSQL 16.16 | `postgres` (70); `pg-backup` chạy root | 116 MB | 18/11/2026 |
| `iceberg-rest` | `tabulario/iceberg-rest:1.6.0` | Ubuntu 22.04 | 1 fat jar, OpenJDK 17.0.12, JdbcCatalog + S3FileIO | `iceberg` (1000) | 259 MB | 28/08/2024 |
| `spark-master`, `spark-worker` | `lakehouse-spark:3.5.5` ← `apache/spark:3.5.5` | **Ubuntu 20.04** | Spark 3.5.5, **OpenJDK 11**, Hadoop client 3.3.4, Python 3.8 + Python 3.12.4 tự build | `spark` (185) | 660 MB | 27/11/2026 |
| `trino` | `trinodb/trino:455` | RHEL 9.4 (UBI) | Trino 455, **OpenJDK 22.0.2** đóng gói sẵn, ~60 plugin (chỉ dùng `iceberg`, `oracle`, `password-authenticators`) | `trino` (1000) | 1.08 GB | 29/08/2024 |
| `airflow-*` | `lakehouse-airflow:2.9.3` ← `apache/airflow:2.9.3` | Debian 12 | Airflow 2.9.3, Python 3.12.4, OpenJDK 17.0.21, provider Spark 5.2.1, `pyspark` 3.5.5, `trino` 0.328.0, 3 jar Iceberg/Oracle | `airflow` (50000, gid 0) | 878 MB | 05/12/2026 |
| `superset*` | `lakehouse-superset:3.1.0` ← `apache/superset:3.1.0` | Debian 12 | Superset 3.1.0, **Python 3.9.18**, FAB 4.3.10, Celery 5.2.2, gunicorn 21.2.0, `trino` 0.340.0 (không pin), `sqlalchemy-trino` 0.5.0 | `superset` (1000) | 418 MB | 27/11/2026 |
| `redis` | `redis:7-alpine` (tag trôi) | Alpine 3.22 | Redis 7.4.12 | `redis` (999) | 16 MB | 09/11/2026 |
| `mailpit` | `axllent/mailpit:latest` (tag trôi) | Alpine 3.24 | Mailpit v1.34.1 (Go) | **root** | 18 MB | 30/11/2026 |
| (chạy 1 lần) `init-auth.sh` | `httpd:2.4` | Debian | `htpasswd` để băm bcrypt mật khẩu Trino | root, `--user 1000:1000` khi chạy | 45 MB | 24/11/2026 |

### 1.1. Đánh giá nhanh theo tiêu chí

✅ đạt · ⚠️ đạt có điều kiện · ❌ không đạt

| Image | Mã nguồn mở / miễn phí | Còn được duy trì, có bản vá | Tài liệu | Đủ tính năng cho dự án | Bảo mật | Phân quyền | Kết luận |
|---|---|---|---|---|---|---|---|
| `gvenzl/oracle-xe:21-slim` | ❌ Oracle độc quyền (miễn phí dùng) / ✅ | ❌ XE 21c không có bản vá, image 2024 | ✅ | ✅ | ⚠️ | ✅ user/role Oracle | **Thay** bằng Oracle Free 23ai (bắt buộc dùng Oracle theo đề bài) |
| `bitnamilegacy/minio` | ✅ | ❌ Kho `bitnamilegacy` bị đóng băng từ 28/08/2025; MinIO community ngừng phát triển (12/2025) | ⚠️ | ✅ | ❌ không còn vá | ✅ IAM, policy | **Thay** |
| `postgres:16-alpine` | ✅ | ✅ PostgreSQL 16 còn hỗ trợ tới 11/2028 | ✅ | ✅ | ✅ | ✅ role, `pg_hba` | **Giữ**, pin bản vá |
| `tabulario/iceberg-rest:1.6.0` | ✅ | ❌ không có bản mới từ 08/2024 | ⚠️ ít tài liệu | ✅ | ❌ **không có xác thực** | ❌ không có | **Thay** |
| `apache/spark:3.5.5` | ✅ | ⚠️ Spark 3.5 còn bản vá bảo mật tới 11/2027; nhưng biến thể đang dùng là Ubuntu 20.04 (hết hỗ trợ chuẩn) + Java 11 | ✅ | ✅ | ⚠️ | ⚠️ standalone không xác thực | **Đổi biến thể** sang Java 17 / Ubuntu 22.04 |
| `trinodb/trino:455` | ✅ | ⚠️ Trino ra bản gần như hằng tuần; bản 455 dùng JDK 22 (không phải LTS, đã ngừng cập nhật) | ✅ | ✅ | ⚠️ | ✅ file-based access control, OPA | **Giữ dòng**, nâng bản sau khi kiểm thử |
| `apache/airflow:2.9.3` | ✅ | ❌ Airflow 2.x hết hỗ trợ (EOL) 22/04/2026 | ✅ | ✅ | ⚠️ | ✅ RBAC | **Giữ tạm**, lộ trình lên Airflow 3 cùng DE/DO |
| `apache/superset:3.1.0` | ✅ | ❌ bản cũ (hiện có 6.x); Python 3.9 đã hết hỗ trợ (10/2025) | ✅ | ✅ | ⚠️ | ✅ RBAC FAB | **Nâng** sau hạn nộp, cùng DO kiểm thử |
| `redis:7-alpine` | ⚠️ từ 7.4 đổi sang giấy phép RSALv2/SSPLv1 (không phải OSI) | ✅ | ✅ | ✅ | ⚠️ đang không đặt mật khẩu | ✅ ACL | **Thay** bằng Valkey (BSD-3) |
| `axllent/mailpit:latest` | ✅ MIT | ✅ | ✅ | ✅ | ⚠️ chạy root, tag trôi | ⚠️ basic auth tùy chọn | **Giữ**, pin `v1.34.1` |
| `httpd:2.4` | ✅ | ✅ | ✅ | ✅ (chỉ dùng `htpasswd`) | ✅ | — | **Giữ**, pin bản |

### 1.2. Vấn đề trong 3 Dockerfile tự build (không phụ thuộc image gốc)

| File | Vấn đề | Mức |
|---|---|---|
| `infrastructure/spark/Dockerfile` | Tải mã nguồn Python 3.12.4 bằng `wget` **không kiểm tra checksum/chữ ký** rồi biên dịch; giữ cả Python 3.8 hết hỗ trợ | Cao |
| `infrastructure/superset/Dockerfile` | `pip install trino sqlalchemy-trino` **không pin phiên bản** (đang ra `trino` 0.340.0) → mỗi lần build có thể khác nhau. `sqlalchemy-trino` là gói cũ, gói `trino` đã có sẵn dialect SQLAlchemy | Trung bình |
| `docker-compose.yml` | Không service nào đặt `security_opt: no-new-privileges`, `cap_drop`, `read_only`; image chưa pin digest | Trung bình |
| Spark ↔ Airflow | Driver (Airflow) chạy Java 17, executor (Spark) chạy Java 11. Spark 3.5 chạy được nhưng nên đồng nhất | Thấp |

## 2. Lựa chọn thay thế theo từng thành phần

### 2.1. Object storage (thay `bitnamilegacy/minio`)

Vấn đề: MinIO cộng đồng bỏ phần quản trị trên console (05/2025), ngừng phát hành image/binary (10/2025), chuyển sang chế độ chỉ bảo trì (12/2025). Bitnami chuyển image sang `bitnamilegacy` và ngừng cập nhật (08/2025). Image đang dùng **không bao giờ được vá nữa**.

| Ứng viên | Giấy phép | Độ trưởng thành | Phân quyền | Console | Ghi chú |
|---|---|---|---|---|---|
| **RustFS** (`rustfs/rustfs`) | Apache-2.0 | Bản ổn định đầu tiên 1.0.0 ngày 16/09/2026 → **mới** | IAM theo chuẩn AWS (user, group, policy `readwrite`/`readonly`/...), bucket policy, STS, OIDC | Có | Tương thích API MinIO, thay thế gần như 1-1 |
| **SeaweedFS** (`chrislusf/seaweedfs`) | Apache-2.0 | **Lâu đời, dùng rộng rãi** | Identity + action theo bucket, bucket policy, IAM API (đơn giản hơn AWS IAM) | Hạn chế | Một số trường hợp biên của S3 (multipart) kém hơn MinIO |
| Garage | AGPLv3 | Ổn định | Key + quyền theo bucket, **không có IAM policy** | Không | Không có Object Lock; hợp cụm nhỏ nhiều nơi |
| Ceph RGW | LGPL | Rất trưởng thành | IAM, STS, bucket policy | Có (dashboard) | **Quá nặng** cho PC lab |

**Đề xuất: RustFS** vì đủ tính năng nhất (IAM, policy, OIDC, console) và đổi được mà không sửa code. Spark, Trino và REST catalog chỉ thấy endpoint `http://minio:9000` cùng `AWS_*`, nên giữ nguyên tên service `minio` là đủ. Rủi ro: dự án còn mới, nên phải kiểm thử Iceberg (multipart, xoá, versioning) trước khi dùng. **Phương án dự phòng: SeaweedFS** nếu ưu tiên độ trưởng thành hơn tính năng phân quyền. **[cần kiểm chứng]**: RustFS hỗ trợ versioning/ILM tương đương lệnh `mc` trong `init-minio.sh`.

### 2.2. Iceberg REST catalog (thay `tabulario/iceberg-rest`)

Vấn đề: không có bản mới từ 08/2024, **không xác thực, không phân quyền**. Ai vào được mạng Docker là ghi được mọi bảng. `apache/iceberg-rest-fixture` là image dùng cho kiểm thử, không dùng cho vận hành.

| Ứng viên | Giấy phép | Phân quyền | Cần thêm thành phần | Ghi chú |
|---|---|---|---|---|
| **Apache Polaris** (`apache/polaris`) | Apache-2.0, dự án ASF (tốt nghiệp incubator 02/2026) | **RBAC sẵn có**: principal → principal role → catalog role → privilege trên catalog/namespace/bảng; OAuth2 client credentials do Polaris tự cấp; cấp credential S3 tạm thời (credential vending) | PostgreSQL (dùng chung `postgres`), chạy `polaris-admin-tool` để bootstrap 1 lần | Không cần IdP ngoài |
| Lakekeeper (`quay.io/lakekeeper/catalog`) | Apache-2.0 | Theo quan hệ (OpenFGA), OIDC, có cầu nối OPA cho Trino | **OpenFGA + IdP OIDC (vd Keycloak)** | Mạnh nhưng thêm 2–3 container |
| Apache Gravitino, Project Nessie | Apache-2.0 | Có | Nhiều | Phạm vi rộng hơn nhu cầu |

**Đề xuất: Apache Polaris.** Đây là bản tham chiếu của ASF, có phân quyền đầy đủ mà không cần thêm IdP. Spark (Iceberg 1.6.1) và Trino đều hỗ trợ REST catalog có OAuth2. Platform chỉ cần sửa `spark-defaults.conf` và `trino/etc/catalog/iceberg.properties`; code DE dùng tên catalog `lakehouse`, không đổi.

Rủi ro: phải chuyển metadata bảng đang có sang catalog mới (đăng ký lại bảng bằng `register_table`, hoặc nạp lại từ đầu). **[cần kiểm chứng]**: image `apache/polaris` chính thức đã có sẵn driver PostgreSQL cho persistence `relational-jdbc` hay phải tự build.

### 2.3. Spark

**Đề xuất: giữ Spark 3.5** (Iceberg 1.6.1 của DE dùng runtime 3.5; Spark 4 cần Iceberg mới hơn → ảnh hưởng DE). Đổi image gốc sang `apache/spark:3.5.8-scala2.12-java17-python3-ubuntu` (bản vá mới nhất của dòng 3.5, Java 17 khớp với driver trong Airflow, Ubuntu 22.04). Vẫn cần Python 3.12 cho executor, và phải **kiểm tra SHA-256** file mã nguồn Python khi build. **[cần kiểm chứng]**: tag `3.5.8-…` là bản mới nhất và dùng Ubuntu 22.04.

### 2.4. Trino

**Đề xuất: giữ `trinodb/trino`** (Apache-2.0, phân quyền file-based đang dùng, có plugin OPA nếu cần chi tiết hơn; không dùng Ranger vì đó là công cụ của nhóm 1). Nâng lên bản mới (tag mới nhất thấy được là 480, dùng JDK mới hơn) **sau khi** kiểm thử bộ truy vấn của DE/DO, vì Trino có thay đổi phá vỡ giữa các bản. Có thể build image gọn hơn chỉ giữ 3 plugin cần dùng, để giảm bề mặt tấn công.

### 2.5. Airflow

Airflow 2.x hết hỗ trợ ngày 22/04/2026. Airflow 3 **phá vỡ tương thích DAG**: đổi đường dẫn import sang `airflow.sdk`, task không được truy cập thẳng DB metadata. DAG và plugin là code của DE/DO.

**Đề xuất:** giữ `apache/airflow:2.9.3` cho bài nộp 12/12. Sau đó lập kế hoạch lên Airflow 3 cùng DE/DO: chạy `ruff --select AIR3` trên DAG của họ để biết phải sửa gì. Platform chuẩn bị sẵn image Airflow 3 song song.

### 2.6. Superset (công cụ mở rộng của nhóm)

**Đề xuất:** giữ `apache/superset` (Apache-2.0, RBAC Flask-AppBuilder đủ cho Luồng 2) và nâng lên dòng 6.x để có Python được hỗ trợ và bản vá bảo mật. Đây là bước nhảy lớn (3.1 → 6.x): script cảnh báo của DO (`setup_alerts_reports.py`) và `superset_config.py` phải được kiểm thử lại. Nên làm **sau hạn nộp**. Ngay bây giờ: pin `trino==0.340.0` và bỏ `sqlalchemy-trino`. **[cần kiểm chứng]**: Superset 6.x vẫn chạy Celery Alerts & Reports với cấu hình hiện tại.

### 2.7. Redis → Valkey

**Đề xuất: `valkey/valkey:8.1-alpine`** (BSD-3-Clause, fork từ Redis 7.2.4, Linux Foundation). Không đổi gì phía Superset/Celery vì vẫn dùng giao thức `redis://`. Valkey có ACL user và `requirepass` để đặt mật khẩu (kế hoạch G2-3). Nên giữ tên service `redis` để không phải sửa `superset_config.py`. Dòng 9.x đã có (9.1.1) nhưng chọn 8.1 để tương thích an toàn với Celery 5.2. **[cần kiểm chứng]**: Celery 5.2.2/kombu chạy ổn với Valkey 8.1.

### 2.8. PostgreSQL

**Đề xuất: giữ `postgres:16-alpine`** (giấy phép PostgreSQL, Docker Official Image, hỗ trợ tới 11/2028), chỉ đổi tag trôi thành pin bản vá, ví dụ `postgres:16.x-alpine`. Không lên 17/18 lúc này vì phải `pg_upgrade` dữ liệu catalog.

### 2.9. Oracle (nguồn dữ liệu bắt buộc theo đề bài)

Oracle không phải mã nguồn mở. Bản miễn phí đang được duy trì là **Oracle Database Free 23ai**, image `gvenzl/oracle-free:23-slim`. Giới hạn giống XE: 2 CPU, 2 GB RAM, 12 GB dữ liệu. Image này còn được duy trì (dòng 23.26.x), cùng tác giả và cùng cách dùng (`APP_USER`, `healthcheck.sh`).

**Ràng buộc tương thích:** code DE ghi cứng `jdbc:oracle:thin:@oracle-db:1521/XEPDB1` (`src/ingestion/bronze_ingestor.py:48`). Muốn đổi mà không sửa code DE, đặt `ORACLE_DATABASE=XEPDB1`: README của image xác nhận biến này tạo thêm PDB tên đó ở lần khởi động đầu và tạo `APP_USER` trong PDB đó (đã kiểm 09/12/2026; tag `23.26.4` đang được hỗ trợ). Vẫn phải nạp lại dữ liệu nguồn bằng `expdp`/`impdp`. Rủi ro cao trước hạn nộp → **làm sau 12/12**.

### 2.10. Image tăng cường bảo mật (tùy chọn)

Docker Hardened Images (DHI) miễn phí, mã nguồn mở Apache-2.0 từ 12/2025. Hơn 1.000 image dựng trên Debian/Alpine, có SBOM và provenance. Image này có thể thay cho bản gốc của PostgreSQL, Valkey, Python…. **[cần kiểm chứng]**: danh mục có đủ bản cho từng service và đúng phiên bản dự án cần. Cần tài khoản Docker Hub để xem danh mục.

## 3. Bảng đề xuất tổng hợp

| Thành phần | Hiện tại | Đề xuất | Lý do chính | Ảnh hưởng DE/DO | Khi nào |
|---|---|---|---|---|---|
| Object storage | `bitnamilegacy/minio` (đóng băng) | **RustFS** (dự phòng: SeaweedFS) | Còn duy trì, Apache-2.0, IAM + policy + OIDC | Không (giữ endpoint, `AWS_*`) | Sau khi thử nghiệm Iceberg |
| REST catalog | `tabulario/iceberg-rest` (không auth) | **Apache Polaris** | ASF, RBAC đầy đủ, OAuth2, không cần IdP | Không sửa code; phải chuyển metadata bảng | Sau 12/12 (chuyển dữ liệu) |
| Spark | `apache/spark:3.5.5` (Ubuntu 20.04, Java 11) | `apache/spark:3.5.8-scala2.12-java17-python3-ubuntu` | Bản vá mới, Java 17 đồng nhất | Không | Trước 12/12 (rủi ro thấp) |
| Trino | `455` (JDK 22 hết cập nhật) | Bản mới nhất sau kiểm thử | Bản vá, JDK được hỗ trợ | Kiểm thử truy vấn | Sau 12/12 |
| Airflow | 2.9.3 (EOL) | 2.9.3 → Airflow 3 | 2.x hết hỗ trợ | **Có**: DAG phải sửa | Lộ trình chung với DE/DO |
| Superset | 3.1.0 (Python 3.9) | Dòng 6.x | Bản vá, Python mới | **Có**: script cảnh báo của DO | Sau 12/12 |
| Redis | `redis:7-alpine` (RSAL/SSPL) | `valkey/valkey:8.1-alpine` | BSD-3, ACL | Không | Trước 12/12 (rủi ro thấp) |
| PostgreSQL | `16-alpine` (trôi) | `16.x-alpine` (pin) | Tái lập được | Không | Trước 12/12 |
| Oracle | XE 21c (không vá) | `gvenzl/oracle-free:23.26.4-slim` + PDB `XEPDB1` | Còn duy trì | Không nếu giữ `XEPDB1` | Sau 12/12 |
| Mailpit | `latest` | `v1.34.1` | Tái lập được | Không | Trước 12/12 |
| httpd | `2.4` | `2.4.x` (pin) | Tái lập được | Không | Trước 12/12 |

## 4. Việc nên làm trước hạn nộp 12/12 (rủi ro thấp, không đụng code DE/DO)

1. Pin tag: `mailpit:v1.34.1`, `postgres:16.x-alpine`, `httpd:2.4.x`; pin `trino==0.340.0` trong Dockerfile Superset và bỏ `sqlalchemy-trino`.
2. Spark Dockerfile: đổi sang biến thể Java 17 / Ubuntu 22.04 và kiểm tra SHA-256 mã nguồn Python.
3. Redis → Valkey, giữ tên service `redis`, thêm mật khẩu (gộp với G2-3).
4. Thêm `security_opt: [no-new-privileges:true]` cho các service không cần đổi user lúc chạy. **[cần kiểm chứng]** từng service vì `postgres`, `redis`, `oracle` đổi user trong entrypoint.
5. Quét lỗ hổng toàn bộ image (Trivy hoặc Docker Scout) và đưa kết quả vào báo cáo.

Thay MinIO, REST catalog, Oracle và nâng Airflow, Superset, Trino là việc lớn: cần kiểm thử, chuyển dữ liệu hoặc phối hợp với DE/DO. Các việc này ghi vào báo cáo như lộ trình production.

## Nguồn

- Airflow — phiên bản được hỗ trợ: https://airflow.apache.org/docs/stable/installation/supported-versions.html ; nâng lên Airflow 3: https://airflow.apache.org/docs/apache-airflow/3.4.0/installation/upgrading_to_airflow3.html
- Bitnami chuyển sang `bitnamilegacy`: https://www.docker.com/blog/broadcoms-new-bitnami-restrictions-migrate-easily-with-docker/ ; https://hub.docker.com/u/bitnamilegacy
- MinIO ngừng phát hành image và chế độ bảo trì: https://linuxiac.com/minio-ends-active-development/ ; https://www.gigazine.net/gsc_news/en/20251023-minio-stops-distributing-free-docker-images ; https://github.com/minio/minio
- So sánh lựa chọn thay MinIO: https://www.glukhov.org/data-infrastructure/object-storage/self-hosted-s3-alternatives/ ; https://lowcloud.io/en/blog/minio-alternatives
- RustFS IAM / OIDC: https://docs.rustfs.com/administration/iam/policies ; https://docs.rustfs.com/administration/iam/oidc ; https://docs.rustfs.com/administration/iam/sts
- SeaweedFS IAM và bucket policy: https://github.com/seaweedfs/seaweedfs/wiki/Amazon-IAM-API ; https://github.com/seaweedfs/seaweedfs/wiki/AWS-IAM-CLI
- Iceberg REST fixture: https://hub.docker.com/r/apache/iceberg-rest-fixture
- Apache Polaris — JDBC/PostgreSQL: https://polaris.apache.org/guides/jdbc/ ; https://polaris.apache.org/releases/1.7.0/metastores/relational-jdbc/
- Lakekeeper: https://github.com/lakekeeper/lakekeeper ; https://docs.lakekeeper.io/getting-started/
- So sánh catalog: https://dlthub.com/discover/apache-polaris ; https://lakeops.dev/blog/best-catalog-for-apache-iceberg
- Spark — chính sách phiên bản: https://spark.apache.org/versioning-policy.html ; image chính thức: https://hub.docker.com/_/spark/tags ; https://apache.googlesource.com/spark-docker
- Trino — Java: https://trino.io/blog/2024/03/13/java-22 ; https://trino.io/docs/current/release/release-476 ; tag: https://hub.docker.com/r/trinodb/trino/tags
- Superset — Docker: https://superset.apache.org/docs/installation/docker-builds ; https://preset.io/blog/apache-superset-6-1-release/
- Redis đổi giấy phép / Valkey: https://redis.io/blog/redis-adopts-dual-source-available-licensing/ ; https://www.theregister.com/2025/05/01/redis_returns_to_open_source/ ; https://valkey.io/download/ ; https://hub.docker.com/r/valkey/valkey
- Oracle Free — giới hạn: https://docs.oracle.com/en/database/oracle/oracle-database/23/xeinl/licensing-restrictions.html ; https://www.oracle.com/database/free/faq/ ; image: https://github.com/gvenzl/oci-oracle-free/blob/main/README.md
- Docker Hardened Images miễn phí: https://www.docker.com/blog/docker-hardened-images-for-every-developer/ ; https://www.docker.com/press-release/docker-makes-hardened-images-free-open-and-transparent-for-everyone/

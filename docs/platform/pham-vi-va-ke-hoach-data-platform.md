# Phạm vi và kế hoạch Data Platform — nhóm 5

> Căn cứ: đề bài `docs/DataLakehouse_BigDataPlatform_Fresher.pdf` (trang 8, 12, 13, 15). Ngày lập: 05/12/2026. Hạn nộp báo cáo docx: **12/12/2026**.
> Nguyên tắc của đề bài: mỗi đầu việc chỉ có **một** người chịu trách nhiệm chính, không chồng chéo. Platform không sửa code của Data Engineer (DE) và DataOps (DO); mọi thay đổi platform phải tương thích với code của họ. Việc cần họ làm được ghi thành mục bàn giao (mục 6).

## 1. Đối chiếu yêu cầu đầu ra và tiêu chí chấm

### 1.1. Bảng điểm chính thức (100 điểm, chấm chung cho 3 người)

| Tiêu chí | Điểm | Mảng chịu trách nhiệm chính | Phần việc của Platform |
|---|---|---|---|
| Thiết kế kiến trúc và tổ chức Data Zones | 15 | DE (zone, mô hình dữ liệu) + **DP** (kiến trúc hạ tầng) | Sơ đồ triển khai, vị trí lưu trữ từng zone (bucket/namespace), chính sách truy cập và lưu giữ theo zone |
| Deploy Docker và cấu hình dịch vụ | 20 | **DP** | Toàn bộ: Compose, image, cấu hình MinIO / Catalog / Spark / Trino / Airflow / Superset, kết nối, bảo mật, healthcheck |
| Xây dựng pipeline Spark / Iceberg | 15 | DE | Cung cấp runtime Spark + Iceberg ổn định (jar, cấu hình, tài nguyên) |
| Truy vấn và Data Quality | 10 | DO (DQ) + **DP** (truy vấn) | Trino truy vấn được Iceberg qua TLS + mật khẩu, phân quyền theo catalog |
| Vận hành, troubleshooting | 10 | DO + **DP** (hạ tầng) | Log hạ tầng, runbook sự cố hạ tầng, sao lưu/khôi phục |
| Tài liệu báo cáo và vấn đáp | 30 | Cả 3 | Chương hạ tầng/triển khai/bảo mật/vận hành hạ tầng và hướng dẫn công cụ mở rộng (Superset) trong báo cáo docx; chuẩn bị vấn đáp |

### 1.2. Checklist kết quả (trang 13) — trạng thái phần Platform

| # | Hạng mục | Yêu cầu | Chủ | Hiện trạng | Còn thiếu |
|---|---|---|---|---|---|
*Cập nhật lúc 06/12/2026, chiều, sau khi chốt bucket `lakehouse` và dựng lại dữ liệu. Mọi mục đều đã kiểm chứng trên Docker.*

| # | Hạng mục | Yêu cầu | Chủ | Hiện trạng | Còn thiếu |
|---|---|---|---|---|---|
| 1 | Infrastructure | Tất cả container cần thiết hoạt động | **DP** | ✅ 19/19 service `healthy` hoặc `Exited (0)`; không container nào bị OOM | — |
| 2 | Object Storage | MinIO có bucket `lakehouse` | **DP** | ✅ Dữ liệu thật nằm ở `s3://lakehouse/`; có versioning, ILM, user ứng dụng `lakehouse-app` tách khỏi root | Đổi mật khẩu root MinIO (đã lộ trong phiên làm việc 06/12) |
| 3 | Data Zones | Có Bronze, Silver, Gold | DE | ✅ Có `bronze`, `silver`, `gold`, `quarantine`, `audit` | — |
| 4 | Table Format | Tạo được bảng Iceberg | DE | ✅ 16/16 bảng khớp DDL; REST catalog `iceberg_catalog_lakehouse` | — |
| 5 | ETL | Spark chạy thành công pipeline | DE | ✅ 4 pipeline `success` (06/12, 05:02–05:25) | — |
| 6 | Query | Trino truy vấn được bảng Iceberg | **DP** | ✅ HTTPS + mật khẩu + `rules.json`. Superset đọc được, bị chặn ghi và chặn Oracle. DAG/script đọc qua `trino_default` (HTTPS); `trino-proxy` đã gỡ 07/12 | — |
| 7 | Data Quality | Kiểm tra null, duplicate, completeness | DE/DO | ✅ 21/21 DQ PASS; 0 khoá mồ côi ở `fact_sales`; SCD2 mỗi khoá 1 dòng hiện hành | — |
| 8 | Incremental | Chạy lại không nhân đôi dữ liệu | DE | ✅ Chạy lại `customers_pipeline`: Bronze được skip, số dòng không đổi | — |
| 9 | Operations | Có log, hướng dẫn xử lý lỗi | DO + **DP** | ⚠️ Có runbook chung (DE/DO) và `docs/platform/van-hanh-platform.md`; sao lưu mọi DB mỗi 24h; log Docker xoay vòng | Runbook theo 4 nhóm lỗi ở trang 12 (G3-3); diễn tập khôi phục (G1-3); dọn log Airflow (G3-1) |
| 10 | Documentation | Tài liệu kiến trúc, triển khai, hướng dẫn công cụ mở rộng | Cả 3 | ⚠️ Nhiều file Markdown | **Chưa có báo cáo docx** (G5) |

### 1.4. Điểm tự chấm (06/12/2026, chiều)

| Tiêu chí | Tối đa | Sáng 06/12 (hệ thống lệch repo) | Hiện tại | Còn mất điểm vì |
|---|---|---|---|---|
| Kiến trúc & Data Zones | 15 | 12 | **13** | Chưa có sơ đồ triển khai hạ tầng trong tài liệu nộp |
| Deploy Docker & cấu hình | 20 | 9 | **17** | Image hết hỗ trợ (`bitnamilegacy/minio`, `tabulario/iceberg-rest`, Superset 3.1); chưa có CI |
| Pipeline Spark/Iceberg | 15 | 13 | **14** | Chưa có bảo trì bảng Iceberg (DE) |
| Truy vấn & Data Quality | 10 | 4 | **9** | — |
| Vận hành, troubleshooting | 10 | 5 | **8** | Chưa diễn tập khôi phục; chưa có runbook theo 4 nhóm lỗi |
| Tài liệu & vấn đáp | 30 | ~8 | **~10** | **Chưa có docx**; chưa có bộ câu hỏi vấn đáp |
| **Tổng** | **100** | **~51** | **~71** | Nếu nộp docx tốt trước 12/12: **~81–86** |

### 1.5. Tiến độ các nhóm việc (mục 4)

| Nhóm | Đã xong | Còn lại |
|---|---|---|
| G1 Nghiệm thu runtime | G1-1 (tạo lại stack, nghiệm thu đầy đủ); G1-4 (chạy đủ `sales_pipeline`, không OOM) | G1-2 script nghiệm thu; G1-3 diễn tập khôi phục |
| G2 Bảo mật & cấu hình | G2-1 user MinIO; G2-2 pin image; G2-3 mật khẩu Valkey; G2-6 tách `bi_net` | G2-4 chặn `SECRET_KEY` rỗng; G2-5 tự tạo kết nối/role Superset; G2-7 hạn chứng chỉ Trino |
| G3 Vận hành | Sao lưu mọi DB (sửa lỗi bỏ sót catalog thật); proxy tự tra lại IP Trino | G3-1, G3-2, G3-3, G3-4 |
| G4 CI/CD | — | G4-1, G4-2 |
| G5 Tài liệu | Phân vùng trách nhiệm (2.4); chốt bucket và runbook Platform | **G5-1, G5-2 (docx), G5-3** |

### 1.3. Yêu cầu khác trong đề bài

- **Công cụ mở rộng của nhóm: Superset (không dùng dashboard).** Các nhóm khác đã giữ Ranger, Airflow + dbt, OpenMetadata, Grafana + Prometheus. Platform **không** thêm các công cụ đó để tránh trùng lặp.
- Khuyến khích CI/CD cho code Python với Airflow + Spark (G4).
- Trang 12 "Muốn lên production": HA/scale, SSO/RBAC/TLS/KMS, Backup/DR + monitoring, CI/CD, catalog, governance. Lab không làm hết được; platform làm phần khả thi và **ghi rõ ranh giới production** trong báo cáo.
- Bảng đánh giá trong `docs/review/danh-gia-ha-tang-2026-12.md` đang dùng 8 tiêu chí tự đặt. Cần đối chiếu lại theo 6 tiêu chí chính thức ở trên (G5-1).

## 2. Phạm vi Data Platform

Theo trang 8: *xây dựng và duy trì nền tảng — kiến trúc, tài nguyên, triển khai Docker; cấu hình Storage, Catalog, Spark, Trino và kết nối hệ thống; quản lý cấu hình, bảo mật, HA và khả năng sẵn sàng. Đầu ra: platform hoạt động, cấu hình triển khai, tài liệu vận hành.*

### 2.1. File thuộc Platform

| Nhóm | File |
|---|---|
| Triển khai | `docker-compose.yml`, `.env.example`, `.gitignore` |
| Image | `infrastructure/airflow/Dockerfile`, `infrastructure/spark/Dockerfile`, `infrastructure/superset/Dockerfile` |
| Storage | `infrastructure/minio/**` |
| Catalog | service `iceberg-rest` trong Compose |
| Query | `infrastructure/trino/**` (catalog, TLS, xác thực, `rules.json`) |
| Sao lưu | `infrastructure/backup/**` |
| Tài liệu | `docs/xac-thuc-trino.md`, `docs/review/**`, `docs/platform/**` |

### 2.2. File thuộc Platform theo vai trò nhưng người khác đã viết — **cần thống nhất trước khi sửa**

| File | Người đã sửa | Lý do thuộc Platform |
|---|---|---|
| `infrastructure/spark/conf/spark-defaults.conf` | DE (8 lần), DP | Cấu hình Spark/catalog |
| `infrastructure/postgres/init/01-init-databases.sh` | DE | Khởi tạo DB metadata |
| `infrastructure/airflow/config/render_db_conn.py` | DE | Kết nối DB của Airflow |
| `infrastructure/superset/superset_config.py` | DE, DO, DP | Cấu hình hạ tầng Superset (DB, Redis, SMTP, bảo mật). Feature flag cảnh báo là của DO |
| `docs/huong-dan-chay-ha-tang.md`, `docs/docker-compose-guide.md`, `docs/dung-may-moi.md`, `docs/lenh-van-hanh-giam-sat.md`, `README.md` | DE, DP | Tài liệu triển khai/vận hành hạ tầng |
| `docs/architecture/technical-architecture.md` mục 3 (hạ tầng) và 11 (phân quyền) | DE | Kiến trúc hạ tầng |

### 2.3. Không thuộc Platform (không sửa)

- **DE:** `src/**` (gồm `src/config/`, `src/sql/ddl/`), `tests/` (trừ `tests/dataops_*`), script nạp dữ liệu Oracle (chưa có trên nhánh), `docs/design/`, `data/`.
- **DE/DO:** `infrastructure/airflow/dags/**`, `infrastructure/airflow/plugins/**`.
- **DO:** `monitoring/` (thay cho `ops_dashboard.py`, `setup_alerts_reports.py` dự kiến ban đầu), `docs/healthcheck_all.py`, `tests/dataops_*`, `docs/KiemThu_Lakehouse_DataOps.xlsx`.

### 2.4. Phân vùng chốt ngày 06/12/2026

Ngày 06/12, nhánh `ngntrongnam` được đưa về `cc20eda` (bản merge code DE). Sau đó **chỉ các file Platform** được lấy lại từ nhánh `backup/truoc-khi-quay-ve-cc20eda-20261206`. Code DE/DO giữ đúng như ở `cc20eda`.

| Vùng | File / thành phần | Platform được làm gì |
|---|---|---|
| **Platform** | `docker-compose.yml`, `.env.example`, `.gitignore`, `infrastructure/{spark,trino,minio,backup,postgres}/**`, `infrastructure/airflow/Dockerfile`, `infrastructure/airflow/config/render_db_conn.py`, `infrastructure/superset/{Dockerfile,superset_config.py}`, `docs/platform/**`, `docs/review/**`, `docs/xac-thuc-trino.md` | Sửa |
| **DE** | `src/**`, `src/config/*.yaml`, `src/sql/ddl/**`, DAG `*_pipeline.py`, `infrastructure/airflow/plugins/**`, `tests/{common,bronze,silver,gold,jobs}`, `docs/architecture/**`, `docs/design/**`, `docs/tong-hop-loi-va-cach-fix.md` | Chỉ đọc. Hạ tầng phải khớp |
| **DO** | `daily_report_dag.py`, `tests/dataops_*`, `src/common/alerting.py`, `infrastructure/superset/{ops_dashboard,setup_alerts_reports}.py`, `docs/*.xlsx`, `docs/healthcheck_all.py` | Chỉ đọc. Hạ tầng phải khớp |
| **Tài liệu chung** | `README.md`, `docs/lenh-van-hanh-giam-sat.md`, `docs/dung-may-moi.md`, `docs/huong-dan-chay-ha-tang.md`, `docs/docker-compose-guide.md`, `docs/luong-superset-chi-tiet.md` | Không sửa. Phần vận hành của Platform nằm ở `docs/platform/van-hanh-platform.md` |
| **Trạng thái vận hành** | Catalog Iceberg, bucket và user MinIO, chứng chỉ, `password.db`, container | Platform vận hành, không xoá dữ liệu |

**Hợp đồng giao tiếp Platform phải giữ đúng cho code DE/DO:**
1. **Spark:**
   - Spark 3.5.5 và Python 3.12 ở cả driver lẫn executor, Iceberg 1.6.1, ojdbc11.
   - Catalog tên `lakehouse`, cấu hình qua `SPARK_CONF_DIR`.
   - Pool `spark` có 1 slot. Connection `spark_default`.
2. **Catalog:**
   - REST catalog `iceberg-rest`.
   - Bucket `lakehouse`, DB catalog `iceberg_catalog_lakehouse`, đúng như repo. Chốt ngày 06/12; lý do ở `van-hanh-platform.md` mục 1.
   - Sao lưu tự động lấy mọi DB nên không bỏ sót.
3. **Trino:**
   - Có hai catalog: `iceberg` và `oracle`.
   - Superset kết nối HTTPS 8443 bằng `superset_service`.
   - DAG/script đọc Trino qua Connection `trino_default` (HTTPS, `airflow_service`). `trino-proxy` đã gỡ ngày 07/12.
4. **Biến môi trường Airflow:** `ORACLE_APP_USER*`, `AIRFLOW_ALERT_EMAIL_TO`, SMTP Mailpit, `TRINO_CA_CERT`, `AIRFLOW_CONN_TRINO_DEFAULT`.
5. **Superset:** Celery dùng Valkey có mật khẩu (`REDIS_PASSWORD`). Các script Alerts & Reports của DO chạy không cần sửa.

## 3. Đã làm (nhánh `ngntrongnam`, chưa push)

Ngày 06/12, nhánh được đưa về `cc20eda` (code DE/DO). Sau đó chỉ các file Platform được áp lại lên trên:

| Commit | Nội dung | Trạng thái kiểm chứng |
|---|---|---|
| `d7e9df1` | Khôi phục toàn bộ cấu hình Platform từ nhánh backup: Trino `rules.json` + TLS + mật khẩu, `trino-proxy`, Valkey có mật khẩu, user MinIO, jar có sẵn trong image, `mem_limit`, healthcheck, `pg-backup` sao lưu mọi DB | ✅ Đã chạy trên Docker |
| `0e0d93e` | Chốt bucket `lakehouse`; `trino-proxy` tự tra lại IP Trino | ✅ 4 pipeline, DQ, Superset, `daily_report`, thử khởi động lại Trino |

Các commit cũ (`085b1b2` … `0e802d8`) còn ở nhánh `backup/truoc-khi-quay-ve-cc20eda-20261206`; nội dung Platform của chúng đã nằm trong `d7e9df1`.

## 4. Kế hoạch triển khai

Mỗi việc: một commit, có tiêu chí xong và rollback (`git revert <commit>` + `docker compose up -d <service>` nếu không ghi khác).

### G1 — Nghiệm thu runtime (06/12) · checklist 1, 2, 4, 6

| ID | Việc | File | Xong khi |
|---|---|---|---|
| G1-1 | Recreate stack với toàn bộ thay đổi; chạy lại `init-auth.sh` có `airflow_service` | — | `docker compose ps -a` mọi service `healthy`/`Exited (0)` |
| G1-2 | Script nghiệm thu hạ tầng `infrastructure/scripts/platform_check.py` (Python, chỉ đọc; bản đầu dự kiến viết bằng PowerShell): health từng service, bucket + versioning, REST `/v1/config`, Spark có worker ALIVE, Trino `SHOW CATALOGS`, phân quyền (`INSERT` vào Oracle bị từ chối), Superset `/health`, bản sao lưu < 36h, chứng chỉ Trino còn hạn > 30 ngày. Bổ sung, không thay `docs/healthcheck_all.py` của DO | file mới | Script in PASS/FAIL, exit 0 khi đạt |
| G1-3 | Diễn tập khôi phục `pg_dump` vào Postgres tạm, ghi biên bản | `docs/platform/` | Biên bản có thời gian khôi phục |
| G1-4 | Chạy `sales_pipeline` để đo RAM thực tế, chỉnh `mem_limit` nếu có OOM | `docker-compose.yml` | Không container nào `OOMKilled=true` |

### G2 — Bảo mật và cấu hình (07–08/12) · tiêu chí "Deploy Docker và cấu hình"

| ID | Việc | Tương thích DE/DO | Rủi ro |
|---|---|---|---|
| G2-1 | MinIO: user ứng dụng riêng + policy chỉ trên bucket `lakehouse`; root chỉ dùng cho console/quản trị. Sửa `init-minio.sh`, `x-s3-env`, `.env.example` | Code DE không đọc key trực tiếp (đi qua `AWS_*`) | Trung bình: giữ root key song song tới khi nghiệm thu xong |
| G2-2 | Pin image: `mailpit` theo tag cố định, ghi digest cho mọi image; ghi rõ image hết hỗ trợ (`bitnamilegacy/minio`, `tabulario/iceberg-rest`, Superset 3.1) vào báo cáo — **không** nâng version trước hạn nộp | Không đổi | Thấp |
| G2-3 | Redis đặt mật khẩu; URL broker/result trong `superset_config.py` đọc từ biến môi trường | Cảnh báo Superset của DO dùng chung Celery: kiểm tra lại sau khi đổi | Thấp, *cần thống nhất file* |
| G2-4 | Superset: dừng khởi động khi `SECRET_KEY` rỗng/mặc định; xác nhận với DO trước khi tắt `ENABLE_TEMPLATE_PROCESSING` | Hỏi DO | Thấp, *cần thống nhất file* |
| G2-5 | Superset (công cụ mở rộng): tự động tạo kết nối Trino (`superset_service` + CA) và role `DE_Custom` / `Analyst_Custom` theo Luồng 2 của `docs/luong-superset-chi-tiet.md`, chạy trong `superset-init` | Bổ sung, không đụng script cảnh báo của DO | Trung bình |
| G2-6 | Tách mạng: `data_net` (Oracle, MinIO, Postgres, REST, Spark, Airflow, Trino) và `bi_net` (Superset, Redis, Mailpit, Trino, Postgres) | Airflow vẫn thấy mọi service nó gọi | Trung bình |
| G2-7 | Kiểm tra hạn chứng chỉ Trino + runbook gia hạn | — | Thấp |

### G3 — Vận hành và khả năng sẵn sàng (08–09/12) · tiêu chí "Vận hành, troubleshooting"

| ID | Việc | Xong khi |
|---|---|---|
| G3-1 | Service dọn log task Airflow cũ hơn 30 ngày (sidecar giống `pg-backup`, không sửa DAG) | Log cũ bị xoá, có healthcheck |
| G3-2 | Spark event log + Spark History Server (xem lại job đã chạy xong khi điều tra lỗi) | UI history mở được, job cũ hiện đủ stage |
| G3-3 | Runbook hạ tầng `docs/platform/runbook-ha-tang.md` theo đúng 4 nhóm lỗi trang 12 (port bị chiếm, thiếu RAM/disk, sai volume/permission, Trino không nối catalog/S3) + khởi động/dừng, đổi mật khẩu, gia hạn chứng chỉ, khôi phục | Mỗi lỗi có triệu chứng → lệnh kiểm tra → cách sửa |
| G3-4 | Bảng sizing tài nguyên (RAM/CPU/disk tối thiểu, đo thực tế) | Có trong runbook và báo cáo |

### G4 — CI/CD (09/12) · khuyến khích trong đề bài

| ID | Việc | Ghi chú |
|---|---|---|
| G4-1 | `.github/workflows/platform-ci.yml` (remote hiện là GitHub): `docker compose config` với `.env.example`, `shellcheck` cho script, `hadolint` cho Dockerfile, build 3 image | Thuộc Platform |
| G4-2 | Job `pytest` chạy test sẵn có của DE (không sửa test) | Hạ tầng CI là Platform, nội dung test là của DE |

### G5 — Tài liệu và vấn đáp (10–11/12) · 30 điểm

| ID | Việc |
|---|---|
| G5-1 | Đối chiếu lại `docs/review/danh-gia-ha-tang-2026-12.md` theo 6 tiêu chí chính thức và checklist 10 mục; tách điểm phần Platform |
| G5-2 | Viết các chương Platform cho báo cáo **docx** chung (dùng skill `docx`): kiến trúc hạ tầng và triển khai; cấu hình dịch vụ; bảo mật; sao lưu/khôi phục; vận hành hạ tầng; hướng dẫn Superset (triển khai, kết nối Trino, RBAC); ranh giới production. Thống nhất mẫu docx với trưởng nhóm |
| G5-3 | Bộ câu hỏi vấn đáp: phần Platform + kiến thức chéo 3 mảng (trang 14: Lake vs Warehouse vs Lakehouse, Bronze/Silver/Gold, Spark vs Trino vs Iceberg, đọc log, chạy lại an toàn) |

### Lịch

| Ngày | Việc |
|---|---|
| 06/12 | G1 |
| 07–08/12 | G2 |
| 08–09/12 | G3, G4 |
| 10–11/12 | G5, gửi phần bàn giao cho DE/DO |
| 12/12 | Nộp docx |

Nếu thiếu thời gian, thứ tự ưu tiên giữ lại: G1 → G5 → G3-3 → G2-1/G2-5 → phần còn lại (G5 chiếm 30 điểm; G1 quyết định checklist 1, 2, 6).

## 5. Ngoài phạm vi (ghi vào báo cáo là hướng production)

HA/scale trên Kubernetes, SSO, KMS, mã hoá at-rest cho MinIO, giám sát bằng Prometheus/Grafana (công cụ của nhóm khác), Ranger, OpenMetadata, nâng cấp Superset/MinIO/REST catalog lên bản còn hỗ trợ.

## 6. Bàn giao cho DE và DO (Platform đã chuẩn bị phần hạ tầng)

| Việc | Chủ | Vì sao | Platform đã cung cấp |
|---|---|---|---|
| **07/12: Platform đã gỡ `trino-proxy`.** `daily_report_dag.py` (đang tắt) vẫn gọi Trino bằng HTTP không mật khẩu nên **sẽ lỗi nếu bật lên**. DO có thể bỏ DAG này (đang viết DAG khác), hoặc DAG mới nào cần đọc Trino thì dùng lối HTTPS. Nhờ DO sửa các comment còn nhắc proxy trong `sales_pipeline.py`, `full_pipeline_dag.py`, `docs/luong-superset-chi-tiet.md` | DO | Bớt một đường HTTP không mật khẩu | Connection `trino_default` (HTTPS 8443, `airflow_service`), CA tại `TRINO_CA_CERT`, thư viện `trino` trong image. Mẫu code: `TRINO_TRONG_CONTAINER` trong `infrastructure/scripts/platform_check.py`; hướng dẫn: `van-hanh-platform.md` mục 4 |
| 3 DAG `dataops_task1` (`bronze_ingestion_test`, …) gọi `--config` và script DE đã xoá. Cả 9 DAG đang tạm dừng | DO (+ trưởng nhóm) | Không chạy theo lịch | Hạ tầng sẵn sàng; bật lại DAG là quyết định của nhóm |
| Bảo trì bảng Iceberg (`expire_snapshots`, `rewrite_data_files`, `rewrite_manifests`) và TBLPROPERTIES dọn metadata | DE | Snapshot và file nhỏ tăng mãi, MinIO đầy dần | Pool `spark`, runtime Spark. Mẫu job + test: commit `236ca55` |
| Nối cảnh báo Telegram/Slack (`common/alerting.py`) vào `DAG_ARGS` | DO | Hiện chỉ có email | SMTP Mailpit |
| MERGE theo khoảng partition, lệch lịch 3 DAG master, `lookback` watermark, theo dõi file CSV đã nạp | DE | Hiệu năng và dữ liệu đúng (báo cáo P2) | — |
| `spark.sql.shuffle.partitions` (200 → 8–16) | DE + DP | File thuộc Platform nhưng ảnh hưởng hiệu năng job DE | Đợi DE đồng ý rồi DP sửa |

## 7. Cần quyết định

1. Xác nhận các file ở mục 2.2 thuộc Platform (hoặc chỉ ra file nào không).
2. CI chạy trên GitHub (remote hiện tại) hay GitLab công ty (trang 10 nhắc GitLab).
3. Ai giữ bản docx chung, Platform gửi chương riêng hay sửa trực tiếp.
4. Bảo trì Iceberg: giao DE (theo trang 8 "tối ưu xử lý") hay để Platform làm dưới dạng vận hành lưu trữ.

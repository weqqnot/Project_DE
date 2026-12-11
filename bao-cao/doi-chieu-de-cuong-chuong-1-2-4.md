# Đối chiếu đề cương chương 1, 2, 4 với mã nguồn

Ngày khảo sát: 10/12/2026.
Phạm vi đã đọc trực tiếp: `src/config/*.yaml`, `src/ingestion/bronze_ingestor.py`, `src/common/{watermark,iceberg_writer,dq,dq_audit,ddl,spark_session,run_audit}.py`, `src/transform/silver_runner.py` + `tables/*`, `src/serving/gold_runner.py` + `tables/*`, toàn bộ DDL `src/sql/ddl/`, DAG `full_pipeline_dag` / `bronze` / `silver` / `gold` + plugin, `docker-compose.yml`, `spark-defaults.conf`, catalog/rules Trino, `dang_ky_trino_superset.py`, README, `docs/architecture/technical-architecture.md`, `docs/platform/ban-do-ha-tang.md`, `docs/luong-superset-chi-tiet.md`.

Nhãn dùng khi viết báo cáo:

| Nhãn | Ý nghĩa |
|---|---|
| **[ĐÃ TRIỂN KHAI]** | Có trong mã nguồn / cấu hình, logic đã kiểm tra nội dung (không suy từ tên file) |
| **[THIẾT KẾ]** | Có trong yaml/DDL/tài liệu nhưng chưa thấy luồng chạy tương ứng |
| **[ĐỀ XUẤT]** | Chưa có trong mã nguồn |
| `[CẦN XÁC MINH]` | Chưa đủ căn cứ trong repo |
| `[CẦN BỔ SUNG MINH CHỨNG]` | Logic đã có, thiếu ảnh/số liệu thực nghiệm cho báo cáo |

Ràng buộc công nghệ đã xác nhận **không** có trong mã nguồn: dbt, Polaris, PyIceberg. Spark làm ingestion + transform; Trino làm truy vấn; Iceberg REST Catalog (`tabular`/image iceberg-rest) + PostgreSQL metadata.

---

## A. Hiện trạng kỹ thuật đã xác minh (nguồn cho chương 4)

### A.1. Hạ tầng và catalog

- 19 service trong `docker-compose.yml`: `oracle-db`, `minio`, `minio-init`, `postgres`, `pg-backup`, `iceberg-rest`, `spark-master`, `spark-worker`, `trino`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `airflow-log-cleanup`, `superset-init`, `superset`, `redis`, `superset-worker`, `superset-beat`, `mailpit`. Không còn `nginx` / `trino-proxy`.
- Spark catalog tên `lakehouse` → REST `http://iceberg-rest:8181`, S3FileIO, MinIO `http://minio:9000`. Trino catalog tên `iceberg`, cùng REST, warehouse `s3://lakehouse/`.
- Spark 3.5.5, Iceberg 1.6.1, ojdbc11 23.4, Airflow 2.9.3, Superset 3.1.0, Postgres 16, Oracle XE 21-slim, Trino (một nút, HTTPS 8443 / cổng máy 8082).
- PostgreSQL: metadata Iceberg + Airflow + Superset (3 database).
- Trino còn catalog `oracle` (JDBC) để đối chiếu nguồn; `rules.json`: `superset_service` và `airflow_service` chỉ đọc `iceberg`, không vào `oracle`.

### A.2. Nguồn và đối tượng

Bốn thực thể: `customers`, `stores`, `products`, `sales`. Mỗi thực thể **một bảng Bronze**, Oracle và CSV ghi chung, phân biệt `_source_system`. Schema Oracle `LAKEHOUSE`. CSV: `data/<thư mục>/YYYY-MM-DD.csv`. CSV không có `is_deleted` → hằng `false` trong yaml.

Dữ liệu nguồn **không** nằm trong Git. `[CẦN BỔ SUNG MINH CHỨNG]` mọi số dòng, kỳ dữ liệu, thời gian chạy.

### A.3. Quy ước Iceberg

| Chủ đề | Sự thật | Nguồn |
|---|---|---|
| Namespace | `bronze`, `silver`, `gold`, `quarantine`, `audit` | yaml + DDL |
| Tạo bảng | DDL tay `src/sql/ddl/<tầng>/<bảng>.sql`, `{table}` placeholder; `CREATE TABLE IF NOT EXISTS` + đồng bộ `TBLPROPERTIES`; đổi cột phải `ALTER` tay | `ddl.py` |
| Định dạng | `format-version = 2` mọi bảng | DDL |
| Phân vùng | Bronze: `days(_ingested_at)`; Silver chỉ `sales` `months(order_date)`; Gold `fact_sales` `months(order_date)`; Quarantine `days(_quarantined_at)`; `dq_check_results` `days(checked_at)`; dim/agg/audit run log không phân vùng | DDL |
| Ghi Gold | `copy-on-write` cho merge/update/delete cả 6 bảng Gold | DDL gold |
| Snapshot | Mỗi ghi một snapshot; lỗi Silver/Gold: `rollback_to_snapshot`, bảng rỗng thì `DELETE` | `iceberg_writer.rollback_table` |
| Khóa thay thế | SHA-256 `_source_system \| mã`; cửa hàng Online (mã 0) id chung `sha2("ONLINE")`; `sales_line_id = sha2(nguồn\|số đơn\|dòng)`; `order_id = sha2(nguồn\|số đơn)`; `date_key` INT `yyyyMMdd` | `transform/tables/*`, `dim_date.py` |
| Truy vết lô | `_batch_code` = Airflow `run_id`, `_batch_id` UUID; `audit.etl_run_log` | `run_audit.py` |
| Mã thoát | 0 thành công; 99 Bronze không có dữ liệu mới → Skipped; 3 lỗi DQ mức bảng → Failed không retry | `spark_job_operator.py` |

### A.4. Watermark (không có bảng trạng thái riêng)

| Chặng | Cột mốc | Lấy từ đâu | Điều kiện đọc |
|---|---|---|---|
| Oracle → Bronze | `updated_at` nguồn | `max` trên `bronze.*` với `_source_system='oracle'` | `updated_at > TO_TIMESTAMP(mốc)`; chưa có mốc → cả bảng |
| CSV → Bronze | `_file_date` từ tên file | `max(_file_date)` `_source_system='csv'` | file ngày > mốc |
| Bronze → Silver | `_ingested_at` | `max` theo nguồn, gộp **Silver + Quarantine** của đúng bảng | từng nguồn so mốc riêng |
| Silver → Gold fact | `_silver_updated_at` | `max` trên `gold.fact_sales` | `>` mốc |
| Dim / agg Gold | không dùng mốc | tính lại toàn bộ, `subtract` rồi MERGE dòng khác | — |

Rollback bảng đích thì mốc tự lùi.

### A.5. Full / Incremental (đúng như code)

- **Không** có công tắc full load runtime. `load_mode` trong yaml chỉ ghi nhật ký (`incremental` / `reload`).
- Lần đầu một nguồn (chưa có mốc): đọc hết, `overwrite` **chỉ** `_source_system` đó. Lần sau: `append`.
- Xử lý lại `--from-date/--to-date` **chỉ Bronze**: khoảng phải `to_date <= mốc`, luôn `append`, audit `load_mode=reload`. Silver/Gold nhận lại vì mốc là thời điểm nạp, không phải ngày nghiệp vụ.
- Không dùng `airflow dags backfill` cho đúng ngày nghiệp vụ (ghi rõ trong DAG).

### A.6. Bronze — các bước `load_table`

1. Tạo bảng từ DDL. 2. Lấy mốc theo nguồn. 3. Đọc Oracle JDBC hoặc CSV. 4. Ánh xạ cột + ép kiểu + metadata. 5. Ghi Iceberg. 6. `etl_run_log`.

- Oracle: JDBC, `fetchsize 10000`, `sessionInitStatement` NLS timestamp; customers 4 partition / sales 8 partition theo `updated_at` (MIN/MAX truy vấn phụ).
- CSV: mọi cột string; file sai tên bỏ qua có warning; `_source_file`, `_file_date` từ `_metadata.file_name`.
- Ép kiểu thất bại → NULL, **chỉ cảnh báo**, không loại dòng.
- Metadata: `_ingested_at, _batch_code, _batch_id, _source_system, _source_file, _file_date`.
- Airflow: Oracle rồi CSV cùng bảng (tránh xung đột ghi Iceberg). `trigger_rule=all_done`: Oracle lỗi/skip thì CSV vẫn chạy.

### A.7. Silver — 8 bước `BaseSilver.run`

1. Tạo Silver + Quarantine. 2. Đọc Bronze mới + `_natural_key` / `_raw_payload`. 3. `transform()`. 4. Tách lỗi theo `rules`. 5. Dedup `row_number` theo `updated_at, _ingested_at` desc, hòa theo `_source_system`. 6. MERGE. 7. DQ-06/07/08 trên khóa vừa ghi. 8. Quarantine **sau cùng**. Lỗi bước 6–8 → rollback Silver.

| Bảng | SCD | Làm sạch / dẫn xuất | Luật dòng |
|---|---|---|---|
| customers | 2 | TRIM; gender Male/Female/Unknown; city initcap; zip LPAD theo nước; Napoli thiếu state_code → NA | DQ-01 `customer_code`, `name` |
| stores | 2 | Online mã 0 hoặc country=Online; diện tích Online=0; `store_type`, `store_name`, tier SMALL/MEDIUM/LARGE | DQ-01 mã/quốc gia/bang; DQ-02 cửa hàng vật lý diện tích null hoặc ≤0 |
| products | 2 | DECIMAL(18,2); margin, margin_pct, price_tier BUDGET/MID_RANGE/PREMIUM | DQ-01 8 cột; DQ-02 giá ≤0, giá vốn <0; DQ-03 giá vốn > giá bán |
| sales | 1 | `sales_line_id`, `order_id`, kênh, ngày giao hiệu lực, `delivery_days`, `delivery_status`; tra FK trên **is_current** master | DQ-01 7 cột; DQ-02 quantity ≤0; DQ-05 mã không tồn tại |

- SCD1 sales: MERGE theo `sales_line_id`, cập nhật khi `source.updated_at >= target.updated_at`.
- SCD2: `valid_from = coalesce(updated_at, _ingested_at)`; gộp timeline khóa liên quan; bỏ phiên bản trùng `tracked_columns` với bản liền trước; `valid_to = lead(valid_from)`; MERGE `(key, valid_from)`. Phiên bản đến trễ vẫn chèn đúng chỗ.
- **DQ-04** khai báo trong `dq_rules.yaml` nhưng **không bảng nào gắn luật** → [THIẾT KẾ] / [ĐỀ XUẤT].
- Quarantine: 1 bảng `quarantine.silver_rejects`; `_retry_status` luôn `PENDING` → xử lý lại dòng lỗi **[ĐỀ XUẤT]**.
- Phụ thuộc: sales không chạy nếu customers/stores/products lỗi.

### A.8. Gold — 5 bước `BaseGold.run`

| Bảng | Grain | PK | Ghi | DQ-08 |
|---|---|---|---|---|
| dim_date | 1 ngày | `date_key` | upsert; năm MIN(open, order) → MAX(order)+2 năm | không |
| dim_customers | 1 khách bản hiện tại | `customer_id` | upsert; thêm age, age_group theo ngày chạy | silver.customers `is_current` theo nguồn |
| dim_stores | 1 cửa hàng bản hiện tại | `store_id` | upsert; is_online, store_age_years, cờ open_date mặc định 2010-01-01 | như trên |
| dim_products | 1 SKU bản hiện tại | `product_id` | upsert; giữ SKU chưa bán / xóa mềm | như trên |
| fact_sales | 1 dòng hàng | `sales_line_id` | merge incremental; giá theo **ngày đặt** từ SCD2 products; chụp giá lần đầu (preserve); measure = qty × giá đã chụp khi UPDATE | silver.sales: dòng + SUM(quantity) theo nguồn, **BLOCKER** |
| agg_customer_segment | 1 khách | `customer_id` | upsert sau fact; VIP top 10% doanh thu cùng nguồn; REGISTERED_ONLY / VIP / ONE_TIME / REPEAT | silver.customers `is_current` |

Dim Gold = SCD1 từ `is_current` Silver. Lịch sử chỉ ở Silver.

Thứ tự Airflow: 4 dim (song song) → fact_sales → agg_customer_segment.

Lỗi ghi → rollback. `raise_if_failed`: ERROR và BLOCKER cùng làm task fail (chưa phân biệt hành vi).

### A.9. Điều phối và khai thác

- Master `full_pipeline_DAG` `@daily`  (DAG_ARGS, catchup=False, max_active_runs=1): bronze >> silver >> gold. DAG con `schedule=None`, `wait_for_completion`.
- Pool `spark` 1 slot. Email Mailpit.
- DAG cũ `*_pipeline.py` vẫn trong repo, README yêu cầu **tắt**.
- Superset: database `Trino - Iceberg`, URI `trino://superset_service@trino:8443/iceberg`, Expose SQL Lab. Script `dang_ky_trino_superset.py`.
- Role/RBAC chi tiết trên giao diện Superset: `[CẦN XÁC MINH]` trong mã nguồn (tài liệu `luong-superset` mô tả Admin/DE_Custom/Analyst_Custom).

---

## B. Bảng đối chiếu đề cương ↔ nội dung viết

### Chương 1 — Bài toán và mục tiêu (3 trang)

Câu hỏi: **Vì sao cần hệ thống?** Không mô tả giải pháp kỹ thuật chi tiết.

| Mục | Trang | Viết gì | Minh chứng | Không viết | Thiếu |
|---|---|---|---|---|---|
| **1.1 Bối cảnh, hiện trạng, hạn chế** | 1,5 | Chuỗi bán lẻ đa quốc gia; nhu cầu phân tích bán hàng, giá tại thời điểm bán, lịch sử danh mục, phân khúc khách. Hiện trạng: Oracle giao dịch (4 bảng, có `updated_at`/`is_deleted`, không PK/FK/NOT NULL) + CSV xuất ngày (không `is_deleted`). Hạn chế: hai nguồn tách, không đồng bộ, chất lượng (chuỗi, zip, giới tính, ngày mặc định), không giữ lịch sử giá, khó truy vấn thống nhất, khó kiểm soát lô. | `bronze_tables.yaml`, DDL bronze, architecture §1.1 | Iceberg, Spark, watermark, DAG | Số liệu khối lượng `[CẦN BỔ SUNG MINH CHỨNG]`. Không bịa số dòng/thời gian. Nếu không đo được: một câu “quy mô vận hành không đưa vào báo cáo vì dữ liệu nguồn không nằm trong repo” |
| **1.2 Mục tiêu, phạm vi, yêu cầu nghiệp vụ** | 1,5 | Mục tiêu: thu thập hai nguồn, chuẩn hóa+cách ly lỗi, lịch sử danh mục, star schema, cổng SQL. Phạm vi: 4 thực thể, 3 tầng + quarantine + audit, lab Docker, khai thác SQL Lab. Ngoài phạm vi: CDC realtime, dbt, dashboard BI đầy đủ, masking PII tự động, replay quarantine, HA production. Yêu cầu nghiệp vụ: doanh thu theo giá ngày bán; SCD danh mục; phân khúc; cập nhật định kỳ và biết mốc; tự viết SQL/xuất CSV. Đầu ra: bảng Gold, audit, quarantine. | `gold_tables.yaml`, `fact_sales.py`, `agg_customer_segment.py`, README | YC kỹ thuật YC1–YC8 (để 2.1) | — |

Gộp các mục 1.3–1.5 cũ (nếu có) vào 1.1–1.2.

### Chương 2 — Thiết kế kiến trúc (7 trang)

Câu hỏi: **Hệ thống thiết kế thế nào? Thành phần phối hợp ra sao?** Không đi thuật toán xử lý.

| Mục | Trang | Viết gì | Hình / bảng | Không viết | Ghi chú |
|---|---|---|---|---|---|
| **2.1 Yêu cầu, nguyên tắc, Lakehouse** | 1 | Yêu cầu kiến trúc: mở rộng khai báo bảng, catalog tập trung, nhất quán Spark–Trino, chất lượng có cổng, khai thác SQL. Nguyên tắc: tách lưu trữ/xử lý/truy vấn; Medallion; idempotent; truy vết. Định hướng Lakehouse Iceberg + Medallion. | Bảng 2.1 yêu cầu kỹ thuật; Bảng 2.2 nguyên tắc | Chi tiết MERGE/SCD | 1 câu watermark là nguyên tắc, chi tiết ở 4.1 |
| **2.2 Kiến trúc tổng thể** | 2 | Sơ đồ: nguồn → Airflow/Spark → Iceberg REST + MinIO + Postgres → Trino → SQL Lab. 19 service; mạng `lakehouse_net`/`bi_net`. Vai trò nhóm: nguồn, xử lý, lưu trữ, metadata, điều phối, khai thác. Tương tác: spark-submit client, JDBC Oracle, S3 MinIO, REST catalog. Spark `lakehouse` / Trino `iceberg` cùng catalog. | **Hình 2.1** kiến trúc logic | 8 bước Silver, grain fact | Sửa: 19 service, không nginx |
| **2.3 Lựa chọn công nghệ** | 1,5 | **Một bảng**: Thành phần \| Công nghệ \| Vai trò \| Lý do. Dòng: Oracle, CSV, Spark, Iceberg, REST Catalog, MinIO, Postgres, Airflow, Trino, Superset. Có thể thêm JDBC ojdbc11, Mailpit (vận hành). Lý do gắn yêu cầu 2.1, không lý thuyết dài. | Bảng 2.3 | Phiên bản dài dòng; công cụ không có (dbt, Polaris) chỉ 1 câu loại trừ | Cột Vai trò ngắn vì 2.2 đã mô tả; 2.3 tập trung **lý do** |
| **2.4 Medallion, E2E, điểm kiểm soát** | 2,5 | Mục tiêu Bronze (thô có schema, append, metadata nguồn) / Silver (sạch, SCD, quarantine) / Gold (star + agg). Sơ đồ luồng một ngày: Oracle+CSV → bronze.* → silver.* (+ rejects) → gold.* → Trino → SQL Lab. Trách nhiệm từng tầng **mức vai trò**, không thuật toán. Điểm kiểm soát: ép kiểu Bronze; luật dòng + DQ bảng Silver/Gold; audit; snapshot rollback; mã thoát Airflow. | **Hình 2.2** luồng E2E; Bảng 2.4 vai trò tầng; Bảng 2.5 điểm kiểm soát | 8 bước, ví dụ SCD2, công thức giá | DQ chi tiết luật gắn bảng → 4.3; danh mục DQ đầy đủ nếu có ch.5 thì để ch.5 |

### Chương 4 — Data Pipeline (18 trang)

Câu hỏi: **Pipeline thiết kế và triển khai thế nào?** Không lặp kiến trúc tổng thể.

| Mục | Trang | Cấu trúc đề xuất | Hình / bảng / ví dụ | Trạng thái | Minh chứng thiếu | Tránh trùng |
|---|---|---|---|---|---|---|
| **4.1 Thiết kế chung** | 2,5 | 4.1.1 Các giai đoạn và hợp đồng vào/ra. 4.1.2 Full vs incremental vs reload. 4.1.3 Watermark từng chặng. 4.1.4 Quy ước catalog/namespace/table, schema, partition, CoW, snapshot/rollback. | Bảng 4.1 chặng; Bảng 4.2 watermark; Bảng 4.3 quy ước Iceberg | ĐÃ TRIỂN KHAI | — | Không Hình 2.1; không chi tiết JDBC/CSV |
| **4.2 Oracle/CSV → Bronze** | 4 | 4.2.1 Một bảng / thực thể, yaml+DDL. 4.2.2 Đọc Oracle (lọc mốc, partition JDBC). 4.2.3 CSV theo tên file. 4.2.4 Ánh xạ, ép kiểu, metadata. 4.2.5 Ghi overwrite-theo-nguồn / append; reload; mã 99. | **Hình 4.1** bước nạp 1 bảng; Bảng 4.4 ánh xạ ví dụ `sales`; Bảng 4.5 cột metadata | ĐÃ TRIỂN KHAI | Ảnh `etl_run_log` 1 lô nạp | Cách bấm Trigger Airflow → ch.5 nếu có; 4.2 chỉ ràng buộc job |
| **4.3 Bronze → Silver** | 5 | 4.3.1 Tám bước. 4.3.2 Đọc tăng dần (mốc Silver+Quarantine). 4.3.3 Làm sạch theo bảng. 4.3.4 Surrogate key + DQ-05. 4.3.5 Dedup + MERGE SCD1. 4.3.6 SCD2 (timeline, late arrival). 4.3.7 Quarantine, thứ tự ghi, rollback, phụ thuộc sales. | **Hình 4.2** luồng Silver (1 bảng Bronze oracle\|csv, không 2 khối Bronze); Bảng 4.6 quy tắc sạch; Bảng 4.7 ví dụ SCD2 trước/sau | ĐÃ TRIỂN KHAI; replay quarantine ĐỀ XUẤT; DQ-04 THIẾT KẾ chưa dùng | Test SCD2 hoặc 1 khách nhiều phiên bản | Không liệt kê hết DQ như sổ tay; gắn luật vào bảng |
| **4.4 Silver → Gold** | 4,5 | 4.4.1 Star + agg. 4.4.2 Grain, BK/SK/FK. 4.4.3 Dimension SCD1. 4.4.4 Fact: incremental, giá ngày đặt, chụp giá, measure. 4.4.5 Phân khúc. 4.4.6 upsert/merge, DQ-06/08, thứ tự chạy. | **Hình 4.3** ERD Gold (có `agg_customer_segment`, không nhét segment vào dim_customers); Bảng 4.8 grain/khóa; Bảng 4.9 ví dụ giá theo ngày đặt | ĐÃ TRIỂN KHAI | Ảnh đối soát Gold–Silver hoặc SQL Lab | Chi tiết vận hành DQ dashboard → ch.5 |
| **4.5 Trino + SQL Lab** | 2 | 4.5.1 Trino đọc Iceberg REST + MinIO; HTTPS; quyền catalog. 4.5.2 Superset nối `iceberg`, SQL Lab, saved query, export CSV. 4.5.3 3–4 truy vấn nghiệp vụ trên **Gold** (doanh thu/lợi nhuận theo tháng–ngành; cửa hàng theo quy mô; phân khúc; time travel `$snapshots` nếu cần). 4.5.4 Đánh giá: grain fact đủ, dim hiện tại, lịch sử giá nhờ Silver SCD2. | Bảng 4.10 truy vấn mẫu; 1 ảnh SQL Lab | ĐÃ TRIỂN KHAI | Ảnh kết quả query; RBAC Superset CẦN XÁC MINH | Cảnh báo Celery/Mailpit, dashboard ops → ch.5 |

Tổng 2,5+4+5+4,5+2 = **18 trang**.

---

## C. Nội dung có thể viết / thiếu minh chứng / trùng lặp

### Có thể viết ngay (đủ căn cứ code)

Toàn bộ logic 4.1–4.4, kiến trúc 2.1–2.4, mục tiêu 1.2, hiện trạng nguồn 1.1 (không số liệu). Vai trò Trino/Superset 4.5.1–4.5.2. Truy vấn mẫu soạn từ DDL Gold, **không** kèm kết quả số.

### Thiếu minh chứng (đánh dấu trong báo cáo)

| Hạng mục | Cách xử lý khi viết |
|---|---|
| Khối lượng dữ liệu, thời gian job, tỷ lệ lỗi | Không bịa. `[CẦN BỔ SUNG MINH CHỨNG]` hoặc bỏ bảng quy mô |
| Ảnh SQL Lab, `etl_run_log`, lịch sử SCD2 thật | Chèn chỗ trống / caption “minh chứng vận hành” |
| Role Superset DE_Custom / Analyst_Custom | `[CẦN XÁC MINH]` nếu không tìm thấy script tạo role |
| Oracle init schema trong repo | Thư mục `infrastructure/oracle` không có file; schema suy từ yaml đọc `CUSTOMERS`… `[CẦN XÁC MINH]` DDL Oracle gốc |

### Nguy cơ trùng — phân định cứng

| Chủ đề | Ch1 | Ch2 | Ch4 |
|---|---|---|---|
| Nguồn Oracle/CSV | Hiện trạng, hạn chế | Vai trò khối nguồn | Cách đọc JDBC/file, mốc |
| Medallion | Nhu cầu 3 giai đoạn (1 câu) | Mục tiêu tầng + điểm kiểm soát | Thuật toán từng tầng |
| Watermark | — | Nguyên tắc 1 câu | Bảng mốc + hành vi first/reload |
| SCD2 | Nhu cầu lịch sử giá/danh mục | Silver giữ lịch sử | Thuật toán + ví dụ |
| DQ | Hạn chế chất lượng nguồn | Cổng kiểm soát | Luật × bảng, quarantine, rollback |
| Airflow | Cập nhật định kỳ (nghiệp vụ) | Điều phối, pool, DAG cha | Mã thoát, thứ tự task theo phụ thuộc dữ liệu |
| Iceberg | — | Catalog + MinIO | Partition, CoW, snapshot job |
| Superset | Tự truy vấn SQL | Cổng khai thác | SQL Lab + câu SQL Gold |
| Snapshot | — | Mỗi ghi một phiên bản | Rollback khi job lỗi |

Chương 5 (nếu viết sau): DAG chi tiết, retry, runbook, dashboard DQ, compaction, alert — **không** đưa vào 1/2/4 ngoài một câu dẫn chiếu.

---

## D. Sơ đồ, bảng, vị trí hình

| Mã | Loại | Chèn tại | Nội dung bắt buộc | File hiện có |
|---|---|---|---|---|
| Hình 2.1 | Kiến trúc | 2.2 | Nguồn, Spark, Iceberg REST, MinIO, Postgres, Airflow, Trino, SQL Lab; không nginx | vẽ mới / sửa ch2 |
| Hình 2.2 | Luồng E2E | 2.4 | Oracle/CSV → Bronze → Silver (+Quarantine) → Gold → Trino → SQL Lab; Audit bên cạnh | vẽ mới |
| Hình 4.1 | Bước Bronze | 4.2 | 6 bước load_table | `bao-cao/hinh/hinh-4-1-bronze.png` — rà lại khớp code |
| Hình 4.2 | Luồng Silver | 4.3 | **Một** `bronze.<entity>` (oracle\|csv), không 2 Bronze; master + sales; quarantine | `hinh-4-3-silver.png` — **cần sửa** nếu còn 2 khối Bronze |
| Hình 4.3 | ERD Gold | 4.4 | 4 dim + fact_sales + agg_customer_segment; FK đúng DDL | `hinh-4-5-gold-erd.png` — **cần sửa**: bỏ segment khỏi dim_customers; thêm agg; đủ cột fact (`order_id`, `sales_channel`, `*_code`, …) |
| Bảng 2.1–2.5 | — | ch.2 | yêu cầu, nguyên tắc, thành phần, công nghệ, điểm kiểm soát | — |
| Bảng 4.1–4.10 | — | ch.4 | như mục B | — |
| Ví dụ SCD2 | nhỏ | 4.3.6 | 1 khách 2 phiên bản + late arrival | dữ liệu minh họa, không số vận hành |
| Ví dụ giá | nhỏ | 4.4.4 | SKU đổi giá 80→100, 2 đơn hai ngày | khớp comment `fact_sales.py` |

Không đưa mã nguồn dài. Không screenshot Docker/UI trừ SQL Lab (4.5) và audit (tuỳ chọn 4.2).

---

## E. Sai lệch cần tránh khi viết

1. Không ghi “20 dịch vụ” hay nginx.
2. Không viết hai bảng Bronze Oracle/CSV riêng.
3. Không gắn `customer_segment` vào `dim_customers`.
4. Không gọi `load_mode: incremental` là công tắc full/incremental.
5. Không nói DQ-04 đang chạy trên dữ liệu.
6. Không nói có replay quarantine.
7. Không nói Gold dim là SCD2.
8. Không dùng số `~10M dòng` trong `dag_common.py` hay `~550 nghìn` Trino config — mâu thuẫn, không phải số đo.
9. Mã BR-xx / F-xx: diễn đạt bằng lời trong báo cáo; không bắt độc giả mở xlsx. Có thể phụ lục nếu GV yêu cầu.
10. Phân biệt ERROR vs BLOCKER: cùng fail task; BLOCKER chỉ gắn DQ-08 fact — không thêu hành vi khác.

---

## F. Thứ tự viết sau khi duyệt bảng này

1. Chương 1 (3 trang) — bài toán, không kỹ thuật.
2. Chương 2 (7 trang) — kiến trúc; sửa 19 service, bỏ nginx; Hình 2.1–2.2.
3. Chương 4 lần lượt 4.1 → 4.5; sửa Hình 4.2–4.3 trước khi viết 4.3–4.4.
4. Rà thuật ngữ: Bronze/Silver/Gold, watermark/mốc nạp, catalog `lakehouse`/`iceberg`, Quarantine, SCD1/SCD2, surrogate key.
5. Đánh nhãn [ĐÃ TRIỂN KHAI] / [ĐỀ XUẤT] / [CẦN BỔ SUNG MINH CHỨNG] đúng chỗ.

**Chưa viết chương trong bước này.** Sau khi thống nhất bảng đối chiếu mới soạn từng mục.

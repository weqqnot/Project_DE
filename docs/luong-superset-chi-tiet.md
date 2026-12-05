# Tài liệu chi tiết từng luồng hoạt động — Superset (Không dùng Dashboard)

Tài liệu này mô tả chi tiết **4 luồng hoạt động độc lập** của bài toán khai thác **Apache Superset** trong dự án Lakehouse (`project-de`) theo hướng **Data Platform & DataOps** (không xây dựng Dashboard):

1. **Luồng 1 — SQL Lab:** Truy vấn trực tiếp dữ liệu Iceberg qua Trino, lưu truy vấn (`Saved Queries`) và lịch sử chạy (`Query History`).
2. **Luồng 2 — RBAC:** Kiểm soát truy cập theo vai trò (`Admin`, `DE_Custom`, `Analyst_Custom`), bảo vệ dữ liệu PII và dữ liệu vận hành.
3. **Luồng 3 — Superset Native Alert:** Tự động kiểm tra điều kiện lỗi dữ liệu định kỳ bằng SQL (Celery Beat + Redis + Celery Worker) và gửi email cảnh báo qua SMTP (Mailpit).
4. **Luồng 4 — Automated Report (SQL Lab + Airflow):** Lập lịch chạy SQL bằng Airflow, xuất file CSV/Excel và gửi email báo cáo tự động (không cần tạo Chart hay Dashboard). *Hướng mở rộng, chưa triển khai.*

---

## "Luồng" (Flow) là gì?

Trong hệ thống Data Platform chạy bằng Docker Compose, **một luồng** là hành trình từng bước của yêu cầu và dữ liệu đi qua các container trong mạng nội bộ `lakehouse_net` — bắt đầu từ lúc **người dùng thao tác** (hoặc **bộ lập lịch kích hoạt**) cho đến khi **trả về kết quả** (bảng dữ liệu, thông báo chặn quyền, hoặc email cảnh báo/báo cáo).

Hiểu rõ từng luồng giúp nhóm:
- Biết chính xác **container nào cần bật** để tính năng đó chạy được.
- Biết **lỗi nằm ở khâu nào** khi debug (Superset, Trino, Iceberg, Redis hay SMTP).
- Trình bày mạch lạc từng kịch bản khi demo bảo vệ dự án.

---

## LUỒNG 1: SQL Lab — Truy vấn & Lưu SQL trên Lakehouse

### Mục tiêu
Chứng minh Superset đóng vai trò **cổng truy vấn dữ liệu tập trung (SQL Workbench)** đọc trực tiếp các bảng Iceberg thông qua Trino mà không cần mở terminal hay tạo Dashboard.

### Sơ đồ luồng

```mermaid
sequenceDiagram
    actor User as Người dùng (DE / Analyst)
    participant Web as Superset Web (:8088)
    participant PG as Postgres (Superset Metadata)
    participant Trino as Trino Coordinator (HTTPS :8443)
    participant Iceberg as Iceberg REST + MinIO

    User->>Web: 1. Mở SQL Lab, viết/chọn Saved Query & bấm Run
    Web->>PG: 2. Lưu trạng thái query (RUNNING) vào Query History
    Web->>Trino: 3. Gửi SQL qua HTTPS với tài khoản superset_service
    Trino->>Iceberg: 4. Lấy metadata bảng từ Iceberg REST & đọc file Parquet trên MinIO
    Iceberg-->>Trino: 5. Trả dữ liệu đã lọc/tổng hợp
    Trino-->>Web: 6. Trả tập kết quả (rows)
    Web->>PG: 7. Cập nhật Query History (SUCCESS, thời gian chạy, số dòng)
    Web-->>User: 8. Hiển thị bảng kết quả & cho phép Save Query / Export CSV
```

### Diễn giải từng bước
1. **Kết nối nguồn dữ liệu:** Admin khai báo URI `trino://superset_service@trino:8443/iceberg`, nhập CA và thông tin xác thực rồi bật *Expose in SQL Lab*. [Cách nối Superset với Trino](xac-thuc-trino.md#6-nối-superset-sql-lab-với-trino)
2. **Gửi truy vấn:** Người dùng mở `SQL → SQL Lab`, chọn database `Trino - Iceberg`, chọn schema (`audit`, `quarantine`, `silver`, `gold`) rồi bấm **Run**.
3. **Ghi vết chạy:** Superset ghi nhận 1 bản ghi mới vào Postgres (metadata DB của Superset) để theo dõi tiến độ.
4. **Thực thi truy vấn:** Superset gửi câu SQL đến Trino qua `https://trino:8443`. Trino lập kế hoạch và thực thi truy vấn.
5. **Đọc Lakehouse:** Trino hỏi **Iceberg REST Catalog** để biết danh sách file Parquet mới nhất (snapshot hiện tại), sau đó đọc file từ **MinIO** và thực hiện `WHERE / GROUP BY / JOIN`.
6. **Trả kết quả & Lưu trữ:** Trino trả kết quả về Superset Web hiển thị dạng bảng. Người dùng bấm **Save** để lưu vào **Saved Queries** cho lần sau dùng lại.

### Các câu SQL mẫu dùng cho dự án
- **`OPS_Monitor_ETL_Runs`** (xem log chạy các job Spark):
  ```sql
  SELECT dag_id, job_name, target_table, status, rows_read, rows_written, duration_sec, started_at
  FROM iceberg.audit.etl_run_log
  ORDER BY started_at DESC
  LIMIT 20;
  ```
- **`DQ_Quarantine_Summary`** (xem tổng hợp bản ghi lỗi Data Quality):
  ```sql
  SELECT table_rejects, _source_system, _error_code, COUNT(*) AS rejected_rows
  FROM iceberg.quarantine.silver_rejects
  GROUP BY table_rejects, _source_system, _error_code
  ORDER BY rejected_rows DESC;
  ```
- **`BIZ_Sales_By_Channel`** (khai thác dữ liệu kinh doanh tầng Silver/Gold):
  ```sql
  SELECT DATE_TRUNC('month', order_date) AS order_month, sales_channel,
         COUNT(DISTINCT order_id) AS total_orders, SUM(quantity) AS total_units
  FROM iceberg.silver.sales
  WHERE is_deleted = false
  GROUP BY 1, 2
  ORDER BY 1 DESC, 2;
  ```

### Service Docker tham gia
- `superset`, `postgres`, `trino`, `iceberg-rest`, `minio` *(đều đã có sẵn trong `docker-compose.yml`)*.

---

## LUỒNG 2: RBAC — Phân quyền truy cập người dùng & Bảo vệ dữ liệu PII

### Mục tiêu
Chứng minh hệ thống kiểm soát được **ai được xem dữ liệu nào**, ngăn người dùng phân tích (`Analyst`) truy cập dữ liệu thô (`bronze`), dữ liệu kỹ thuật (`audit`, `quarantine`) và đặc biệt là dữ liệu nhạy cảm **PII** (`silver.customers` chứa họ tên, ngày sinh).

### Sơ đồ luồng

```mermaid
flowchart LR
    U["Người dùng đăng nhập\n(admin / de_user / analyst_user)"] --> W["Superset Web\n(SQL Lab / Menu)"]
    W --> FAB{"Cổng bảo mật RBAC\n(Flask-AppBuilder)\nKiểm tra Role & Permission"}

    FAB -- "Có quyền\n(schema_access / datasource_access)" --> T["Trino (HTTPS :8443)"]
    T --> I["Iceberg Tables\n(Đọc dữ liệu & trả kết quả)"]

    FAB -- "Không có quyền\n(VD: Analyst đọc audit/PII\nhoặc vào quản lý User/Role)" --> B["CHẶN NGAY (403 Forbidden)\nAccess Denied\nKhông gửi query xuống Trino"]
```

### Diễn giải từng bước
1. **Thiết lập trước (Admin thực hiện):**
   - Vào `Settings → Security → List Roles` tạo 2 Role tùy chỉnh: `DE_Custom` và `Analyst_Custom`.
   - Vào `Settings → Security → List Users` tạo 2 tài khoản `de_user` (gán `DE_Custom`) và `analyst_user` (gán `Analyst_Custom`).
2. **Xác thực & Nạp quyền:** Khi user đăng nhập, lớp bảo mật **FAB (Flask-AppBuilder)** của Superset nạp toàn bộ danh sách quyền (`permissions`) gắn với Role của user đó từ bảng metadata trong Postgres.
3. **Kiểm tra quyền trước khi chạy SQL:**
   - **Nếu user mở menu quản trị (`Security / Database Connections`):** FAB ẩn menu hoặc trả về lỗi `403 Access Denied` nếu không phải `Admin`.
   - **Nếu user chạy SQL trong SQL Lab:** Superset phân tích câu SQL để biết câu lệnh đang chạm tới **Database / Schema / Table** nào, rồi đối chiếu với quyền của Role:
     - **Nhánh hợp lệ (ALLOW):** Ví dụ `analyst_user` query `iceberg.gold.*`, hoặc `de_user` query `iceberg.audit.etl_run_log` → Superset cho phép gửi câu SQL xuống Trino.
     - **Nhánh bị chặn (DENY):** Ví dụ `analyst_user` query `iceberg.silver.customers` (PII) hoặc `iceberg.quarantine.silver_rejects` → **bị chặn ngay tại Superset**, Trino hoàn toàn không nhận được truy vấn, màn hình báo `Access Denied`.

### Bảng phân quyền đề xuất cho dự án

| Tài khoản | Role | `bronze` | `audit` / `quarantine` | `silver.customers` (PII) | `gold` | Quản lý User/Role |
|---|---|---|---|---|---|---|
| `admin` | `Admin` | ✅ | ✅ | ✅ | ✅ | ✅ |
| `de_user` | `DE_Custom` | ✅ | ✅ | ✅ | ✅ | ❌ |
| `analyst_user` | `Analyst_Custom` | ❌ | ❌ | ❌ | ✅ | ❌ |

> **Lưu ý kỹ thuật khi cấu hình Role:** Role mặc định `sql_lab` chỉ mở giao diện SQL Lab, **không tự cấp quyền đọc Database/Schema**. Cần gán rõ quyền `schema access on [Trino - Iceberg].[gold]` (hoặc `datasource access` theo từng bảng cụ thể) cho `Analyst_Custom`.

### Service Docker tham gia
- `superset`, `postgres`, `trino`, `iceberg-rest`, `minio` *(không cần thêm container mới)*.

---

## LUỒNG 3: Superset Native Alert — Cảnh báo tự động lỗi dữ liệu (Không cần Dashboard)

### Mục tiêu
Tận dụng cơ chế **Alerts** có sẵn của Superset để tự động quét bảng `iceberg.quarantine.silver_rejects` (hoặc `iceberg.audit.etl_run_log`) theo lịch định kỳ. Hễ phát hiện bản ghi vi phạm Data Quality hoặc job Spark bị `FAILED` thì tự động gửi email cảnh báo kèm dữ liệu CSV về hộp thư nhóm vận hành — **không cần dựng Dashboard**.

### Sơ đồ luồng

```mermaid
sequenceDiagram
    participant Beat as superset-beat (Lịch cron)
    participant Redis as Redis (:6379)
    participant Worker as superset-worker (Celery)
    participant PG as Postgres (Metadata)
    participant Trino as Trino + Iceberg
    participant Mail as Mailpit SMTP (:1025 / UI :8025)

    Beat->>Redis: 1. Đến lịch (VD: mỗi 2 phút), đẩy task "reports.scheduler"
    Redis->>Worker: 2. Worker nhận task từ hàng đợi
    Worker->>PG: 3. Đọc danh sách Alert đang bật (Alert_DQ_Quarantine_Detected)
    Worker->>Trino: 4. Chạy SQL Condition: SELECT COUNT(*) FROM iceberg.quarantine.silver_rejects
    Trino-->>Worker: 5. Trả kết quả đếm (reject_count)

    alt reject_count == 0 (Không lỗi)
        Worker->>PG: 6a. Ghi Execution Log = "Not Triggered" (Không gửi mail)
    else reject_count > 0 (Có bản ghi lỗi DQ)
        Worker->>Trino: 6b. Lấy dữ liệu bảng lỗi từ 1 Chart Table độc lập (dạng CSV/Text)
        Trino-->>Worker: Trả nội dung CSV
        Worker->>Mail: 7. Gửi Email cảnh báo kèm CSV qua SMTP (mailpit:1025)
        Worker->>PG: 8. Ghi Execution Log = "Success (Triggered)"
        Note over Mail: Mở http://localhost:8025 xem email cảnh báo live
    end
```

### Diễn giải từng bước
1. **Lập lịch (`superset-beat`):** Container `superset-beat` chạy ngầm như chiếc đồng hồ hẹn giờ. Mỗi phút nó kiểm tra xem có Alert nào đến giờ chạy theo cron (ví dụ `*/2 * * * *` khi demo) rồi gửi yêu cầu vào `redis`.
2. **Xếp hàng (`redis`):** Đóng vai trò trạm trung chuyển (Message Broker) giữ các job chờ chạy để không làm nặng container web chính `superset`.
3. **Thực thi điều kiện (`superset-worker`):** Container `superset-worker` lấy job từ Redis, đọc cấu hình Alert trong Postgres và gửi câu **SQL Condition** xuống **Trino**:
   ```sql
   SELECT COUNT(*) AS reject_count
   FROM iceberg.quarantine.silver_rejects
   WHERE _quarantined_at >= CURRENT_TIMESTAMP - INTERVAL '1' DAY;
   ```
4. **Đánh giá ngưỡng:**
   - Nếu `reject_count = 0`: Không thỏa điều kiện `> 0` → Worker kết thúc im lặng, tránh gửi email rác.
   - Nếu `reject_count > 0`: Điều kiện kích hoạt (**Triggered**).
5. **Tạo nội dung đính kèm (không cần Dashboard):**
   - Trong Superset, Alert native yêu cầu chọn một đối tượng hiển thị nội dung (Chart hoặc Dashboard).
   - Ta chỉ tạo **1 Chart dạng Table độc lập** (không cần đưa vào Dashboard nào) và chọn định dạng gửi là **CSV hoặc Text**.
   - **Lợi ích:** Chọn CSV/Text giúp **không cần cài trình duyệt Chromium/Playwright** để chụp ảnh màn hình PNG/PDF (giảm rất nhiều dung lượng image và lỗi khi dựng Docker).
6. **Gửi Email (`mailpit`):** Worker gửi mail qua giao thức SMTP tới `mailpit:1025`. Khi demo, chỉ cần mở trình duyệt vào `http://localhost:8025` là thấy email cảnh báo nhảy vào ngay lập tức.

### Service Docker tham gia (đã có trong `docker-compose.yml`)
- `redis` (image `redis:7.4.12-alpine`)
- `superset-worker` (dùng chung image `lakehouse-superset:3.1.0`, chạy `celery worker`)
- `superset-beat` (dùng chung image `lakehouse-superset:3.1.0`, chạy `celery beat`)
- `mailpit` (image `axllent/mailpit`, port SMTP `1025`, Web UI `8025`)
- `"ALERT_REPORTS": True`, `CeleryConfig` và `SMTP_*` đã cấu hình trong `infrastructure/superset/superset_config.py`.

---

## LUỒNG 4: Automated Report — Báo cáo định kỳ bằng Airflow + SQL (Không cần Chart & Dashboard)

> **Trạng thái: hướng mở rộng, chưa triển khai.** Repo chưa có `daily_report_dag.py`; mục này mô tả cách làm nếu nhóm cần báo cáo tự động.

### Mục tiêu
Nếu yêu cầu đặt ra là **hoàn toàn không tạo cả Chart lẫn Dashboard** trên Superset, ta kết hợp **Superset SQL Lab** (nơi chuẩn hóa và lưu câu SQL nghiệp vụ) với **Airflow** (nơi lập lịch chạy SQL, xuất file `.csv`/`.xlsx` và gửi email báo cáo).

### Sơ đồ luồng

```mermaid
sequenceDiagram
    participant Sched as Airflow Scheduler (:8083)
    participant Py as Task PythonOperator (daily_report_dag)
    participant Trino as Trino (HTTPS :8443)
    participant Gold as Iceberg Gold / Audit
    participant Mail as Mailpit SMTP (:1025 / UI :8025)

    Note over Py: Sử dụng đúng câu SQL đã kiểm chứng & lưu trong Superset SQL Lab
    Sched->>Py: 1. Đến lịch ngày (hoặc bấm Trigger DAG khi demo)
    Py->>Trino: 2. Kết nối Trino bằng thư viện Python (trino) & chạy SQL
    Trino->>Gold: 3. Đọc bảng tầng Gold (doanh thu) & Audit (trạng thái ETL)
    Gold-->>Trino: Trả dữ liệu tổng hợp
    Trino-->>Py: 4. Nhận kết quả dạng danh sách / DataFrame
    Py->>Py: 5. Xuất file báo cáo daily_sales_report_YYYY-MM-DD.csv
    Py->>Mail: 6. Gửi Email đính kèm file CSV qua SMTP (mailpit:1025)
    Note over Mail: Mở http://localhost:8025 tải file CSV kiểm chứng
```

### Diễn giải từng bước
1. **Chuẩn hóa SQL trên Superset:** Team viết và kiểm tra câu SQL tổng hợp (tầng Gold / Audit) ngay trên **Superset SQL Lab**, sau đó lưu lại dưới dạng Saved Query (đóng vai trò "nguồn SQL chuẩn").
<<<<<<< HEAD
2. **Lập lịch trên Airflow:** Tạo 1 DAG mới `infrastructure/airflow/dags/daily_report_dag.py` (chạy sau `sales_pipeline` qua Dataset `lakehouse://sales` hoặc theo lịch `@daily`).
3. **Truy vấn dữ liệu qua Trino:** Task `PythonOperator` trong Airflow mở kết nối tới `trino:8080`, chạy câu SQL báo cáo trên tầng Gold/Audit.
=======
2. **Lập lịch trên Airflow:** Tạo 1 DAG mới `infrastructure/airflow/dags/daily_report_dag.py` (chạy nối tiếp sau `gold_serving_dag` hoặc theo lịch `@daily`).
3. **Truy vấn dữ liệu qua Trino:** Khi triển khai luồng báo cáo này, cấu hình client của task Airflow dùng `https://trino:8443`, CA lab và tài khoản dịch vụ được cấp cho báo cáo. Task chạy SQL trên tầng Gold/Audit. [Trino Python client · Basic authentication và chứng chỉ](https://github.com/trinodb/trino-python-client#authentication-mechanisms)
>>>>>>> 2e0d647152fd33f339b02fbf2f880c883ae81350
4. **Xuất file báo cáo:** Python ghi kết quả ra file `.csv` (hoặc `.xlsx` bằng `pandas` / `csv` chuẩn của Python).
5. **Gửi Email đính kèm:** Dùng thư viện `smtplib` (có sẵn trong Python) gửi email đính kèm file CSV vào `mailpit:1025`.
6. **Nghiệm thu:** Trên Airflow Webserver (`:8083`) thấy task xanh (`success`), mở Mailpit (`:8025`) thấy email báo cáo có file đính kèm mở ra đúng số liệu tầng Gold.

### Service Docker tham gia
- `airflow-webserver`, `airflow-scheduler`, `trino`, `iceberg-rest`, `minio` *(đã có sẵn)* + `mailpit` *(dùng chung với Luồng 3)*.

---

## Bảng tổng hợp nhanh 4 luồng (Tiện đưa vào Slide thuyết trình)

| STT | Tên luồng | Không cần Dashboard? | Không cần Chart? | Luồng đi chính | Kết quả chứng minh khi demo |
|---|---|---|---|---|---|
| **1** | **SQL Lab** | ✅ Có | ✅ Có | Browser → Superset → Trino → Iceberg | Chạy 3 Saved Queries (`audit`, `quarantine`, `gold`), xem Query History |
| **2** | **RBAC** | ✅ Có | ✅ Có | Browser → Superset FAB Gate → (Chặn 403 / Cho qua Trino) | `analyst_user` bị chặn đọc PII (`silver.customers`) & `audit`, chỉ đọc được `gold` |
| **3** | **Alert Native** | ✅ Có | ⚠️ Dùng 1 Table Chart độc lập (CSV/Text) | Beat → Redis → Worker → Trino → Mailpit | Bảng Quarantine có dòng lỗi → tự gửi email cảnh báo vào Mailpit (`:8025`) |
| **4** | **Auto Report** *(chưa triển khai)* | ✅ Có | ✅ Có | Airflow DAG → Trino → Xuất CSV → Mailpit | Trigger DAG → nhận email kèm file `.csv` báo cáo trong Mailpit (`:8025`) |

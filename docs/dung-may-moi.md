# Dựng Project DE trên máy Windows mới

Làm lần lượt các bước dưới đây để chạy Project DE trên Windows x64 bằng Docker Desktop. Khi hoàn tất, bạn sẽ mở được Airflow, chạy pipeline Bronze → Silver → Gold, truy vấn bảng Gold và nhận email kết quả tại `namiker2k4@gmail.com`. Hướng dẫn dùng cấu hình lab của repo và có sẵn dữ liệu giả để bạn thử trước khi nạp dữ liệu thực.

## 1. Cài công cụ trên Windows

1. Cài **Git for Windows**. [Git — Cài đặt trên Windows](https://git-scm.com/install/windows)
2. Cài và mở **Docker Desktop**, dùng backend WSL 2 và Linux containers. Nếu trình cài đặt yêu cầu nâng cấp WSL, mở PowerShell với quyền quản trị để chạy `wsl --update`. Làm theo yêu cầu khởi động lại của Windows nếu có. Stack gồm Oracle, Spark, Airflow và các dịch vụ khác nên tài liệu repo dự kiến cần khoảng **8 GB RAM trống** khi chạy. [Docker — Cài Docker Desktop trên Windows](https://docs.docker.com/desktop/setup/install/windows-install/)
3. Sau khi Docker Desktop báo engine đang chạy, mở cửa sổ **PowerShell mới** và nhập từng dòng dưới đây.

```powershell
git --version
wsl --status
docker compose version
docker info --format '{{.OSType}}/{{.Architecture}}'
```

**Kết quả cần thấy** là Git và Compose in phiên bản, WSL hoạt động và Docker trả về hệ điều hành `linux`. Nếu thấy `Cannot connect to the Docker daemon`, chờ Docker Desktop khởi động xong rồi chạy lại lệnh cuối.

## 2. Lấy đúng phiên bản mã nguồn

Chạy các lệnh sau để clone nhánh `ngntrongnam`, nhánh đã có phần gửi thông báo Gmail. `C:\repo` là thư mục ví dụ. Bạn có thể dùng thư mục khác, miễn là từ bước này trở đi PowerShell đang đứng cạnh file `docker-compose.yml`.

```powershell
New-Item -ItemType Directory -Path C:\repo -Force | Out-Null
Set-Location C:\repo
git clone --branch ngntrongnam https://github.com/weqqnot/Project_DE.git
Set-Location .\Project_DE
```

Nếu Git yêu cầu đăng nhập, dùng tài khoản đã được cấp quyền vào repo. Nếu nhóm bàn giao nhánh mới hơn, thay `ngntrongnam` bằng tên nhánh được bàn giao. Kiểm tra bản mã nguồn có đủ phần gửi email trước khi đi tiếp.

```powershell
git log -1 --oneline
Test-Path .\docker-compose.yml
Test-Path .\infrastructure\airflow\plugins\dag_common.py
Test-Path .\infrastructure\airflow\dags\alert_smoke_test.py
Select-String -Path .\docker-compose.yml -Pattern 'AIRFLOW_ALERT_SMTP_HOST'
```

**Kết quả cần thấy** là ba dòng `True` và một dòng cấu hình SMTP. Nếu thiếu file hoặc dòng cấu hình, lấy bản có thay đổi đã commit và được bàn giao. Git clone chỉ tải nội dung đã có trên máy chủ Git.

## 3. Tạo cấu hình riêng của máy mới

Chạy khối PowerShell này **một lần** để tạo `.env` và sinh khóa Fernet. Lệnh giữ lại khóa đã có nếu chạy lại. Airflow dùng khóa này để mã hóa App Password trong cơ sở dữ liệu. Giữ nguyên khóa khi dùng lại cơ sở dữ liệu cũ. [Airflow 2.9.3 — Fernet](https://airflow.apache.org/docs/apache-airflow/2.9.3/security/secrets/fernet.html)

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }

if (-not (Select-String -Path .env -Pattern '^AIRFLOW__CORE__FERNET_KEY=\S+' -Quiet)) {
    $keyBytes = New-Object byte[] 32
    $random = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $random.GetBytes($keyBytes) } finally { $random.Dispose() }
    $fernetKey = [Convert]::ToBase64String($keyBytes).Replace('+', '-').Replace('/', '_')
    Add-Content -Path .env -Value "`r`nAIRFLOW__CORE__FERNET_KEY=$fernetKey"
    Remove-Variable fernetKey, keyBytes
}

notepad .env
```

Trong Notepad, tìm nhóm cấu hình Gmail. Bỏ dấu `#` đầu sáu dòng tương ứng rồi sửa địa chỉ người gửi. Mỗi tên biến chỉ có một dòng đang áp dụng.

```dotenv
AIRFLOW_ALERT_SMTP_CONN_ID=airflow_alerts_gmail
AIRFLOW_ALERT_SMTP_HOST=smtp.gmail.com
AIRFLOW_ALERT_SMTP_PORT=587
AIRFLOW_ALERT_SMTP_SSL=False
AIRFLOW_ALERT_SMTP_STARTTLS=True
AIRFLOW_ALERT_SMTP_FROM=namiker2k4@gmail.com
```

Lưu `.env`. Địa chỉ **nhận** lấy từ `AIRFLOW_ALERT_EMAIL_TO` trong khối `x-airflow-common.environment` của `docker-compose.yml`. Bản hướng dẫn này dùng cùng địa chỉ Gmail cho cả người gửi và người nhận. App Password sẽ nhập vào Airflow ở bước 5. Giữ `.env` ngoài Git. [Google — Thông số Gmail SMTP](https://support.google.com/mail/answer/7104828) · [Airflow 2.9.3 — Email Configuration](https://airflow.apache.org/docs/apache-airflow/2.9.3/howto/email-config.html)

Hãy dùng cấu hình lab sẵn trong `.env.example` cho lượt dựng đầu tiên. Mọi mật khẩu chỉ khai báo trong `.env`; Spark và Trino đọc lại từ biến môi trường nên không cần sửa file nào khác. [README — Đồng bộ thông tin kết nối](../README.md#2-cài-đặt-lần-đầu-sau-khi-clone)

## 4. Khởi động hạ tầng và đăng nhập Airflow

```powershell
docker compose config --quiet
```

Lệnh trên thường không in gì nếu cấu hình hợp lệ. Sau khi lệnh chạy thành công, khởi động các dịch vụ cần cho pipeline và Superset SQL Lab.

```powershell
docker compose up -d --build oracle-db spark-worker trino airflow-scheduler airflow-webserver superset
docker compose ps -a
```

Lần đầu Docker phải tải image và build Spark, Airflow, Superset. Các service phụ thuộc như PostgreSQL, MinIO, Iceberg REST và Spark Master sẽ được Compose khởi động theo cấu hình. [Docker — Compose up](https://docs.docker.com/reference/cli/docker/compose/up/) · [Compose của dự án](../docker-compose.yml)

**Kết quả cần thấy** là `airflow-init` và `superset-init` ở `Exited (0)`. Các service chạy lâu dài của lệnh trên ở `Up`, kèm `healthy` nếu có health check. Mở [Spark Master UI](http://localhost:8080) và kiểm tra có worker `ALIVE`. Bình thường Oracle và Airflow có thể lên chậm hơn các service khác.

```powershell
docker compose exec -T airflow-scheduler airflow jobs check --job-type SchedulerJob --local
docker compose exec -T airflow-scheduler airflow dags list-import-errors
docker compose exec -T airflow-scheduler airflow config get-value smtp smtp_host
docker compose exec -T airflow-scheduler airflow config get-value email email_conn_id
```

Scheduler cần báo có job còn sống. Lệnh kiểm tra import thường hiện `No data found` khi không có lỗi. Hai lệnh cuối phải trả `smtp.gmail.com` và `airflow_alerts_gmail`. Mở [Airflow](http://localhost:8083), đăng nhập bằng `AIRFLOW_ADMIN_USER` và `AIRFLOW_ADMIN_PASSWORD` trong `.env`. Để ba DAG nghiệp vụ ở trạng thái **Paused** trong lúc chưa có dữ liệu nguồn. [Airflow 2.9.3 — Scheduler Health Check](https://airflow.apache.org/docs/apache-airflow/2.9.3/administration-and-deployment/logging-monitoring/check-health.html#cli-check-for-scheduler)

## 5. Cấp quyền gửi Gmail và kiểm thử

### 5.1. Lưu tài khoản gửi vào Airflow

1. Đăng nhập tài khoản `namiker2k4@gmail.com` và bật **Xác minh hai bước** nếu chưa bật. Vào trang **App Passwords**, đặt tên ứng dụng `Airflow - may moi` rồi bấm **Tạo**. Sao chép 16 ký tự của mã, bỏ dấu cách ngăn giữa các nhóm ký tự. [Google — Tạo App Password](https://myaccount.google.com/apppasswords) · [Google — Điều kiện dùng App Password](https://support.google.com/mail/answer/185833)
2. Trong [Airflow](http://localhost:8083), mở **Admin → Connections** rồi bấm dấu **+**. Nếu `airflow_alerts_gmail` đã tồn tại, mở dòng đó bằng nút hình bút chì. Điền các trường dưới đây và bấm **Save**. Chỉ nhập App Password vào ô **Password** trong Airflow. [Airflow 2.9.3 — Tạo Connection trên giao diện](https://airflow.apache.org/docs/apache-airflow/2.9.3/howto/connection.html#creating-a-connection-with-the-ui)

| Ô trong Airflow | Giá trị |
|---|---|
| Connection Id | `airflow_alerts_gmail` |
| Connection Type | `SMTP` |
| Host | `smtp.gmail.com` |
| Port | `587` |
| Login | `namiker2k4@gmail.com` |
| Password | App Password vừa tạo |

Backend email của Airflow 2.9.3 dùng `.env` và Compose để xác định máy chủ, cổng và STARTTLS. Nó lấy tài khoản đăng nhập từ Connection có đúng ID đã chọn ở bước 3. [Airflow 2.9.3 — Email Configuration](https://airflow.apache.org/docs/apache-airflow/2.9.3/howto/email-config.html)

### 5.2. Chạy DAG thử và kiểm tra thư

1. Vào **DAGs → `alert_smoke_test`**, bật công tắc nếu DAG đang **Paused**, rồi bấm **▶ Trigger DAG** ở góc trên. Chọn `success` ở ô **mode** và bấm **Trigger**. Đợi lần chạy xanh trong **Grid**, sau đó tìm thư trong Gmail theo tiêu đề `[Airflow][SUCCESS] alert_smoke_test`. Nếu Hộp thư đến chưa thấy, tìm cả trong **Tất cả thư** và **Spam**.
2. Trigger thêm hai lần, lần lượt chọn `failed` và `killed`. Mỗi lần phải hiện một run đỏ trong Grid và gửi một thư `[Airflow][FAILED] alert_smoke_test`. Đối chiếu **Run ID** trong thư với lần chạy trên Airflow.

| Mode | Kết quả cần thấy | Mã thoát trong log task `probe` |
|---|---|---|
| `success` | Run xanh và thư `SUCCESS` | `0` |
| `failed` | Run đỏ và thư `FAILED` | `1` |
| `killed` | Run đỏ và thư `FAILED` | `-9` |

Ca `killed` dừng tiến trình của task thử trong khi scheduler còn hoạt động. Để thử callback, hãy chạy DAG bằng nút **Trigger DAG**. Các nút **Mark success** và **Mark failed** chỉ đổi trạng thái trực tiếp. Nếu cả scheduler hoặc máy host bị dừng, cần hệ thống theo dõi bên ngoài để phát cảnh báo ngay lúc đó. [Airflow 2.9.3 — Callbacks](https://airflow.apache.org/docs/apache-airflow/2.9.3/administration-and-deployment/logging-monitoring/callbacks.html) · [Airflow 2.9.3 — Health Checks](https://airflow.apache.org/docs/apache-airflow/2.9.3/administration-and-deployment/logging-monitoring/check-health.html)

## 6. Kiểm tra Spark, Iceberg và Trino

Trong danh sách DAG, mở `test_bronze_connectivity`, bật công tắc rồi bấm **Trigger DAG**. DAG này tự tạo và xử lý dữ liệu thử, nên có thể chạy trước khi nạp dữ liệu nghiệp vụ. Đợi ba task trong Grid xanh. Sau đó dùng PowerShell kiểm tra ba bảng trên Trino.

```powershell
docker compose exec -T trino trino --execute "SELECT count(*) FROM iceberg.bronze.test_connectivity"
docker compose exec -T trino trino --execute "SELECT count(*) FROM iceberg.silver.test_connectivity"
docker compose exec -T trino trino --execute "SELECT count(*) FROM iceberg.gold.test_connectivity"
```

**Kết quả cần thấy** lần lượt là `2`, `2`, `1`. Nếu DAG thử đỏ, mở **Grid → task đỏ → Logs** để xem lỗi Spark trước khi chạy bước tiếp theo. [DAG kiểm tra kết nối](../tests/dags/test_bronze_connectivity_dag.py)

## 7. Nạp dữ liệu nguồn trên máy trắng

Bronze đọc **cả hai nguồn**. Oracle cần bốn bảng `CUSTOMERS`, `PRODUCTS`, `STORES`, `SALES` trong schema `LAKEHOUSE` tại `XEPDB1`. CSV cần bốn thư mục `data/customers`, `data/products`, `data/stores`, `data/sales`, mỗi thư mục có file đặt tên `YYYY-MM-DD.csv`. Nếu đã được bàn giao bản dữ liệu thực, nạp các bảng Oracle và chép CSV theo cấu trúc đó. Dùng cấu trúc cột trong repo để đối chiếu. [Cấu hình nguồn Oracle và CSV](../src/config/bronze_tables.yaml) · [DDL cột Bronze](../src/sql/ddl/bronze/)

Nếu chỉ cần chạy thử toàn pipeline, dùng hai khối dưới đây trên **máy lab mới**, với `ORACLE_APP_USER=lakehouse` như `.env.example`. Các tên và giao dịch trong mẫu là dữ liệu giả. Nếu bảng Oracle đã có dữ liệu, bỏ qua cả hai khối và dùng bộ dữ liệu đã bàn giao.

### 7.1. Nạp bốn bảng Oracle mẫu

Sao chép cả khối vào PowerShell, gồm dòng `@'` đầu tiên và dòng `'@` cuối. SQL*Plus sẽ dừng nếu phát hiện một trong bốn bảng đã tồn tại.

```powershell
@'
WHENEVER OSERROR EXIT FAILURE
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = XEPDB1;
ALTER SESSION SET CURRENT_SCHEMA = LAKEHOUSE;

DECLARE
    table_count NUMBER;
BEGIN
    SELECT COUNT(*) INTO table_count
    FROM all_tables
    WHERE owner = 'LAKEHOUSE'
      AND table_name IN ('CUSTOMERS', 'STORES', 'PRODUCTS', 'SALES');
    IF table_count > 0 THEN
        RAISE_APPLICATION_ERROR(-20001, 'Source tables already exist');
    END IF;
END;
/

CREATE TABLE customers (
    "customer_key" NUMBER(10) PRIMARY KEY, "gender" VARCHAR2(20), "name" VARCHAR2(100),
    "city" VARCHAR2(80), "state_code" VARCHAR2(8), "state" VARCHAR2(80),
    "zip_code" VARCHAR2(16), "country" VARCHAR2(80), "continent" VARCHAR2(80),
    "birthday" DATE, "is_deleted" NUMBER(1), "updated_at" TIMESTAMP(6)
);
CREATE TABLE stores (
    "store_key" NUMBER(10) PRIMARY KEY, "country" VARCHAR2(80), "state" VARCHAR2(80),
    "square_meters" NUMBER(10,2), "open_date" DATE, "is_deleted" NUMBER(1),
    "updated_at" TIMESTAMP(6)
);
CREATE TABLE products (
    "product_key" NUMBER(10) PRIMARY KEY, "product_name" VARCHAR2(100), "brand" VARCHAR2(80),
    "color" VARCHAR2(40), "unit_cost_usd" NUMBER(18,2), "unit_price_usd" NUMBER(18,2),
    "subcategory_key" NUMBER(10), "subcategory" VARCHAR2(80), "category_key" NUMBER(10),
    "category" VARCHAR2(80), "is_deleted" NUMBER(1), "updated_at" TIMESTAMP(6)
);
CREATE TABLE sales (
    "order_number" VARCHAR2(30), "line_item" NUMBER(10), "order_date" DATE,
    "delivery_date" DATE, "customer_key" NUMBER(10), "store_key" NUMBER(10),
    "product_key" NUMBER(10), "quantity" NUMBER(10), "is_deleted" NUMBER(1),
    "updated_at" TIMESTAMP(6), PRIMARY KEY ("order_number", "line_item")
);

INSERT INTO customers VALUES (1, 'Female', 'Demo Oracle', 'Austin', 'TX', 'Texas',
    '78701', 'United States', 'North America', DATE '1990-01-10', 0, TIMESTAMP '2026-01-02 09:00:00');
INSERT INTO stores VALUES (1, 'United States', 'Texas', 100, DATE '2015-01-01',
    0, TIMESTAMP '2026-01-02 09:00:00');
INSERT INTO products VALUES (1, 'Demo Mouse', 'Demo', 'Black', 10, 20, 11, 'Mouse',
    1, 'Computers', 0, TIMESTAMP '2026-01-02 09:00:00');
INSERT INTO sales VALUES ('1001', 1, DATE '2026-01-02', DATE '2026-01-02',
    1, 1, 1, 2, 0, TIMESTAMP '2026-01-02 09:00:00');
COMMIT;

SELECT 'CUSTOMERS' AS TABLE_NAME, COUNT(*) AS ROW_COUNT FROM customers
UNION ALL SELECT 'STORES', COUNT(*) FROM stores
UNION ALL SELECT 'PRODUCTS', COUNT(*) FROM products
UNION ALL SELECT 'SALES', COUNT(*) FROM sales;
EXIT SUCCESS
'@ | docker compose exec -T oracle-db sqlplus -L -s / as sysdba
```

**Kết quả cần thấy** là `ROW_COUNT` bằng `1` cho cả bốn bảng. Nếu có dòng `ORA-...`, xử lý lỗi đó trước khi đi tiếp. Giữ nguyên dấu ngoặc kép quanh tên các cột, vì bước nạp Oracle dùng chính xác tên cột chữ thường để đọc `updated_at`. [Mã nạp Oracle và watermark](../src/ingestion/bronze_ingestor.py)

### 7.2. Tạo bốn file CSV mẫu

Sao chép khối sau vào PowerShell. Khối này dừng trước khi ghi nếu một trong bốn thư mục đã có CSV.

```powershell
$folders = @('customers', 'stores', 'products', 'sales')
foreach ($folder in $folders) {
    if (Get-ChildItem -Path "data/$folder/*.csv" -ErrorAction SilentlyContinue) {
        throw "CSV already exists in data/$folder"
    }
}
foreach ($folder in $folders) {
    New-Item -ItemType Directory -Path "data/$folder" -Force | Out-Null
}

@'
customer_key,gender,name,city,state_code,state,zip_code,country,continent,birthday,is_deleted,updated_at
2,Male,Demo CSV,Austin,TX,Texas,78701,United States,North America,1992-04-09,false,2026-01-02 09:00:00
'@ | Set-Content -Path data/customers/2026-01-02.csv -Encoding Ascii

@'
store_key,country,state,square_meters,open_date,is_deleted,updated_at
2,United States,Texas,120.00,2016-01-01,false,2026-01-02 09:00:00
'@ | Set-Content -Path data/stores/2026-01-02.csv -Encoding Ascii

@'
product_key,product_name,brand,color,unit_cost_usd,unit_price_usd,subcategory_key,subcategory,category_key,category,is_deleted,updated_at
2,Demo Keyboard,Demo,White,15.00,30.00,12,Keyboard,1,Computers,false,2026-01-02 09:00:00
'@ | Set-Content -Path data/products/2026-01-02.csv -Encoding Ascii

@'
order_number,line_item,order_date,delivery_date,customer_key,store_key,product_key,quantity,is_deleted,updated_at
1002,1,2026-01-02,2026-01-02,2,2,2,1,false,2026-01-02 09:00:00
'@ | Set-Content -Path data/sales/2026-01-02.csv -Encoding Ascii

Get-ChildItem -Path data -Recurse -Filter 2026-01-02.csv | Select-Object -ExpandProperty FullName
```

**Kết quả cần thấy** là bốn đường dẫn. Tên file `2026-01-02.csv` là ngày của dữ liệu mẫu. Các lượt nạp CSV sau dùng ngày trên tên file để tìm file mới. [Mã đọc CSV và quy tắc tên file](../src/ingestion/bronze_ingestor.py)

## 8. Chạy pipeline và xác nhận kết quả

1. Trong Airflow, bật **`sales_pipeline`** trước, sau đó bật **`customers_pipeline`**, **`stores_pipeline`**, **`products_pipeline`**. Mỗi bảng có 1 DAG chạy Bronze → Silver → Gold của chính nó; `sales_pipeline` chờ tín hiệu dataset của cả ba bảng kia nên cần bật trước.
2. Với từng DAG `customers_pipeline`, `stores_pipeline`, `products_pipeline`: mở **Grid**, nếu scheduler chưa tạo run thì bấm **▶ Trigger DAG** một lần. Các job Spark chạy lần lượt (pool `spark` 1 slot) nên task chờ ở trạng thái `scheduled` là bình thường.
3. Khi task `done` của cả ba DAG xanh, Airflow tự tạo lượt chạy `sales_pipeline` (Bronze sales → Silver sales → `dim_date` → `fact_sales` → `dim_customers`). Đối chiếu email theo Run ID. [Airflow 2.9.3 — Data-aware scheduling](https://airflow.apache.org/docs/apache-airflow/2.9.3/authoring-and-scheduling/datasets.html#how-to-use-datasets-in-your-dags)
4. Khi Gold xanh, chạy câu SQL dưới đây. Với riêng bộ dữ liệu mẫu trên và volume mới, bảng `fact_sales` dự kiến có `2` dòng.

   ```powershell
   docker compose exec -T trino trino --execute "SELECT count(*) FROM iceberg.gold.fact_sales"
   ```

Nếu dùng Superset, mở [Superset](http://localhost:8088), đăng nhập bằng `SUPERSET_ADMIN_USER` và `SUPERSET_ADMIN_PASSWORD` trong `.env`. Tạo database connection Trino với URI `trino://trino@trino:8080/iceberg`, bật **Expose in SQL Lab**, rồi chạy `SELECT count(*) FROM iceberg.gold.fact_sales` trong **SQL Lab**. [Hướng dẫn Superset SQL Lab của dự án](luong-superset-chi-tiet.md)

## 9. Xử lý lỗi thường gặp

| Hiện tượng | Kiểm tra và xử lý |
|---|---|
| `port is already allocated` | Xem dịch vụ nào chiếm cổng. Nếu đổi cổng host trong Compose, dùng cổng mới khi mở trình duyệt. Ví dụ đổi `8083:8080` thành `18083:8080` thì mở Airflow ở `localhost:18083`. |
| Init container `Exited (1)` | Chạy `docker compose logs --tail 100 airflow-init` hoặc thay bằng `superset-init`. Sửa lỗi gốc rồi chạy lại lệnh khởi động ở bước 4. |
| Airflow báo `No module named 'dag_common'` | Kiểm tra file `infrastructure/airflow/plugins/dag_common.py` có trong đúng thư mục đã clone. Chạy lại `airflow dags list-import-errors` như bước 4. |
| SMTP báo `535` | Kiểm tra Login và App Password đã nhập có đúng tài khoản Gmail, còn hiệu lực và đủ 16 ký tự liền nhau. Lưu lại Connection và trigger một run thử mới. |
| SMTP báo hết thời gian kết nối | Kiểm tra mạng của Docker cho phép kết nối ra `smtp.gmail.com:587`. Với máy công ty, hỏi quản trị mạng xem cổng SMTP này có bị chặn hay không. |
| SMTP còn là `mailpit` | Kiểm tra sáu dòng Gmail trong `.env` đã bỏ `#`. Sau khi các job hiện tại xong, chạy `docker compose up -d --no-deps airflow-scheduler airflow-webserver` để áp dụng thay đổi. |
| DAG thử xanh nhưng Gmail trống | Tìm theo Run ID trong Gmail. Xem log callback ở `infrastructure/airflow/logs/scheduler/`, tìm file `alert_smoke_test.py.log`. Kiểm tra thêm `docker compose logs --tail 100 airflow-scheduler`. |
| `ORA-00942` khi chạy Bronze | Kiểm tra bốn bảng nguồn nằm trong schema của `ORACLE_APP_USER` tại `XEPDB1`. |
| Bronze hoàn tất nhưng Silver hoặc Gold chưa chạy | Kiểm tra các công tắc DAG và **Grid → task tạo dataset**. Nếu task nguồn thất bại hoặc bị bỏ qua, dataset tương ứng chưa được cập nhật. |

Khi nghỉ làm, dùng `docker compose stop` để giữ lại dữ liệu và cấu hình Connection. Khi làm tiếp, mở Docker Desktop và chạy `docker compose start` trong thư mục dự án. Tránh `docker compose down -v` khi cần giữ dữ liệu, vì tùy chọn `-v` xóa cả volume chứa PostgreSQL, Oracle và MinIO. [Docker — Compose down](https://docs.docker.com/reference/cli/docker/compose/down/) · [Hướng dẫn vận hành của dự án](huong-dan-chay-ha-tang.md)

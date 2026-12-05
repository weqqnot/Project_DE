# Dựng và nghiệm thu Project DE trên Windows

Hướng dẫn dành cho đồng đội lần đầu dựng lab Windows x64. Làm lần lượt từ bước 1 đến bước 7. Mỗi bước có kết quả để tự kiểm tra trước khi đi tiếp. Bước 8 và 9 dành cho buổi demo có yêu cầu thông báo hoặc báo cáo định kỳ.

**Phạm vi kiểm chứng.** Ngày 03/12/2026, pipeline Oracle + CSV đã chạy thành công trên một project Compose riêng với volume mới và bộ mẫu ở mục 5. MinIO tự tạo bucket `lakehouse`. Trino đọc được 2 dòng Gold, tổng 70,00 USD, và tệp nằm trong `s3://lakehouse/`. Lượt này dùng image đã build và chứng chỉ Trino của lab. Trên stack chính, truy vấn qua SQL Lab và lượt chạy lại với cùng dữ liệu cũng đã được đối soát.

**Chọn đúng máy** — dùng máy lab riêng hoặc môi trường riêng đã được nhóm cấp. Compose của dự án có tên container và cổng host cố định. Clone sang thư mục khác trên cùng một Docker Engine vẫn có thể đụng tên hoặc cổng của stack đang chạy.

## Hiểu luồng trước khi bật máy

```text
Oracle + CSV → Spark nạp Bronze → Spark xử lý Silver → Spark tạo Gold
Airflow quyết định khi nào chạy từng bước.
Iceberg quản lý bảng và snapshot. MinIO giữ các tệp dữ liệu.
Trino đọc bảng Iceberg. Superset SQL Lab gửi SQL qua Trino.
PostgreSQL giữ metadata của Airflow, Superset và Iceberg Catalog.
```

**Snapshot** là một phiên bản của bảng tại thời điểm ghi. **Metadata** là thông tin quản lý như tên bảng, lịch sử chạy và vị trí tệp. Spark gọi catalog là `lakehouse`, Trino gọi là `iceberg`, cả hai cùng dùng Iceberg REST và bucket MinIO `lakehouse`.

| Muốn tìm hiểu điều gì? | Mở tệp nào? |
|---|---|
| Dịch vụ dùng cổng nào, đợi ai và lưu dữ liệu ở đâu | [docker-compose.yml](../docker-compose.yml), [bản giải thích Compose](docker-compose-guide.md) |
| Chỗ điền cấu hình riêng của máy | [Mẫu .env](../.env.example) |
| Spark kết nối Iceberg, MinIO và dùng bao nhiêu RAM | [spark-defaults.conf](../infrastructure/spark/conf/spark-defaults.conf) |
| Trino kết nối nguồn nào | [Catalog Iceberg](../infrastructure/trino/etc/catalog/iceberg.properties), [catalog Oracle](../infrastructure/trino/etc/catalog/oracle.properties) |
| Airflow gửi job gì và vì sao Silver, Gold tự chạy | [Bronze](../infrastructure/airflow/dags/bronze_ingestion_dag.py), [Silver](../infrastructure/airflow/dags/silver_transformation_dag.py), [Gold](../infrastructure/airflow/dags/gold_serving_dag.py) |

## 1. Chuẩn bị Windows và Docker

1. Cài Git for Windows và Docker Desktop, chọn backend WSL 2 và Linux containers. Tài liệu của nhóm dự kiến cần khoảng 8 GB RAM trống cho lab. Mở Docker Desktop và đợi máy chạy container sẵn sàng. [Git for Windows](https://git-scm.com/install/windows) · [Docker Desktop cho Windows](https://docs.docker.com/desktop/setup/install/windows-install/)
2. Mở PowerShell rồi chạy từng lệnh.

```powershell
git --version
wsl --status
docker compose version
docker info --format '{{.OSType}}/{{.Architecture}}'
```

**Xong bước này khi** Git và Compose in phiên bản, WSL hoạt động và Docker báo hệ điều hành `linux`. Nếu PowerShell báo `Cannot connect to the Docker daemon`, mở Docker Desktop và chạy lại lệnh cuối.

## 2. Lấy mã nguồn và tạo cấu hình máy

1. Clone đúng nhánh vào thư mục chưa có bản clone cùng tên. Dùng thư mục khác nếu không có quyền ghi vào `C:\repo`.

```powershell
New-Item -ItemType Directory -Path C:\repo -Force | Out-Null
Set-Location C:\repo
git clone --branch ngntrongnam https://github.com/weqqnot/Project_DE.git
Set-Location .\Project_DE
git rev-parse --short HEAD
git status --short --branch
Test-Path .\docker-compose.yml
<<<<<<< HEAD
Test-Path .\infrastructure\airflow\plugins\dag_common.py
Test-Path .\infrastructure\airflow\dags\alert_smoke_test.py
Select-String -Path .\docker-compose.yml -Pattern 'AIRFLOW_ALERT_SMTP_HOST'
=======
>>>>>>> 2e0d647152fd33f339b02fbf2f880c883ae81350
```

2. Ghi mã commit vừa in để nhóm biết chính xác bản nào đã được dựng. Từ đây chạy lệnh ở thư mục chứa `docker-compose.yml`.
3. Tạo `.env` nếu máy chưa có. Lượt đầu dùng giá trị lab trong mẫu. Giữ `.env` ngoài Git và giữ các dòng Gmail ở trạng thái comment để sử dụng Mailpit nội bộ.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Giá trị Oracle và MinIO phải khớp ở các nơi dùng chúng. Nếu nhóm cấp thông tin kết nối khác, đọc mục đồng bộ cấu hình trong README trước khi sửa. Trên Windows, mở Trino tại `https://localhost:8082`. Superset trong Docker gọi `https://trino:8443`. [Cách đồng bộ cấu hình](../README.md#2-cài-đặt-lần-đầu-sau-khi-clone) · [Mạng trong Docker Compose](https://docs.docker.com/compose/how-tos/networking/)

<<<<<<< HEAD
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
=======
Tạo chứng chỉ và hai tài khoản Trino theo [bước chuẩn bị xác thực](xac-thuc-trino.md#3-chuẩn-bị-mật-khẩu-và-chứng-chỉ) trước khi chạy Compose.
>>>>>>> 2e0d647152fd33f339b02fbf2f880c883ae81350

```powershell
Test-Path .env
docker compose config --quiet
```

**Xong bước này khi** `Test-Path` trả `True` và `docker compose config --quiet` kết thúc thành công. Lệnh thứ hai kiểm tra Compose đọc được cấu hình.

## 3. Bật hạ tầng lõi và kiểm tra từng dịch vụ

```powershell
docker compose up -d --build oracle-db spark-worker trino airflow-scheduler airflow-webserver superset mailpit
docker compose ps -a
```

Lần đầu Docker tải image và build các thành phần tùy chỉnh. Compose sẽ tự bật các dịch vụ phụ thuộc như PostgreSQL, MinIO, Iceberg REST và Spark Master. Mailpit nhận thư nội bộ mà Airflow gửi trong quá trình thử. [Thứ tự khởi động của Compose](https://docs.docker.com/compose/how-tos/startup-order/)

| Kiểm tra | Cần thấy |
|---|---|
| `airflow-init` và `superset-init` trong `docker compose ps -a` | `Exited (0)` vì đã hoàn thành bước khởi tạo chạy một lần. |
| Oracle, MinIO, PostgreSQL, Iceberg REST, Trino, Airflow Web, Superset và Mailpit | `Up` và `healthy` khi có healthcheck và dịch vụ đã sẵn sàng. |
| [Spark Master](http://localhost:8080) | Có worker `ALIVE`. Cấu hình lab cấp worker 2 core và 2 GB RAM. |
| [Airflow](http://localhost:8083) và [Superset](http://localhost:8088) | Mở được trang đăng nhập. Dùng tài khoản admin tương ứng trong `.env`. |

Kiểm tra scheduler, tình trạng đọc DAG, pool và bucket bằng PowerShell.

```powershell
docker compose exec -T airflow-scheduler airflow jobs check --job-type SchedulerJob --local
docker compose exec -T airflow-scheduler airflow dags list-import-errors -o table
docker compose exec -T airflow-scheduler airflow pools get default_pool
docker compose exec -T minio mc ls local
```

**Xong bước này khi** scheduler còn sống, danh sách lỗi import trống, có `default_pool` và MinIO có bucket `lakehouse`. Trong Airflow, giữ `bronze_ingestion`, `silver_transformation` và `gold_serving` ở trạng thái **Paused** đến khi chuẩn bị xong nguồn.

Lần dựng đầu, container scheduler có thể đã hiện `Up` trước khi gửi heartbeat. Nếu `airflow jobs check` báo `No alive jobs found`, đợi rồi kiểm tra lại. Chạy pipeline sau khi scheduler đã gửi heartbeat và cả ba DAG nghiệp vụ đã xuất hiện trong Airflow.

## 4. Kiểm tra đường đi Spark → Iceberg → MinIO → Trino

1. Mở [Airflow](http://localhost:8083), tìm `test_bronze_connectivity`, bật công tắc nếu đang Paused và bấm **Trigger DAG**. DAG này tạo dữ liệu nhỏ trong các bảng `test_connectivity`.
2. Mở **Grid** và đợi ba task xanh. Mở [Trino CLI qua HTTPS](xac-thuc-trino.md#dùng-cli-trong-docker), nhập mật khẩu của `hocvien` và dán khối SQL ở dấu nhắc `trino>`.

```sql
SELECT 1 AS step, 'Bronze' AS zone, count(*) AS rows_found FROM iceberg.bronze.test_connectivity
UNION ALL
SELECT 2, 'Silver', count(*) FROM iceberg.silver.test_connectivity
UNION ALL
SELECT 3, 'Gold', count(*) FROM iceberg.gold.test_connectivity
ORDER BY step;
```

**Xong bước này khi** Trino trả **Bronze 2, Silver 2, Gold 1**. Nếu một task đỏ, mở **Grid → task đỏ → Logs** để xem lỗi đầu tiên. [DAG kiểm tra kết nối](../tests/dags/test_bronze_connectivity_dag.py)

## 5. Chuẩn bị Oracle và CSV

Bronze đọc **cả hai nguồn**. Oracle cần bốn bảng `CUSTOMERS`, `PRODUCTS`, `STORES`, `SALES` trong schema `LAKEHOUSE` tại `XEPDB1`. CSV cần bốn thư mục `data/customers`, `data/products`, `data/stores`, `data/sales`, mỗi thư mục có file đặt tên `YYYY-MM-DD.csv`. Nếu đã được bàn giao bản dữ liệu thực, nạp các bảng Oracle và chép CSV theo cấu trúc đó. Dùng cấu trúc cột trong repo để đối chiếu. [Cấu hình nguồn Oracle và CSV](../src/config/bronze_tables.yaml) · [DDL cột Bronze](../src/sql/ddl/bronze/)

Nếu chỉ cần chạy thử toàn pipeline, dùng hai khối dưới đây trên **máy lab mới**, với `ORACLE_APP_USER=lakehouse` như `.env.example`. Các tên và giao dịch trong mẫu là dữ liệu giả. Nếu bảng Oracle đã có dữ liệu, bỏ qua cả hai khối và dùng bộ dữ liệu đã bàn giao.

### 5.1. Nạp bốn bảng Oracle mẫu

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

### 5.2. Tạo bốn file CSV mẫu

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

### 5.3. Kiểm tra cả hai nguồn trước khi bật pipeline

<<<<<<< HEAD
1. Trong Airflow, bật **`sales_pipeline`** trước, sau đó bật **`customers_pipeline`**, **`stores_pipeline`**, **`products_pipeline`**. Mỗi bảng có 1 DAG chạy Bronze → Silver → Gold của chính nó; `sales_pipeline` chờ tín hiệu dataset của cả ba bảng kia nên cần bật trước.
2. Với từng DAG `customers_pipeline`, `stores_pipeline`, `products_pipeline`: mở **Grid**, nếu scheduler chưa tạo run thì bấm **▶ Trigger DAG** một lần. Các job Spark chạy lần lượt (pool `spark` 1 slot) nên task chờ ở trạng thái `scheduled` là bình thường.
3. Khi task `done` của cả ba DAG xanh, Airflow tự tạo lượt chạy `sales_pipeline` (Bronze sales → Silver sales → `dim_date` → `fact_sales` → `dim_customers`). Đối chiếu email theo Run ID. [Airflow 2.9.3 — Data-aware scheduling](https://airflow.apache.org/docs/apache-airflow/2.9.3/authoring-and-scheduling/datasets.html#how-to-use-datasets-in-your-dags)
4. Khi Gold xanh, chạy câu SQL dưới đây. Với riêng bộ dữ liệu mẫu trên và volume mới, bảng `fact_sales` dự kiến có `2` dòng.
=======
Chạy các câu SQL sau trong Trino CLI.
>>>>>>> 2e0d647152fd33f339b02fbf2f880c883ae81350

```sql
SHOW TABLES FROM oracle.lakehouse;
SELECT 'customers' AS table_name, count(*) AS rows_found FROM oracle.lakehouse.customers
UNION ALL SELECT 'stores', count(*) FROM oracle.lakehouse.stores
UNION ALL SELECT 'products', count(*) FROM oracle.lakehouse.products
UNION ALL SELECT 'sales', count(*) FROM oracle.lakehouse.sales;
```

Kiểm tra các tệp CSV trong PowerShell.

```powershell
Get-ChildItem -Path data/customers,data/stores,data/products,data/sales -Filter '*.csv' -File |
    Select-Object DirectoryName,Name,Length
```

**Xong bước này khi** Oracle đọc được đủ bốn bảng và mỗi thư mục CSV có tệp đúng tên. Với dữ liệu mẫu ở trên, mỗi bảng Oracle có **1 dòng** và mỗi thư mục có đúng **1 tệp CSV**. Với dữ liệu thật, ghi số dòng nguồn mà DE bàn giao để làm mốc đối chiếu.

## 6. Chạy Bronze → Silver → Gold

1. Trong Airflow, bật `gold_serving`, rồi `silver_transformation`, rồi `bronze_ingestion`. Hai DAG phía sau cần ở trạng thái sẵn sàng nhận tín hiệu trước khi Bronze hoàn tất.
2. Vào **Grid** của Bronze. Nếu đã có lượt đang chờ hoặc đang chạy, theo dõi lượt đó. Nếu chưa có, bấm **Trigger DAG** một lần.
3. Khi hai task Oracle và CSV của Bronze xanh, xem lượt mà scheduler tạo ở Silver. Khi Silver xong, xem lượt Gold. Ghi lại **Run ID** của cả ba DAG. Đây là mã giúp tìm đúng log và bản ghi audit. [Airflow 2.9.3 — Dataset](https://airflow.apache.org/docs/apache-airflow/2.9.3/authoring-and-scheduling/datasets.html#how-to-use-datasets-in-your-dags)

| Tầng | Bạn cần hiểu điều gì? |
|---|---|
<<<<<<< HEAD
| `port is already allocated` | Xem dịch vụ nào chiếm cổng. Nếu đổi cổng host trong Compose, dùng cổng mới khi mở trình duyệt. Ví dụ đổi `8083:8080` thành `18083:8080` thì mở Airflow ở `localhost:18083`. |
| Init container `Exited (1)` | Chạy `docker compose logs --tail 100 airflow-init` hoặc thay bằng `superset-init`. Sửa lỗi gốc rồi chạy lại lệnh khởi động ở bước 4. |
| Airflow báo `No module named 'dag_common'` | Kiểm tra file `infrastructure/airflow/plugins/dag_common.py` có trong đúng thư mục đã clone. Chạy lại `airflow dags list-import-errors` như bước 4. |
| SMTP báo `535` | Kiểm tra Login và App Password đã nhập có đúng tài khoản Gmail, còn hiệu lực và đủ 16 ký tự liền nhau. Lưu lại Connection và trigger một run thử mới. |
| SMTP báo hết thời gian kết nối | Kiểm tra mạng của Docker cho phép kết nối ra `smtp.gmail.com:587`. Với máy công ty, hỏi quản trị mạng xem cổng SMTP này có bị chặn hay không. |
| SMTP còn là `mailpit` | Kiểm tra sáu dòng Gmail trong `.env` đã bỏ `#`. Sau khi các job hiện tại xong, chạy `docker compose up -d --no-deps airflow-scheduler airflow-webserver` để áp dụng thay đổi. |
| DAG thử xanh nhưng Gmail trống | Tìm theo Run ID trong Gmail. Xem log callback ở `infrastructure/airflow/logs/scheduler/`, tìm file `alert_smoke_test.py.log`. Kiểm tra thêm `docker compose logs --tail 100 airflow-scheduler`. |
| `ORA-00942` khi chạy Bronze | Kiểm tra bốn bảng nguồn nằm trong schema của `ORACLE_APP_USER` tại `XEPDB1`. |
| Bronze hoàn tất nhưng Silver hoặc Gold chưa chạy | Kiểm tra các công tắc DAG và **Grid → task tạo dataset**. Nếu task nguồn thất bại hoặc bị bỏ qua, dataset tương ứng chưa được cập nhật. |
=======
| Bronze | Spark đọc dữ liệu từ hai nguồn. Hai bảng bán hàng `sales_db` và `sales_csv` tách theo nguồn. |
| Silver | Spark chuẩn hóa dữ liệu, kiểm tra khóa và chỉ chuyển các dòng hợp lệ sang bảng dùng tiếp. |
| Gold | Spark tạo `fact_sales` và các bảng chiều để người dùng có thể hỏi về doanh thu, sản phẩm hoặc cửa hàng. |
>>>>>>> 2e0d647152fd33f339b02fbf2f880c883ae81350

Khi Gold xanh, chạy các câu SQL sau trong Trino CLI.

```sql
SELECT 'Bronze Oracle' AS stage, count(*) AS sales_rows FROM iceberg.bronze.sales_db
UNION ALL SELECT 'Bronze CSV', count(*) FROM iceberg.bronze.sales_csv
UNION ALL SELECT 'Silver', count(*) FROM iceberg.silver.sales
UNION ALL SELECT 'Gold', count(*) FROM iceberg.gold.fact_sales;

SELECT _source_system, count(*) AS rows_found,
       count(DISTINCT sales_line_id) AS unique_keys,
       sum(gross_revenue_usd) AS gross_revenue_usd
FROM iceberg.gold.fact_sales
GROUP BY 1
ORDER BY 1;

SELECT file_path FROM iceberg.gold."fact_sales$files" LIMIT 1;
```

**Kết quả dự kiến với bộ mẫu và volume sạch** là Bronze Oracle **1**, Bronze CSV **1**, Silver **2**, Gold **2**. Gold có **1 khóa riêng mỗi nguồn**, doanh thu gộp **40,00 USD từ Oracle** và **30,00 USD từ CSV**. Đường dẫn tệp bắt đầu bằng `s3://lakehouse/`. Nếu dùng nguồn thật, đối chiếu theo số liệu của bộ đó ở bước 5.

Mở [Superset](http://localhost:8088), đăng nhập bằng tài khoản quản trị trong `.env` rồi [thiết lập kết nối Trino cho SQL Lab](xac-thuc-trino.md#6-nối-superset-sql-lab-với-trino). Chọn kết nối đó trong SQL Lab rồi chạy `SELECT count(*) FROM iceberg.gold.fact_sales`.

**Xong bước này khi** ba DAG xanh, Trino đọc đúng số dòng theo nguồn và SQL Lab trả cùng số dòng với Trino.

## 7. Chạy lại cùng dữ liệu để kiểm tra trùng

1. Lưu kết quả Gold của bước 6. Giữ nguyên bốn tệp CSV, bốn bảng Oracle và các volume. Chờ ba DAG của lượt đầu hoàn tất.
2. Trigger **Bronze** thêm một lần, rồi theo dõi Silver và Gold tự chạy. Ghi lại Run ID mới ở mỗi tầng.
3. Chạy lại khối SQL của bước 6. Số dòng, số khóa riêng và tổng tiền phải giữ nguyên. Với bộ mẫu, Gold vẫn có **2 dòng và tổng 70,00 USD**.
4. Dùng audit để xem từng bảng đã làm gì. Thay ba chuỗi trong dấu `< >` bằng Run ID của **lượt thứ hai**, giữ dấu nháy đơn bao quanh. Cột `batch_code` trong audit lấy giá trị từ Run ID.

```sql
SELECT dag_id, task_id, target_table, status, rows_written, snapshot_id
FROM iceberg.audit.etl_run_log
WHERE batch_code IN ('<Run ID Bronze>', '<Run ID Silver>', '<Run ID Gold>')
ORDER BY dag_id, task_id, target_table;
```

**Xong bước này khi** Airflow xanh, các bảng Bronze, Silver và `fact_sales` ghi `SKIPPED` với `rows_written = 0` trong audit, còn bốn bảng chiều Gold ghi `SUCCESS` vì cấu hình ghi đè toàn bảng. Một task Airflow có thể xanh dù audit báo bảng được bỏ qua vì task đã thực hiện thành công việc kiểm tra phần mới. [Cách Gold cập nhật bảng](../src/config/gold_tables.yaml)

## 8. Kiểm tra thông báo Airflow khi cần demo

### 8.1. Thử với Mailpit trên máy lab

Với `.env.example`, Airflow gửi thư vào Mailpit của stack. Kiểm tra thiết lập và mở [Mailpit](http://localhost:8025).

```powershell
docker compose exec -T airflow-scheduler airflow config get-value smtp smtp_host
docker compose exec -T airflow-scheduler airflow config get-value email email_conn_id
```

Kết quả mặc định là `mailpit` và `smtp_default`. Trong Airflow, bật `alert_smoke_test` nếu đang Paused rồi **Trigger DAG** từng ca.

| Giá trị ô `mode` | Trạng thái Airflow | Tiêu đề thư |
|---|---|---|
| `success` | Xanh | `[Airflow][SUCCESS] alert_smoke_test` |
| `failed` | Đỏ theo thiết kế | `[Airflow][FAILED] alert_smoke_test` |
| `killed` | Đỏ theo thiết kế | `[Airflow][FAILED] alert_smoke_test` |

Ca `killed` chỉ dừng tiến trình của task thử. Đối chiếu Run ID trong thư với Airflow. Dùng **Trigger DAG** để thử callback. Các nút đổi trạng thái trực tiếp trên UI không kích hoạt callback. [Airflow 2.9.3 — Callbacks](https://airflow.apache.org/docs/apache-airflow/2.9.3/administration-and-deployment/logging-monitoring/callbacks.html)

### 8.2. Dùng Gmail khi nhóm đã cấp tài khoản demo

1. Xác nhận với nhóm địa chỉ **gửi** và **nhận** trước khi trigger. Địa chỉ gửi lấy từ `AIRFLOW_ALERT_SMTP_FROM` trong `.env`. Địa chỉ nhận đang được đặt tại `AIRFLOW_ALERT_EMAIL_TO` trong [Compose](../docker-compose.yml).
2. Chuẩn bị khóa Fernet trong `.env` trước khi lưu mật khẩu vào Airflow. Nếu máy đã có khóa, giữ nguyên. Nếu đang dùng cơ sở dữ liệu Airflow cũ, dùng khóa ban đầu của cơ sở dữ liệu đó. [Airflow 2.9.3 — Fernet](https://airflow.apache.org/docs/apache-airflow/2.9.3/security/secrets/fernet.html)

```powershell
if (-not (Select-String -Path .env -Pattern '^\s*AIRFLOW__CORE__FERNET_KEY\s*=\s*\S+' -Quiet)) {
    if (Select-String -Path .env -Pattern '^\s*AIRFLOW__CORE__FERNET_KEY\s*=' -Quiet) {
        throw 'Comment dòng Fernet đang để trống trong .env rồi chạy lại.'
    }

    $keyBytes = New-Object byte[] 32
    $random = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    try { $random.GetBytes($keyBytes) } finally { $random.Dispose() }
    $fernetKey = [Convert]::ToBase64String($keyBytes).Replace('+', '-').Replace('/', '_')
    Add-Content -Path .env -Value "`r`nAIRFLOW__CORE__FERNET_KEY=$fernetKey"
    Remove-Variable fernetKey, keyBytes
}
```

3. Mở `.env`, bỏ dấu `#` ở sáu biến Gmail, rồi điền địa chỉ gửi đã được nhóm cấp. Giữ một dòng đang áp dụng cho mỗi biến.

```dotenv
AIRFLOW_ALERT_SMTP_CONN_ID=airflow_alerts_gmail
AIRFLOW_ALERT_SMTP_HOST=smtp.gmail.com
AIRFLOW_ALERT_SMTP_PORT=587
AIRFLOW_ALERT_SMTP_SSL=False
AIRFLOW_ALERT_SMTP_STARTTLS=True
AIRFLOW_ALERT_SMTP_FROM=your-demo-account@gmail.com
```

4. Đợi các DAG đang chạy kết thúc, sau đó cập nhật hai container Airflow và kiểm tra chúng đã nhận cấu hình.

```powershell
docker compose config --quiet
docker compose up -d --no-deps airflow-scheduler airflow-webserver
docker compose exec -T airflow-scheduler airflow jobs check --job-type SchedulerJob --local
docker compose exec -T airflow-scheduler airflow config get-value smtp smtp_host
docker compose exec -T airflow-scheduler airflow config get-value email email_conn_id
```

5. Khi thấy `smtp.gmail.com` và `airflow_alerts_gmail`, mở **Airflow → Admin → Connections** rồi tạo hoặc sửa connection có ID `airflow_alerts_gmail`. Chọn loại **SMTP**, máy chủ `smtp.gmail.com`, cổng `587`, Login là địa chỉ gửi, Password là App Password. App Password nhập trực tiếp trong Airflow. [Airflow 2.9.3 — Cấu hình email](https://airflow.apache.org/docs/apache-airflow/2.9.3/howto/email-config.html) · [Google — Tạo App Password](https://support.google.com/accounts/answer/185833)
6. Chạy lại các ca ở bước 8.1 và đối chiếu Run ID với thư trong hộp thư demo.

**Xong bước này khi** thư tới đúng kênh đã chọn và Run ID khớp. Nếu DAG đỏ hoặc xanh đúng dự kiến nhưng thư chưa tới, xem log callback của scheduler.

## 9. Bật Superset Reports nếu demo có báo cáo định kỳ

SQL Lab ở bước 6 chỉ cần Superset và Trino. Reports có thêm Redis để chuyển việc, worker để xử lý, beat để lập lịch và Mailpit để nhận thư lab. Việc bật các container chỉ là bước chuẩn bị. Cần có lịch báo cáo được nhóm thiết lập trong Superset để kiểm tra một lần gửi thật. [Cấu hình Superset trong dự án](../infrastructure/superset/superset_config.py) · [Superset Alerts and Reports](https://superset.apache.org/docs/configuration/alerts-reports/)

```powershell
docker compose up -d redis mailpit superset-worker superset-beat
docker compose ps -a redis mailpit superset-worker superset-beat
docker compose logs --tail 50 superset-worker superset-beat
```

**Xong bước này khi** Redis khỏe, worker và beat đều `Up`, lịch báo cáo có lượt thành công và Mailpit nhận được thư tương ứng. Nếu một service dừng, lưu trạng thái và log rồi báo người phụ trách trước khi đánh dấu đã kiểm tra.

## 10. Ghi kết quả nghiệm thu và dừng lab

| Điều cần lưu | Bằng chứng |
|---|---|
| Triển khai đúng bản | Mã commit, phiên bản Compose, kết quả `config --quiet` và `ps -a`. |
| Các dịch vụ kết nối được | Kết quả scheduler, worker `ALIVE`, bucket `lakehouse` và số **2 → 2 → 1** của DAG kiểm tra. |
| Nạp được hai nguồn | Run ID của Bronze, Silver, Gold, số dòng nguồn và kết quả Trino / SQL Lab ở bước 6. |
| Chạy lại an toàn | Run ID lượt thứ hai, số dòng, số khóa, tổng tiền trước và sau, cùng kết quả audit ở bước 7. |
| Thông báo và báo cáo định kỳ | Lưu Run ID, trạng thái và bằng chứng nhận thư nếu đã thực hiện bước 8 hoặc 9. |

**Mốc đã kiểm tra trên lab của nhóm** — lượt nạp từ đầu `e2e_both_20261130_150039` có **1.542.392 dòng Oracle, 50.000 dòng CSV và 547.661 dòng Gold**. Lượt chạy lại `e2e_replay_20261130_152852` xác nhận **không thêm dòng bán hàng**. Đây là bằng chứng của bộ dữ liệu lab đã dùng. Bộ mẫu trong hướng dẫn có kết quả dự kiến riêng là **2 dòng Gold**.

| Hiện tượng | Kiểm tra trước |
|---|---|
| Cổng bị chiếm hoặc tên container đã có | Chạy `docker ps -a` để xem container đang chiếm cổng hoặc tên. Dùng đúng môi trường riêng đã được cấp. |
| Init thoát với mã khác `0` | Chạy `docker compose logs --tail 100 airflow-init` hoặc thay bằng `superset-init`. Đọc lỗi đầu tiên trước khi chạy lại. |
| DAG không hiện hoặc báo lỗi import | Kiểm tra commit, rồi chạy lại `airflow dags list-import-errors` ở bước 3. |
| Bronze báo `ORA-00942` hoặc không tìm thấy tệp CSV | Quay lại bước 5 để kiểm tra schema Oracle, tên bảng, tên tệp và thư mục. |
| Silver hoặc Gold chưa xuất hiện | Kiểm tra DAG có đang Paused, task phát tín hiệu đã xanh và DAG có lượt trước đang chạy hay không. Xem Grid trước khi trigger thêm. |
| Gmail báo `535` hoặc không thấy thư | Kiểm tra Connection ID, tài khoản và App Password. Xem `docker compose logs --tail 100 airflow-scheduler` và log callback. |
| SQL Lab chưa có kết nối Trino | Kiểm tra đã bật Superset từ Compose của repo, rồi tạo kết nối và bật Expose in SQL Lab theo bước 6. |

Khi nghỉ, dùng `docker compose stop`. Khi làm tiếp, mở Docker Desktop rồi chạy `docker compose start` ở cùng thư mục. `docker compose down -v` xóa các volume của stack, gồm dữ liệu Oracle, MinIO và PostgreSQL. [Docker Compose down](https://docs.docker.com/reference/cli/docker/compose/down/) · [Runbook vận hành](lenh-van-hanh-giam-sat.md)

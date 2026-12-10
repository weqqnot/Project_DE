# 01. Cài đặt trên máy mới (Windows)

Làm lần lượt từ bước 1 đến bước 10, không bỏ bước. Mỗi bước có: **Làm** · **Đúng khi thấy** · **Nếu lỗi**.
Mọi lệnh chạy trong **PowerShell**, tại thư mục gốc repo (thư mục có `docker-compose.yml`), trừ khi bước đó ghi khác.

Xong tài liệu này, máy có đủ 19 service chạy trong Docker, dữ liệu mẫu đã đi qua Bronze → Silver → Gold và truy vấn được bằng Superset SQL Lab.
Muốn hiểu từng thành phần là gì: [03-kien-truc.md](03-kien-truc.md). Tài liệu này chỉ hướng dẫn **làm**.

---

## Bước 1. Kiểm tra máy và cài phần mềm

**Cần có:**

| Thứ cần | Tối thiểu |
|---|---|
| RAM máy | 12 GB (khuyến nghị 16 GB) |
| Ổ đĩa trống | 40 GB (lần đầu tải khoảng 18 GB image) |
| Thời gian | 1–2 giờ cho lần đầu |
| Phần mềm | Git for Windows, Docker Desktop (chọn **WSL 2** khi cài), Python 3 (tích **Add python.exe to PATH**) |

**Lưu ý:** mỗi máy chỉ chạy được **một** bộ hạ tầng này (tên container và cổng cố định). Máy đã chạy một bộ ở thư mục khác: vào thư mục đó, chạy `docker compose down` (lệnh này giữ dữ liệu). Chỉ `docker compose stop` thì chưa đủ.

**Làm:** mở Docker Desktop, đợi **Engine running**, rồi mở PowerShell mới:

```powershell
git --version
docker compose version
python --version
docker info --format '{{.OSType}}'
```

**Đúng khi thấy:** 3 dòng đầu in số phiên bản (Docker Compose ≥ 2.24.0); dòng cuối in `linux`.

**Nếu lỗi:**
- `Cannot connect to the Docker daemon`: Docker Desktop chưa chạy xong. Đợi **Engine running** rồi chạy lại.
- `python` không được nhận ra: cài lại Python, tích **Add to PATH**, mở PowerShell mới.

---

## Bước 2. Cấp RAM cho Docker

Quy tắc: `memory` = **RAM máy − 4 GB, tối đa 12 GB**; `swap` = 4 GB. Ví dụ máy 12 GB → `8GB`, máy 16 GB trở lên → `12GB`.

**Làm:**

```powershell
notepad "$env:USERPROFILE\.wslconfig"
```

Dán nội dung sau (đổi `8GB` cho đúng máy), lưu file:

```ini
[wsl2]
memory=8GB
swap=4GB
```

Tắt hẳn Docker và WSL rồi bật lại (bấm Restart trong Docker Desktop thì cấu hình **không** được áp dụng):

```powershell
docker desktop stop
wsl --shutdown
docker desktop start
# đợi khoảng 1 phút
docker info --format '{{.MemTotal}}'
```

**Đúng khi thấy:** một số byte gần bằng con số đã đặt (8GB → khoảng `8300000000`).

**Nếu lỗi:** lệnh `docker desktop` không tồn tại (bản cũ): tắt Docker Desktop bằng tay, chạy `wsl --shutdown`, mở lại Docker Desktop.

---

## Bước 3. Lấy code về máy

**Làm:**

```powershell
New-Item -ItemType Directory -Path C:\repo -Force | Out-Null
Set-Location C:\repo
git clone https://github.com/weqqnot/Project_DE.git
Set-Location C:\repo\Project_DE
git log --oneline -1
```

Nhóm chỉ định nhánh khác thì chạy thêm `git switch <tên nhánh>`.

**Đúng khi thấy:** dòng cuối in một mã commit. Ghi mã này lại để báo nhóm đang dựng bản nào.

**Nếu lỗi:** `already exists`: thư mục đã có bản clone cũ; dùng bản đó sau khi `git pull`, hoặc clone vào thư mục khác.

Từ đây trở đi, mọi lệnh chạy trong `C:\repo\Project_DE`.

---

## Bước 4. Tạo file `.env`

`.env` chứa mật khẩu và cài đặt riêng của máy. Git đã được cấu hình để bỏ qua file này: **không bao giờ đưa lên Git**. Ý nghĩa từng biến: [02-cau-hinh-env.md](02-cau-hinh-env.md).

**Làm:**

```powershell
Copy-Item .env.example .env
python -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
notepad .env
```

1. Copy chuỗi lệnh `python` in ra, dán vào sau dấu `=` của dòng `AIRFLOW__CORE__FERNET_KEY=`.
2. Thay các giá trị `change-me` bằng mật khẩu riêng. Máy thử nghiệm có thể giữ nguyên, nhưng **muốn đổi thì đổi ngay bây giờ**: đổi sau lần chạy đầu phải làm thêm bước (xem [02-cau-hinh-env.md mục 3](02-cau-hinh-env.md#3-đổi-mật-khẩu-sau-khi-đã-chạy)).
3. Lưu file, rồi kiểm tra:

```powershell
docker compose config --quiet
```

**Đúng khi thấy:** lệnh chạy xong mà **không in gì**.

**Nếu lỗi:**
- `Thieu AIRFLOW__CORE__FERNET_KEY`: chưa dán khoá hoặc chưa lưu file.
- Máy đã có PostgreSQL chiếm cổng 5432: đặt `POSTGRES_HOST_PORT=5433`.

---

## Bước 5. Tạo chứng chỉ và tài khoản Trino

Trino (cổng SQL vào lakehouse) chỉ nhận HTTPS và tên + mật khẩu. Bước này tạo chứng chỉ và 3 tài khoản `hocvien`, `superset_service`, `airflow_service` (ai dùng tài khoản nào: [09-tai-khoan-phan-quyen.md](09-tai-khoan-phan-quyen.md)).

**Làm:** chạy cả khối:

```powershell
$trinoFolder = Join-Path (Get-Location).Path 'infrastructure\trino'
$authFolder = Join-Path $trinoFolder '.auth'
New-Item -ItemType Directory -Force $authFolder | Out-Null
$authMount = "type=bind,source=$authFolder,target=/work"
$scriptMount = "type=bind,source=$trinoFolder\init-auth.sh,target=/init-auth.sh,readonly"
docker run --rm -it --user 1000:1000 --mount $authMount --mount $scriptMount --entrypoint sh httpd:2.4.71 /init-auth.sh hocvien superset_service airflow_service
```

Lệnh hỏi mật khẩu 3 lần theo thứ tự `hocvien`, `superset_service`, `airflow_service`; mỗi lần gõ 2 lần, ký tự **không hiện ra** là bình thường. Mật khẩu `airflow_service` không chứa `"` hoặc `\`.

Sau đó mở `.env`, điền:
- `TRINO_AIRFLOW_PASSWORD=` mật khẩu của `airflow_service`
- `TRINO_SUPERSET_PASSWORD=` mật khẩu của `superset_service`

Ghi mật khẩu `hocvien` vào trình quản lý mật khẩu: không có nơi nào khác lưu nó.

**Đúng khi thấy:** dòng cuối in `Trino authentication files are ready.`

**Nếu lỗi:** bị dừng giữa chừng thì chạy lại cả khối; tài khoản đã tạo được giữ nguyên, script chỉ hỏi tài khoản còn thiếu.

---

## Bước 6. Bật hạ tầng

**Làm:**

```powershell
docker compose up -d --build
```

Lần đầu mất **20–40 phút**. Xong thì đợi thêm 3–5 phút, rồi:

```powershell
docker compose ps -a --format "table {{.Service}}\t{{.Status}}"
```

**Đúng khi thấy:**

| Service | Trạng thái đúng |
|---|---|
| `minio-init`, `airflow-init`, `superset-init`, `airflow-log-cleanup` | `Exited (0)` (chạy một lần rồi tự tắt) |
| 15 service còn lại | `Up ... (healthy)` |

Còn `(health: starting)` thì đợi thêm 2 phút rồi chạy lại lệnh.

**Nếu lỗi:**
- `port is already allocated`: [07-xu-ly-su-co.md mục 1.1](07-xu-ly-su-co.md#11-cổng-bị-chiếm).
- `dependency failed to start: container trino is unhealthy`: Trino lần đầu khởi động chậm. Đợi 1 phút, chạy lại `docker compose up -d`.
- `The container name ... is already in use`: còn container của bộ cũ, xem lưu ý ở bước 1.
- Service `Exited (1)` hoặc `unhealthy`: `docker compose logs --tail 50 <service>`, rồi tra [07-xu-ly-su-co.md](07-xu-ly-su-co.md).

---

## Bước 7. Kiểm tra nhanh các đầu nối

**Làm:**

```powershell
docker compose exec airflow-scheduler curl -s http://iceberg-rest:8181/v1/config
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "SHOW CATALOGS"
```

Lệnh thứ hai hỏi mật khẩu `hocvien`.

**Đúng khi thấy:**
- Lệnh 1 in một chuỗi JSON có `"defaults"` và `"overrides"` (catalog Iceberg trả lời).
- Lệnh 2 in `iceberg`, `oracle`, `system`.

**Nếu lỗi:** lệnh 1 không in gì: `iceberg-rest` hoặc `postgres` chưa khoẻ. Lệnh 2 báo `Authentication failed`: sai mật khẩu, xem [09-tai-khoan-phan-quyen.md](09-tai-khoan-phan-quyen.md#đổi-mật-khẩu).

---

## Bước 8. Nối Superset với Trino

**Làm:**

```powershell
python infrastructure/scripts/dang_ky_trino_superset.py --env-file .env
```

Script tạo kết nối `Trino - Iceberg` (tài khoản `superset_service`, chỉ đọc) và bật SQL Lab; chạy lại nhiều lần vẫn an toàn.

Mở http://localhost:8088, đăng nhập bằng `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD`, vào **SQL → SQL Lab**, chọn database `Trino - Iceberg`, chạy:

```sql
SELECT current_user
```

**Đúng khi thấy:** kết quả `superset_service`.

**Nếu lỗi:**
- `Authentication failed`: `TRINO_SUPERSET_PASSWORD` trong `.env` khác mật khẩu đã gõ ở bước 5.
- `certificate verify failed`: chứng chỉ ở bước 5 chưa tạo xong; chạy lại bước 5 rồi `docker compose restart trino`.

---

## Bước 9. Chuẩn bị dữ liệu nguồn mẫu

Pipeline đọc 2 nguồn: **Oracle** (schema `LAKEHOUSE`) và **CSV** trong `data/<bảng>/YYYY-MM-DD.csv`. Dữ liệu thật không có trong repo: Oracle thật chỉ nằm trên máy DE (cách DE sao lưu: [08-sao-luu-khoi-phuc.md](08-sao-luu-khoi-phuc.md#3-oracle-nguồn-data-pump)), CSV trong `data/` bị `.gitignore`. Máy mới tạo **1 dòng mẫu mỗi nguồn** cho 4 bảng để kiểm hệ thống chạy thông. Cấu trúc nguồn: [04-mo-hinh-du-lieu.md](04-mo-hinh-du-lieu.md#1-nguồn).

### 9.1. Oracle

Copy cả khối (từ `@'` tới dòng `'@ | docker ...`), dán vào PowerShell:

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

**Đúng khi thấy:** 4 dòng, cột `ROW_COUNT` đều bằng `1`. Dòng đầu báo `SP2-0734: unknown command beginning "WHENEVER ..."` thì bỏ qua (ký tự ẩn PowerShell thêm vào).

**Nếu lỗi:** `Source tables already exist`: Oracle đã có dữ liệu, bỏ qua 9.1. Lỗi `ORA-` khác: chép nguyên dòng lỗi gửi nhóm.

### 9.2. CSV

```powershell
foreach ($folder in 'customers', 'stores', 'products', 'sales') {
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

Get-ChildItem -Path data -Recurse -Filter *.csv | Select-Object -ExpandProperty FullName
```

**Đúng khi thấy:** 4 đường dẫn kết thúc bằng `2026-01-02.csv`. Tên file **bắt buộc** dạng `YYYY-MM-DD.csv`: pipeline dựa vào ngày trong tên để biết file nào mới.

---

## Bước 10. Chạy pipeline lần đầu và chạy lại

**Làm:**
1. Mở http://localhost:8083, đăng nhập bằng `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`.
2. Bật công tắc của `bronze`, `silver`, `gold` **trước**, rồi bật `full_pipeline_DAG`. Các DAG khác để tắt (lý do: [06-van-hanh-pipeline.md](06-van-hanh-pipeline.md#1-các-dag-và-công-tắc)).
3. `full_pipeline_DAG` → nút **▶** → **Trigger DAG**, để trống 2 ô ngày → **Trigger**. Vừa bật công tắc mà Airflow đã tự chạy một lượt thì không cần bấm.
4. Đợi `full_pipeline_DAG` xanh (10–15 phút với dữ liệu mẫu).
5. Trong Superset SQL Lab (bước 8):

```sql
SELECT 'Bronze' AS tang, count(*) AS so_dong FROM iceberg.bronze.sales
UNION ALL SELECT 'Silver', count(*) FROM iceberg.silver.sales
UNION ALL SELECT 'Gold', count(*) FROM iceberg.gold.fact_sales
```

6. Trigger `full_pipeline_DAG` **thêm một lần nữa**, đợi xanh, chạy lại câu SQL trên.

**Đúng khi thấy:**
- Lần 1: Bronze `2`, Silver `2`, Gold `2` (1 đơn Oracle + 1 đơn CSV).
- Lần 2: số dòng **giữ nguyên**; trong DAG `bronze` các task màu hồng (**skipped** = không có dữ liệu mới). Đây là kết quả đúng: chạy lại không nhân đôi dữ liệu.

**Nếu lỗi:**
- `full_pipeline_DAG` đứng mãi ở `run_bronze` / `run_silver` / `run_gold`: DAG con tương ứng chưa bật công tắc.
- Ô task đỏ: mở DAG con chứa task đó → ô đỏ → **Logs**, đọc dòng lỗi đầu tiên; tra [07-xu-ly-su-co.md](07-xu-ly-su-co.md).
- Lỗi có `ORA-00942`: chưa làm bước 9.1.

Cài đặt xong. Vận hành hằng ngày: [06-van-hanh-pipeline.md](06-van-hanh-pipeline.md). Người dùng truy vấn dữ liệu: [10-huong-dan-nguoi-dung.md](10-huong-dan-nguoi-dung.md).

---

## Tắt và bật lại

```powershell
docker compose stop      # tắt khi nghỉ, GIỮ dữ liệu
docker compose up -d     # bật lại (mở Docker Desktop trước)
```

**Không** chạy `docker compose down -v`: lệnh này xoá volume, mất dữ liệu Oracle, MinIO, Postgres (metadata Airflow, Superset, danh mục Iceberg).

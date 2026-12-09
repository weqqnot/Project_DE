# Dựng hạ tầng Lakehouse trên máy mới (Windows) — làm theo từng bước

> Dành cho người **lần đầu** dựng hệ thống. Làm lần lượt từ bước 0 đến bước 12, **không bỏ bước**.
> Mỗi bước có 4 phần: **Để làm gì** · **Làm** · **Đúng khi thấy** · **Nếu lỗi**.
> Mọi lệnh chạy trong **PowerShell**, tại thư mục chứa `docker-compose.yml`, trừ khi bước đó ghi khác.
>
> **Trên nhánh `platform/ha-tang`:** chỉ có phần hạ tầng, nên làm được **bước 0 đến bước 8**. Bước 9–11 chạy pipeline, cần code `src/` và `data/` của nhánh `ngntrongnam`. Các tài liệu `docs/platform/...` được nhắc trong file này cũng nằm ở nhánh đó.

---

## Bước 0. Trước khi bắt đầu

**Sau khi làm xong, em có:**
- Một "nhà máy dữ liệu" mini gồm 19 chương trình chạy trong Docker.
- Dữ liệu mẫu đi qua 3 tầng: **Bronze** (thô) → **Silver** (sạch) → **Gold** (sẵn để báo cáo).
- Truy vấn được dữ liệu bằng SQL trên trình duyệt (Superset).

**Cần chuẩn bị:**

| Thứ cần | Tối thiểu |
|---|---|
| RAM máy | 12 GB (khuyến nghị 16 GB: máy 12 GB phải dùng swap khi chạy pipeline, log có cảnh báo swap; xem `docs/platform/van-hanh-platform.md` mục 2.2) |
| Ổ đĩa còn trống | 40 GB |
| Thời gian | Khoảng 1–2 giờ (lần đầu phải tải khoảng 18 GB image) |
| Mạng Internet | Có, để tải phần mềm và image |

**Lưu ý quan trọng:** mỗi máy chỉ chạy được **một** bộ hạ tầng này, vì tên container và cổng đã được cố định. Nếu máy đã từng chạy một bộ ở thư mục khác, vào thư mục đó và gỡ container của nó:

```powershell
docker compose down
```

Lệnh này **giữ nguyên dữ liệu**. Chỉ `docker compose stop` thì **chưa đủ**: container đã dừng vẫn giữ tên, nên bộ mới không tạo được container.

Muốn hiểu từng thành phần là gì, đọc `docs/platform/kien-thuc-data-platform.md`. Tài liệu này chỉ hướng dẫn **làm**.

---

## Bước 1. Cài phần mềm

**Để làm gì:** cài 3 công cụ mà các bước sau cần dùng.

**Làm:**
1. Cài **Git for Windows**: https://git-scm.com/install/windows
2. Cài **Docker Desktop**: https://docs.docker.com/desktop/setup/install/windows-install/
   - Khi cài, chọn **WSL 2** (không chọn Hyper-V).
   - Cài xong, mở Docker Desktop và đợi tới khi góc dưới hiện **Engine running**.
3. Cài **Python 3** (dùng để chạy script kiểm tra): https://www.python.org/downloads/
   - Khi cài, **tích ô "Add python.exe to PATH"**.
4. Mở **PowerShell mới**, rồi chạy từng lệnh:

```powershell
git --version
docker compose version
python --version
docker info --format '{{.OSType}}'
```

**Đúng khi thấy:** 3 dòng đầu in ra số phiên bản; dòng cuối in `linux`.

**Nếu lỗi:**
- `Cannot connect to the Docker daemon`: Docker Desktop chưa chạy. Mở nó, đợi **Engine running**, rồi chạy lại.
- `python` không được nhận ra: cài lại Python và tích ô **Add to PATH**, rồi mở PowerShell mới.

---

## Bước 2. Cấp RAM cho Docker

**Để làm gì:** mặc định Docker có thể lấy quá ít hoặc quá nhiều RAM. Bước này đặt một con số vừa đủ để hệ thống chạy ổn mà Windows không bị đơ.

**Làm:**
1. Chọn con số theo RAM máy em:

| RAM máy | Ghi `memory=` |
|---|---|
| 12 GB | `8GB` |
| 16 GB | `12GB` |
| Từ 20 GB trở lên | `12GB` |

   Quy tắc: lấy **RAM máy trừ 4 GB**, nhưng **không quá 12 GB**.

2. Mở file cấu hình bằng Notepad (Notepad sẽ hỏi tạo file mới, bấm **Yes**):

```powershell
notepad "$env:USERPROFILE\.wslconfig"
```

3. Dán nội dung sau, đổi `8GB` thành con số ở bảng trên, rồi **lưu file**:

```ini
[wsl2]
memory=8GB
swap=4GB
```

4. Tắt hẳn Docker và WSL, rồi bật lại (chỉ bấm Restart thì cấu hình **không** được áp dụng):

```powershell
docker desktop stop
wsl --shutdown
docker desktop start
```

5. Đợi khoảng 1 phút, rồi kiểm tra:

```powershell
docker info --format '{{.MemTotal}}'
```

**Đúng khi thấy:** một số gần bằng con số em đặt, tính bằng byte. Ví dụ đặt 8GB thì thấy khoảng `8300000000`.

**Nếu lỗi:** lệnh `docker desktop` không tồn tại (Docker Desktop bản cũ): tắt Docker Desktop bằng tay, chạy `wsl --shutdown`, rồi mở lại Docker Desktop.

---

## Bước 3. Lấy code về máy

**Để làm gì:** tải toàn bộ code của dự án về máy em.

**Làm:**

```powershell
New-Item -ItemType Directory -Path C:\repo -Force | Out-Null
Set-Location C:\repo
git clone --branch ngntrongnam https://github.com/weqqnot/Project_DE.git
Set-Location C:\repo\Project_DE
git log --oneline -1
```

**Đúng khi thấy:** dòng cuối in ra một mã commit (ví dụ `9b86b51 ...`). **Chép mã này lại** để báo nhóm em đã dựng bản nào.

**Nếu lỗi:**
- `already exists`: thư mục đã có bản clone cũ. Clone vào thư mục khác, hoặc dùng luôn bản cũ sau khi chạy `git pull`.
- Từ bước này về sau, **mọi lệnh đều chạy trong `C:\repo\Project_DE`**.

---

## Bước 4. Tạo file cấu hình `.env`

**Để làm gì:** file `.env` chứa mật khẩu và các cài đặt riêng của máy em. File này **không bao giờ được đưa lên git**; git đã được cấu hình để tự bỏ qua nó.

**Làm:**
1. Tạo `.env` từ file mẫu:

```powershell
Copy-Item .env.example .env
```

2. Sinh **Fernet key**. Đây là khoá để Airflow mã hoá mật khẩu nó lưu; thiếu khoá này thì hệ thống không chạy.

```powershell
python -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

   Lệnh in ra một chuỗi dài, ví dụ `kX3v...Q8=`. **Copy chuỗi đó.**

3. Mở `.env`:

```powershell
notepad .env
```

4. Tìm dòng `AIRFLOW__CORE__FERNET_KEY=`, dán chuỗi vừa copy vào **ngay sau dấu `=`**, rồi **lưu file**. Ví dụ:

```dotenv
AIRFLOW__CORE__FERNET_KEY=kX3v...Q8=
```

5. Các mật khẩu khác trong `.env` (`change...`) dùng được ngay cho máy thử nghiệm. Nếu muốn đổi, đổi **trước bước 6**: đổi sau khi đã chạy thì phải làm thêm các bước khác.

**Đúng khi thấy:** lệnh sau chạy xong mà **không in gì**:

```powershell
docker compose config --quiet
```

**Nếu lỗi:**
- `Thieu AIRFLOW__CORE__FERNET_KEY`: chưa dán key, hoặc chưa lưu file `.env`.
- Mật khẩu `SUPERSET_DB_PASSWORD` không được chứa các ký tự `@ : / ? #`.

---

## Bước 5. Tạo chứng chỉ và tài khoản Trino

**Để làm gì:** Trino là "cửa" để đọc dữ liệu bằng SQL. Cửa này có khoá:
- **Chứng chỉ** để kết nối được mã hoá (HTTPS).
- **Tài khoản và mật khẩu** để biết ai đang truy cập.

Bước này tạo 3 tài khoản:

| Tài khoản | Ai dùng |
|---|---|
| `hocvien` | Em, khi tự gõ SQL |
| `superset_service` | Superset (trang web truy vấn) |
| `airflow_service` | Airflow (gửi báo cáo hằng ngày) |

**Làm:**
1. Chạy cả khối sau. Lần đầu, Docker sẽ tải một image nhỏ.

```powershell
$trinoFolder = Join-Path (Get-Location).Path 'infrastructure\trino'
$authFolder = Join-Path $trinoFolder '.auth'
New-Item -ItemType Directory -Force $authFolder | Out-Null
$authMount = "type=bind,source=$authFolder,target=/work"
$scriptMount = "type=bind,source=$trinoFolder\init-auth.sh,target=/init-auth.sh,readonly"
docker run --rm -it --user 1000:1000 --mount $authMount --mount $scriptMount --entrypoint sh httpd:2.4.71 /init-auth.sh hocvien superset_service airflow_service
```

2. Lệnh sẽ hỏi mật khẩu **3 lần**, lần lượt cho `hocvien`, `superset_service`, `airflow_service`.
   - Mỗi lần hỏi `New password:` thì gõ mật khẩu, Enter, rồi gõ lại một lần nữa.
   - Ký tự gõ vào **sẽ không hiện ra**; đó là bình thường.
   - **Ghi 3 mật khẩu này ra giấy hoặc trình quản lý mật khẩu.** Mất thì phải làm lại bước này.
   - Mật khẩu của `airflow_service` **không được chứa** dấu `"` hoặc `\`.

3. Mở `.env` (`notepad .env`), tìm dòng `TRINO_AIRFLOW_PASSWORD=`, thay phần sau dấu `=` bằng **mật khẩu của `airflow_service`**, rồi lưu file.

**Đúng khi thấy:** dòng cuối in `Trino authentication files are ready.`

**Nếu lỗi:**
- Bị dừng giữa chừng: chạy lại cả khối. Tài khoản đã tạo được giữ nguyên, script chỉ hỏi những tài khoản còn thiếu.
- Muốn đặt lại mật khẩu: xem `docs/xac-thuc-trino.md` mục 7.

---

## Bước 6. Bật toàn bộ hạ tầng

**Để làm gì:** tải image, build các phần riêng của dự án, rồi bật cả 19 chương trình.

**Làm:**

```powershell
docker compose up -d --build
```

Lần đầu lệnh này mất **20–40 phút**, vì phải tải khoảng 18 GB. Những lần sau chỉ mất vài phút.

Chạy xong, đợi thêm **3–5 phút** để các chương trình khởi động hẳn, rồi xem trạng thái:

```powershell
docker compose ps -a --format "table {{.Service}}\t{{.Status}}"
```

**Đúng khi thấy:**

| Service | Trạng thái đúng |
|---|---|
| `minio-init`, `airflow-init`, `superset-init`, `airflow-log-cleanup` | `Exited (0)`. Đây là các chương trình chạy **một lần** để chuẩn bị, xong thì tự tắt |
| Tất cả service còn lại (15 service) | `Up ... (healthy)` |

Nếu vài service còn ghi `(health: starting)`, đợi thêm 2 phút rồi chạy lại lệnh.

**Nếu lỗi:**
- `ports are not available ... 5432`: máy em có sẵn PostgreSQL cài trên Windows đang dùng cổng 5432. Mở `.env`, đổi `POSTGRES_HOST_PORT=5432` thành `POSTGRES_HOST_PORT=5433`, lưu file, rồi chạy lại `docker compose up -d`.
- Cổng khác bị chiếm (`port is already allocated`): xem `docs/platform/runbook-ha-tang.md` mục 1.
- `dependency failed to start: container trino is unhealthy`: lần đầu Trino khởi động hơi chậm. Đợi 1 phút rồi chạy lại `docker compose up -d`.
- `The container name ... is already in use`: máy còn container của một bộ cũ. Xem lưu ý ở bước 0.
- Một service `Exited (1)` hoặc `unhealthy`: xem lỗi bằng `docker compose logs --tail 50 <tên service>`, rồi tra `docs/platform/runbook-ha-tang.md`.

---

## Bước 7. Kiểm tra hạ tầng bằng một lệnh

**Để làm gì:** một script chỉ đọc, tự kiểm tra 13 điểm quan trọng: service, MinIO, catalog, Spark, Trino, phân quyền, Superset, sao lưu, chứng chỉ, RAM, log và Oracle nguồn.

**Làm:**

```powershell
python infrastructure/scripts/platform_check.py
```

**Đúng khi thấy:** mỗi dòng bắt đầu bằng `[PASS]`, trừ các mục sau là **bình thường trên máy mới**:
- **Mục 3, 5, 8** báo `FAIL`, vì chưa có namespace và bảng Gold. Các bảng này chỉ xuất hiện sau khi chạy pipeline ở bước 10.
- **Mục 13** (`Oracle nguon`) báo `FAIL ... thieu bang nguon`, vì Oracle trên máy mới còn trống: dữ liệu Oracle thật chỉ nằm trên máy DE (xem lưu ý ở bước 9). Sau bước 9.1 mục này PASS.

Sau bước 10, chạy lại lệnh này: phải đạt **13/13 PASS**.

Sau khi hạ tầng khỏe mạnh, có thể làm theo hướng dẫn dựng Ops Dashboard (`docs/ops-dashboard-quickstart.md`, nhánh `ngntrongnam`) để tạo datasets/charts trên Superset và ghi snapshot Docker metrics vào PostgreSQL local.

**Nếu lỗi:** mục nào FAIL thì đọc phần ghi chú cuối dòng của mục đó, rồi tra `docs/platform/runbook-ha-tang.md`.

---

## Bước 8. Nối Superset với Trino

**Để làm gì:** Superset là trang web để gõ SQL. Bước này chỉ cho Superset biết cách vào Trino.

**Làm:**
1. Lấy nội dung chứng chỉ, rồi copy **toàn bộ** chữ được in ra, kể cả 2 dòng `BEGIN` và `END`:

```powershell
Get-Content -Raw infrastructure/trino/.auth/files/tls/ca.crt
```

2. Mở http://localhost:8088 và đăng nhập. Tên đăng nhập và mật khẩu là giá trị của `SUPERSET_ADMIN_USER` và `SUPERSET_ADMIN_PASSWORD` trong `.env`.
3. Vào **Settings** (góc phải trên) → **Database Connections** → **+ Database**.
4. Ở danh sách, chọn **Trino**. Nếu không thấy, chọn **Other**.
5. Điền:
   - **Display name:** `Trino - Iceberg`
   - **SQLAlchemy URI:** `trino://superset_service@trino:8443/iceberg`
6. Mở tab **Advanced**:
   - **Security → Root certificate:** dán chứng chỉ đã copy ở bước 8.1.
   - **Security → Secure extra:** dán đoạn sau, rồi thay `MAT_KHAU_SUPERSET_SERVICE` bằng mật khẩu của `superset_service` ở bước 5:

```json
{"auth_method": "basic", "auth_params": {"username": "superset_service", "password": "MAT_KHAU_SUPERSET_SERVICE"}}
```

   - **SQL Lab:** tích **Expose database in SQL Lab**.
7. Bấm **Connect** (hoặc **Finish**).
8. Vào **SQL → SQL Lab**, chọn database `Trino - Iceberg`, gõ câu sau rồi bấm **Run**:

```sql
SELECT current_user
```

**Đúng khi thấy:** kết quả là `superset_service`.

**Nếu lỗi:**
- `certificate verify failed`: chứng chỉ dán thiếu dòng `BEGIN` hoặc `END`. Copy lại.
- `Authentication failed`: sai mật khẩu `superset_service`.

---

## Bước 9. Chuẩn bị dữ liệu mẫu

**Để làm gì:** pipeline đọc dữ liệu từ **2 nguồn**:
- **Oracle**: một cơ sở dữ liệu.
- **File CSV**: nằm trong thư mục `data/`.

Máy mới chưa có dữ liệu nào, nên bước này tạo **1 dòng mẫu ở mỗi nguồn** cho 4 bảng: khách hàng, cửa hàng, sản phẩm, đơn hàng. Dữ liệu mẫu là dữ liệu giả.

> **Dữ liệu thật (nhóm chốt ngày 08/12/2026, phương án C):** bộ dữ liệu Oracle thật chỉ nằm trên máy của DE, không có trong repo, và `.gitignore` cũng bỏ qua CSV trong `data/`. Máy khác **không dựng lại được** đúng số liệu của báo cáo: demo dữ liệu thật chạy trên máy DE. Máy khác dùng một trong hai cách:
> - 1 dòng mẫu mỗi nguồn như bước này (kiểm hạ tầng chạy thông).
> - Bộ dữ liệu thử có sẵn kết quả kỳ vọng và các dòng lỗi DQ cố ý, chạy trên stack thử riêng: `infrastructure/scripts/stack_thu.ps1 chuan-bi` rồi `bat`; đối soát bằng `infrastructure/scripts/doi_soat_du_lieu_thu.py`.
>
> Oracle không nằm trong sao lưu tự động (`pg-backup` chỉ sao lưu Postgres). Cách DE tự sao lưu: `docs/platform/van-hanh-platform.md` mục 5.

### 9.1. Tạo 4 bảng Oracle mẫu

Copy **cả khối** (từ dòng `@'` đầu tiên tới dòng `'@ | docker ...` cuối cùng), dán vào PowerShell rồi Enter:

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

**Đúng khi thấy:** bảng kết quả có 4 dòng, cột `ROW_COUNT` đều bằng `1`.

Nếu dòng đầu tiên báo `SP2-0734: unknown command beginning "WHENEVER ..."` thì **bỏ qua**: đó là ký tự ẩn PowerShell thêm vào đầu văn bản, không ảnh hưởng kết quả.

**Nếu lỗi:**
- `Source tables already exist`: Oracle đã có dữ liệu. Bỏ qua bước 9.1.
- Lỗi khác bắt đầu bằng `ORA-`: chép nguyên dòng lỗi gửi nhóm.

### 9.2. Tạo 4 file CSV mẫu

Copy cả khối, dán vào PowerShell:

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

**Đúng khi thấy:** 4 đường dẫn kết thúc bằng `2026-01-02.csv`.

Tên file **phải** có dạng `YYYY-MM-DD.csv` (năm-tháng-ngày). Pipeline dựa vào ngày trong tên file để biết file nào là file mới.

---

## Bước 10. Chạy pipeline Bronze → Silver → Gold

**Để làm gì:** cho Airflow (bộ điều khiển) chạy toàn bộ quy trình xử lý dữ liệu.

Mỗi quy trình trong Airflow gọi là một **DAG**. Có 4 DAG chính:

| DAG | Làm gì | Khi nào chạy |
|---|---|---|
| `customers_pipeline` | Xử lý bảng khách hàng | Em bấm chạy |
| `stores_pipeline` | Xử lý bảng cửa hàng | Em bấm chạy |
| `products_pipeline` | Xử lý bảng sản phẩm | Em bấm chạy |
| `sales_pipeline` | Xử lý đơn hàng và tạo bảng báo cáo `fact_sales` | **Tự chạy** khi 3 DAG trên xong |

**Làm:**
1. Mở http://localhost:8083 và đăng nhập. Tên và mật khẩu là `AIRFLOW_ADMIN_USER` và `AIRFLOW_ADMIN_PASSWORD` trong `.env`.
2. Bật công tắc (nút gạt bên trái tên DAG) cho **`sales_pipeline` trước**, rồi bật 3 DAG còn lại.
3. Thường thì ngay khi bật công tắc, Airflow **tự chạy** 3 DAG `customers_pipeline`, `stores_pipeline`, `products_pipeline`: cột **Runs** hiện vòng tròn màu xanh lá nhạt. Nếu sau 1 phút DAG nào vẫn chưa chạy, bấm vào tên DAG đó rồi bấm nút **▶ (Trigger DAG)** ở góc phải.
4. Đợi khoảng **10–15 phút**. Các DAG chạy **lần lượt từng cái một**, nên thấy ô màu xám hoặc chữ `scheduled` là bình thường.
5. Khi 3 DAG trên xanh hết, `sales_pipeline` tự chạy. Đợi nó xanh.
6. Kiểm tra kết quả: vào **Superset → SQL Lab** (bước 8), chạy:

```sql
SELECT 'Bronze' AS tang, count(*) AS so_dong FROM iceberg.bronze.sales
UNION ALL SELECT 'Silver', count(*) FROM iceberg.silver.sales
UNION ALL SELECT 'Gold', count(*) FROM iceberg.gold.fact_sales
```

7. Chạy lại script kiểm tra: `python infrastructure/scripts/platform_check.py`

**Đúng khi thấy:**
- 4 DAG đều xanh.
- Bronze `2`, Silver `2`, Gold `2`: mỗi tầng có 1 đơn từ Oracle và 1 đơn từ CSV.
- Script kiểm tra đạt **12/12 PASS**.

**Nếu lỗi:**
- Một ô task màu đỏ: bấm vào ô đó → **Logs**, rồi đọc dòng lỗi đầu tiên.
- Lỗi có `ORA-00942`: chưa làm bước 9.1. Lỗi không tìm thấy CSV: kiểm tra bước 9.2.
- `sales_pipeline` không tự chạy: kiểm tra công tắc của nó đã bật chưa.

---

## Bước 11. Chạy lại để chắc chắn dữ liệu không bị nhân đôi

**Để làm gì:** pipeline tốt thì chạy lại bao nhiêu lần, dữ liệu cũng **không bị nhân đôi**.

**Làm:**
1. Bấm **▶ Trigger DAG** lại cho `customers_pipeline`, `stores_pipeline`, `products_pipeline`.
2. Đợi cả 4 DAG xanh (giống bước 10).
3. Chạy lại câu SQL ở bước 10.6.

**Đúng khi thấy:** số dòng **giữ nguyên** như lần trước: Bronze `2`, Silver `2`, Gold `2`. Trong Airflow, các task Bronze và Silver hiện màu hồng (**skipped**), nghĩa là "không có dữ liệu mới nên không làm gì". Đó là kết quả đúng.

---

## Bước 12. Tắt, bật lại và xử lý lỗi thường gặp

**Tắt khi nghỉ** (dữ liệu được giữ nguyên):

```powershell
docker compose stop
```

**Bật lại khi làm tiếp:** mở Docker Desktop, rồi chạy:

```powershell
Set-Location C:\repo\Project_DE
docker compose up -d
```

> ⚠️ **Không bao giờ** chạy `docker compose down -v` nếu chưa hiểu rõ: lệnh này **xoá sạch dữ liệu** (Oracle, MinIO, Postgres).

**Lỗi thường gặp:**

| Hiện tượng | Cách xử lý |
|---|---|
| Máy rất chậm, container tự khởi động lại | Thiếu RAM. Xem lại bước 2. Khi chạy pipeline có thể tạm tắt Superset: `docker compose stop superset superset-worker superset-beat` |
| `port is already allocated` | Cổng bị chương trình khác chiếm. Xem `docs/platform/runbook-ha-tang.md` mục 1 |
| Trino báo `Authentication failed` | Sai mật khẩu. Xem lại bước 5 |
| Superset không thấy `Trino - Iceberg` trong SQL Lab | Chưa tích **Expose database in SQL Lab** ở bước 8.6 |
| Đĩa đầy | `docker builder prune` (xoá cache build, an toàn) |
| Lỗi khác | Chạy `python infrastructure/scripts/platform_check.py`, rồi tra `docs/platform/runbook-ha-tang.md` |

---

## Phụ lục A. Thử email thông báo của Airflow (khi cần demo)

Hệ thống có sẵn **Mailpit**, một hộp thư giả: mọi email đều hiện tại http://localhost:8025, không gửi ra Internet.

> DAG `alert_smoke_test` nằm ở nhánh DataOps, chỉ có sau khi trưởng nhóm gộp nhánh.

1. Trong Airflow, bật DAG `alert_smoke_test`, rồi bấm **Trigger DAG**. Ô `mode` cho chọn `success`, `failed` hoặc `killed`.
2. Mở http://localhost:8025. Sẽ thấy thư `[Airflow][SUCCESS] alert_smoke_test` hoặc `[Airflow][FAILED] ...`.

Muốn gửi email thật qua Gmail thì cần tài khoản demo do nhóm cấp:
1. Trong `.env`, bỏ dấu `#` ở 6 dòng `AIRFLOW_ALERT_SMTP_...` và điền địa chỉ gửi.
2. Chạy `docker compose up -d airflow-scheduler airflow-webserver`.
3. Trong Airflow, vào **Admin → Connections**, tạo connection `airflow_alerts_gmail`:
   - Loại **SMTP**, host `smtp.gmail.com`, cổng `587`.
   - Login là địa chỉ gửi; Password là **App Password** của Gmail.

## Phụ lục B. Báo cáo định kỳ của Superset

Superset gửi được báo cáo theo lịch nhờ 3 container `redis`, `superset-worker`, `superset-beat`; cả 3 đã được bật ở bước 6. Lịch báo cáo do nhóm tạo trong Superset (**Settings → Alerts & reports**). Thư đến Mailpit (http://localhost:8025).

## Phụ lục C. Các trang web của hệ thống

| Trang | Địa chỉ | Đăng nhập bằng |
|---|---|---|
| Airflow (điều khiển pipeline) | http://localhost:8083 | `AIRFLOW_ADMIN_*` trong `.env` |
| Superset (gõ SQL) | http://localhost:8088 | `SUPERSET_ADMIN_*` trong `.env` |
| MinIO (kho file) | http://localhost:9001 | `MINIO_ROOT_*` trong `.env` |
| Spark (xem máy xử lý) | http://localhost:8080 | Không cần |
| Trino (xem truy vấn) | https://localhost:8082 | Tài khoản Trino ở bước 5 |
| Mailpit (hộp thư giả) | http://localhost:8025 | Không cần |

## Tài liệu liên quan
- Hiểu kiến trúc và từng công nghệ: `docs/platform/kien-thuc-data-platform.md`
- Xử lý sự cố hạ tầng: `docs/platform/runbook-ha-tang.md`
- Vận hành hằng ngày (sao lưu, RAM, dọn dữ liệu): `docs/platform/van-hanh-platform.md`
- Chi tiết bảo mật Trino, đổi mật khẩu: `docs/xac-thuc-trino.md`

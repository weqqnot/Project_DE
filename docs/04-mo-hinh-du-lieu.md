# 04. Mô hình dữ liệu

Định nghĩa cột chính thức nằm trong DDL: `src/sql/ddl/<namespace>/<bảng>.sql` (mỗi cột có `COMMENT`). Tài liệu này giải thích **khoá, cách ghi và luật nghiệp vụ**; khi lệch nhau, DDL là đúng.

Tên bảng trong tài liệu dùng dạng `<namespace>.<bảng>`. Trong Spark thêm tiền tố `lakehouse.`, trong Trino/SQL Lab thêm `iceberg.`.

---

## 1. Nguồn

| Thực thể | Oracle (`LAKEHOUSE.<BẢNG>`) | CSV (`data/<bảng>/YYYY-MM-DD.csv`) | Khoá nguồn |
|---|---|---|---|
| Khách hàng | `CUSTOMERS` | `data/customers/` | `customer_key` |
| Cửa hàng | `STORES` | `data/stores/` | `store_key` (`0` = kênh Online) |
| Sản phẩm | `PRODUCTS` | `data/products/` | `product_key` |
| Đơn hàng (dòng hàng) | `SALES` | `data/sales/` | `order_number` + `line_item` |

- Cột Oracle là chữ thường trong ngoặc kép (`"updated_at"`): viết SQL trên Oracle phải giữ ngoặc kép.
- Mỗi bảng nguồn có `updated_at` (thời điểm sửa ở nguồn) và `is_deleted` (xoá mềm). CSV không có `is_deleted`, Bronze gán `false`.
- Mã khoá **không duy nhất giữa 2 nguồn**: `customer_key = 1` ở Oracle và ở CSV là 2 khách khác nhau.
- Ánh xạ cột nguồn → Bronze: `src/config/bronze_tables.yaml`.

---

## 2. Bronze

4 bảng `bronze.customers`, `bronze.stores`, `bronze.products`, `bronze.sales`. Cột nghiệp vụ giữ nguyên như nguồn, thêm cột kỹ thuật:

| Cột | Ý nghĩa |
|---|---|
| `_ingested_at` | Thời điểm ghi vào Bronze. Bảng phân vùng theo ngày của cột này |
| `_batch_code` | Mã lô = run id của Airflow (vd `manual__2026-12-08T00:00:00+00:00`). Dùng để xoá đúng một lô |
| `_batch_id` | UUID của lần chạy job, khớp `audit.etl_run_log.batch_id` |
| `_source_system` | `oracle` hoặc `csv` |
| `_source_file`, `_file_date` | Tên file và ngày trong tên file (chỉ CSV) |

Bronze **chỉ ghi thêm**: cùng một dòng nguồn có thể xuất hiện nhiều lần (mỗi lần nguồn sửa, hoặc mỗi lần xử lý lại). Silver chọn bản mới nhất.

---

## 3. Silver

| Bảng | Khoá chính (surrogate) | Khoá nghiệp vụ | Cách ghi | Phân vùng |
|---|---|---|---|---|
| `silver.customers` | `customer_id` | `customer_code` | SCD2 | — |
| `silver.stores` | `store_id` | `store_code` | SCD2 | — |
| `silver.products` | `product_id` | `product_code` | SCD2 | — |
| `silver.sales` | `sales_line_id` | `order_number` + `line_item` | SCD1 (ghi đè) | `months(order_date)` |

**Khoá surrogate** = SHA-256 của `_source_system | khoá nguồn` (vd `customer_id = sha2('oracle|1')`), nên trùng mã giữa 2 nguồn không đụng nhau. Riêng `store_code = 0` (Online) dùng chung một `store_id` cho mọi nguồn. `silver.sales` có thêm `order_id` = SHA-256 của `_source_system | order_number`.

**SCD2** (3 bảng master): mỗi lần một trong các `tracked_columns` (khai báo trong `src/config/silver_tables.yaml`) thay đổi, dòng cũ được đóng và thêm dòng mới:

| Cột | Ý nghĩa |
|---|---|
| `valid_from` | Lúc phiên bản bắt đầu đúng (`updated_at` của nguồn; trống thì `_ingested_at`) |
| `valid_to` | Lúc phiên bản hết đúng; `NULL` = vẫn đang đúng |
| `is_current` | `true` = phiên bản mới nhất của khoá |

Lấy bản hiện tại: `WHERE is_current`. Xem lịch sử một khách: `WHERE customer_code = ... ORDER BY valid_from`.

**MERGE an toàn khi chạy lại:** bản nguồn cũ hơn không đè bản mới hơn (`source.updated_at >= target.updated_at`); cột theo dõi không đổi thì không sinh phiên bản mới.

**Cột kỹ thuật** thêm so với Bronze: `_silver_updated_at` (thời điểm MERGE vào Silver; mốc của Gold fact).

**Làm sạch và cột suy ra ở Silver:**

| Bảng | Xử lý |
|---|---|
| customers | `TRIM` mọi chuỗi; `city` viết hoa chữ đầu; `state_code` viết hoa; `zip_code` thêm số 0 đầu theo quốc gia (Mỹ, Đức, Pháp, Ý: 5 số; Úc: 4 số); `gender` theo BR-14 |
| stores | `store_name` = "Online Store" hoặc "`state` - `country`"; `store_type`, `store_size_tier` theo BR-03, BR-09/10 |
| products | `unit_margin_usd`, `margin_pct`; `price_tier` theo BR-11 |
| sales | Gắn `customer_id`, `store_id`, `product_id` từ bảng master Silver (không thấy → quarantine, DQ-05); `sales_channel`, `effective_delivery_date`, `delivery_days`, `delivery_status` theo BR-03, BR-04 |

---

## 4. Quarantine

Bảng chung `quarantine.silver_rejects` chứa mọi dòng không qua luật chất lượng từng dòng (DQ-01 … DQ-05) của cả 4 bảng Silver. Chỉ ghi thêm, phân vùng theo ngày `_quarantined_at`.

| Cột | Ý nghĩa |
|---|---|
| `table_rejects` | Bảng Silver của dòng lỗi: `customers` \| `stores` \| `products` \| `sales` |
| `_source_key` | Khoá nghiệp vụ dạng JSON, vd `{"order_number":"1001","line_item":1}` |
| `_error_code`, `_error_reason` | Mã luật vi phạm (vd `DQ-02,DQ-05`) và mô tả |
| `_raw_payload` | Toàn bộ dòng gốc dạng JSON |
| `_retry_status` | Luôn `PENDING` (bảng chỉ ghi thêm, không cập nhật). Đừng dựa vào cột này |
| `_ingested_at`, `_batch_code`, `_quarantined_at` | Mốc Bronze của dòng, lô chạy, thời điểm bị loại |

Cách xử lý dòng lỗi: [07-xu-ly-su-co.md mục 3.4](07-xu-ly-su-co.md#34-dòng-lỗi-trong-quarantine).

---

## 5. Gold (star schema)

```mermaid
erDiagram
    fact_sales }o--|| dim_date : order_date_key
    fact_sales }o--o| dim_date : delivery_date_key
    fact_sales }o--|| dim_customers : customer_id
    fact_sales }o--|| dim_stores : store_id
    fact_sales }o--|| dim_products : product_id
    agg_customer_segment ||--|| dim_customers : customer_id
```

| Bảng | Khoá chính | Một dòng là | Nguồn | Cách ghi |
|---|---|---|---|---|
| `gold.dim_date` | `date_key` (YYYYMMDD) | 1 ngày | Khoảng ngày của `silver.sales`, `silver.stores` | Tính lại, MERGE |
| `gold.dim_customers` | `customer_id` | 1 khách (bản hiện tại) | `silver.customers WHERE is_current` | Tính lại, MERGE dòng đổi |
| `gold.dim_stores` | `store_id` | 1 cửa hàng | `silver.stores WHERE is_current` | như trên |
| `gold.dim_products` | `product_id` | 1 sản phẩm | `silver.products WHERE is_current` | như trên |
| `gold.fact_sales` | `sales_line_id` | 1 dòng hàng của đơn | `silver.sales` + giá từ `silver.products` | Chỉ phần mới theo `_silver_updated_at`, MERGE; phân vùng `months(order_date)` |
| `gold.agg_customer_segment` | `customer_id` | 1 khách | `silver.customers` + `gold.fact_sales` | Tính lại, MERGE; chạy **sau** `fact_sales` |

Mọi bảng Gold ghi copy-on-write. Dim không xoá dòng: khách/sản phẩm/cửa hàng bị xoá ở nguồn vẫn còn với `is_deleted = true` để fact không mất khoá ngoại.

**Cột đáng chú ý:**

| Bảng | Cột |
|---|---|
| `dim_customers` | `age`, `age_group` (BR-13); `name`, `zip_code`, `birthday` là **dữ liệu cá nhân (PII)** |
| `dim_stores` | `is_online`, `store_age_years`, `is_default_open_date` (`open_date = 2010-01-01`, nghi là giá trị mặc định của nguồn) |
| `dim_products` | `price_tier`, `unit_margin_usd`, `margin_pct` (giá **hiện hành**) |
| `fact_sales` | `unit_price_usd`, `unit_cost_usd` (giá **lúc dòng được nạp lần đầu**, BR-05), `gross_revenue_usd`, `total_cost_usd`, `gross_profit_usd`, `delivery_days`, `is_deleted` |
| `agg_customer_segment` | `total_orders`, `lifetime_revenue_usd`, `first_order_date`, `last_order_date`, `customer_segment` (BR-12) |

Đếm số đơn: `count(DISTINCT order_id)`; mặc định lọc `WHERE NOT is_deleted`.

---

## 6. Luật nghiệp vụ (BR)

| Mã | Luật | Áp dụng ở |
|---|---|---|
| BR-03 | `store_code = 0` → kênh `ONLINE`, còn lại `IN_STORE` | `silver.stores.store_type`, `silver.sales.sales_channel` |
| BR-04 | Ngày nhận hiệu lực: `IN_STORE` = `order_date`, `ONLINE` = `delivery_date`. Trạng thái: `IN_STORE_PICKUP` \| `DELIVERED` \| `PENDING` (Online chưa có ngày giao) | `silver.sales` |
| BR-05 | Giá bán/giá vốn trong fact chụp lúc dòng nạp lần đầu, không ghi đè khi dòng được sửa | `gold.fact_sales` |
| BR-06 | Giá bán phải > 0 (vi phạm → DQ-02) | `silver.products` |
| BR-07 | Số lượng phải > 0 (vi phạm → DQ-02) | `silver.sales` |
| BR-09/10 | Hạng diện tích: Online → `ONLINE`; < 500 m² `SMALL`; < 1500 m² `MEDIUM`; còn lại `LARGE` | `silver.stores.store_size_tier` |
| BR-11 | Hạng giá: < 50 USD `BUDGET`; < 500 USD `MID_RANGE`; còn lại `PREMIUM` | `silver.products.price_tier` |
| BR-12 | Phân khúc khách: `VIP` = top 10% doanh thu trọn đời trong số khách đã mua cùng nguồn (ưu tiên trước); `ONE_TIME` = đúng 1 đơn; `REPEAT` = từ 2 đơn; `REGISTERED_ONLY` = chưa mua | `gold.agg_customer_segment` (tỉ lệ VIP: `vip_top_pct` trong `gold_tables.yaml`) |
| BR-13 | Tuổi tính theo ngày chạy Gold; nhóm `<25`, `25-34`, `35-44`, `45-54`, `55-64`, `65+`, `Unknown` | `gold.dim_customers` |
| BR-14 | Giới tính chuẩn hoá: `Male` \| `Female`, còn lại `Unknown` | `silver.customers.gender` |

---

## 7. Audit

| Bảng | Một dòng là | Cột hay dùng |
|---|---|---|
| `audit.etl_run_log` | 1 job xử lý 1 bảng trong 1 lần chạy | `batch_code`, `dag_id`, `task_id`, `target_table`, `source_system`, `load_mode` (`incremental` \| `reload` \| `merge` \| `full`), `watermark_from`, `watermark_to`, `rows_read`, `rows_written`, `snapshot_id`, `status` (`SUCCESS` \| `SKIPPED` \| `FAILED`), `error_message`, `started_at`, `duration_sec` |
| `audit.dq_check_results` | 1 lần kiểm tra 1 luật trên 1 bảng | `batch_code`, `layer`, `table_name`, `rule_code`, `check_name`, `severity`, `status` (`PASS` \| `WARN` \| `FAIL`), `expected_value`, `actual_value`, `rows_failed`, `sample_failed_keys`, `checked_at` |

`snapshot_id` trong `etl_run_log` là snapshot Iceberg do lần ghi tạo ra, dùng để lùi bảng khi cần. Không xoá dữ liệu audit, kể cả khi lùi một lô sai.

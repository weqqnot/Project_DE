# 10. Hướng dẫn người dùng: truy vấn dữ liệu

Dành cho người cần **đọc** dữ liệu bán hàng (phân tích, đối soát, báo cáo). Không cần biết Docker hay Spark.

Công cụ: **Superset SQL Lab** (trang web gõ SQL). Dữ liệu chỉ đọc: không có câu SQL nào ở đây làm thay đổi dữ liệu.

---

## 1. Mở SQL Lab

1. Mở http://localhost:8088, đăng nhập bằng tài khoản Superset được cấp.
2. Menu **SQL → SQL Lab**.
3. Ô **Database** chọn `Trino - Iceberg`; ô **Schema** chọn `gold`.
4. Gõ câu SQL, bấm **Run** (hoặc `Ctrl + Enter`).

**Đúng khi thấy:** chạy `SELECT current_user` ra `superset_service`.

**Nếu lỗi:** không thấy `Trino - Iceberg` → báo người vận hành (kết nối chưa được tạo, [01-cai-dat.md bước 8](01-cai-dat.md#bước-8-nối-superset-với-trino)).

---

## 2. Nên đọc bảng nào

Dùng các bảng **`gold`**. Đây là dữ liệu đã làm sạch, kiểm tra chất lượng và sắp sẵn cho phân tích.

| Bảng | Dùng để |
|---|---|
| `gold.fact_sales` | Doanh thu, số lượng, lợi nhuận theo từng dòng hàng của đơn |
| `gold.dim_date` | Lọc / nhóm theo năm, quý, tháng, tuần, ngày trong tuần |
| `gold.dim_customers` | Thông tin khách: giới tính, khu vực, nhóm tuổi |
| `gold.dim_stores` | Cửa hàng: quốc gia, bang, loại (Online / tại cửa hàng), hạng diện tích |
| `gold.dim_products` | Sản phẩm: ngành hàng, thương hiệu, hạng giá |
| `gold.agg_customer_segment` | Số đơn, doanh thu trọn đời, phân khúc của từng khách (`VIP`, `REPEAT`, `ONE_TIME`, `REGISTERED_ONLY`) |

Ý nghĩa từng cột: [04-mo-hinh-du-lieu.md mục 5](04-mo-hinh-du-lieu.md#5-gold-star-schema). Trong SQL Lab, bấm tên bảng ở khung trái để xem danh sách cột.

Tên bảng đầy đủ khi gõ SQL: `iceberg.gold.<bảng>` (đã chọn schema `gold` thì gõ `<bảng>` là đủ).

---

## 3. Quy ước cần nhớ

| Quy ước | Vì sao |
|---|---|
| Lọc `WHERE NOT f.is_deleted` khi tính doanh thu, số đơn | Dòng bị xoá ở nguồn vẫn được giữ lại với `is_deleted = true` |
| Đếm đơn bằng `count(DISTINCT order_id)`, không đếm `order_number` | Số đơn trùng nhau giữa 2 nguồn Oracle và CSV; `order_id` đã phân biệt nguồn |
| Nối fact với dim bằng cột `*_id` (`customer_id`, `store_id`, `product_id`) và `order_date_key = date_key` | Cột `*_code` là mã gốc, **trùng nhau giữa 2 nguồn** |
| Giá trong `fact_sales` là giá **lúc bán**; giá trong `dim_products` là giá **hiện hành** | Tính doanh thu dùng cột của fact |
| `dim_stores.is_online = true` là kênh Online | Loại ra khi phân tích theo quốc gia / diện tích |
| Không chọn cột `name`, `zip_code`, `birthday` của `dim_customers` trừ khi được phép | Dữ liệu cá nhân (PII) |
| Thời gian trong cột `_*_at` là **UTC** (giờ VN = UTC + 7) | Cột kỹ thuật của pipeline |

---

## 4. Câu SQL mẫu

**Doanh thu và lợi nhuận theo tháng:**

```sql
SELECT d.year_month,
       count(DISTINCT f.order_id)  AS so_don,
       sum(f.quantity)             AS so_luong,
       sum(f.gross_revenue_usd)    AS doanh_thu_usd,
       sum(f.gross_profit_usd)     AS loi_nhuan_usd
FROM iceberg.gold.fact_sales f
JOIN iceberg.gold.dim_date d ON f.order_date_key = d.date_key
WHERE NOT f.is_deleted
GROUP BY d.year_month
ORDER BY d.year_month
```

**Top 10 sản phẩm theo doanh thu năm 2020:**

```sql
SELECT p.product_name, p.category, sum(f.gross_revenue_usd) AS doanh_thu_usd
FROM iceberg.gold.fact_sales f
JOIN iceberg.gold.dim_products p ON f.product_id = p.product_id
WHERE NOT f.is_deleted AND f.order_date BETWEEN DATE '2020-01-01' AND DATE '2020-12-31'
GROUP BY p.product_name, p.category
ORDER BY doanh_thu_usd DESC
LIMIT 10
```

**Doanh thu theo kênh và quốc gia:**

```sql
SELECT f.sales_channel, s.country, sum(f.gross_revenue_usd) AS doanh_thu_usd
FROM iceberg.gold.fact_sales f
JOIN iceberg.gold.dim_stores s ON f.store_id = s.store_id
WHERE NOT f.is_deleted
GROUP BY f.sales_channel, s.country
ORDER BY doanh_thu_usd DESC
```

**Số khách theo phân khúc:**

```sql
SELECT customer_segment, count(*) AS so_khach, sum(lifetime_revenue_usd) AS doanh_thu_usd
FROM iceberg.gold.agg_customer_segment
GROUP BY customer_segment
ORDER BY doanh_thu_usd DESC
```

**Thời gian giao hàng trung bình (Online) theo tháng:**

```sql
SELECT d.year_month, avg(f.delivery_days) AS so_ngay_tb
FROM iceberg.gold.fact_sales f
JOIN iceberg.gold.dim_date d ON f.order_date_key = d.date_key
WHERE f.sales_channel = 'ONLINE' AND f.delivery_status = 'DELIVERED' AND NOT f.is_deleted
GROUP BY d.year_month
ORDER BY d.year_month
```

---

## 5. Lưu và xuất kết quả

- **Lưu câu SQL:** bấm **Save** cạnh nút Run, đặt tên. Xem lại ở **SQL → Saved Queries**.
- **Lịch sử:** tab **Query history** dưới khung kết quả.
- **Xuất CSV:** sau khi chạy, bấm **Download → CSV** (hoặc **Copy to clipboard**) trên khung kết quả.
- SQL Lab tự thêm `LIMIT` cho kết quả hiển thị. Cần số tổng hợp thì dùng `GROUP BY` thay vì tải toàn bộ dòng.

---

## 6. Dữ liệu mới đến lúc nào

- Pipeline chạy **07:00 mỗi ngày**; thường xong trước 08:00.
- Xem lần nạp gần nhất:
  ```sql
  SELECT max(_gold_loaded_at) AS lan_nap_gan_nhat_utc FROM iceberg.gold.fact_sales
  ```
- Số liệu có vẻ sai hoặc thiếu: báo người vận hành, kèm câu SQL và kết quả.

---

## 7. Lỗi thường gặp

| Lỗi | Cách xử lý |
|---|---|
| `Query exceeded per-node memory limit` | Câu SQL quá nặng (thường `count(DISTINCT ...)` trên toàn bộ fact). Thêm điều kiện lọc ngày, hoặc dùng `approx_distinct(order_id)` |
| `Access Denied` khi `INSERT` / `DELETE` / `CREATE` | Đúng thiết kế: SQL Lab chỉ được đọc |
| `Table ... does not exist` | Kiểm tra đã chọn đúng database `Trino - Iceberg` và gõ đúng tên schema (`gold`, `silver`, …) |
| Câu SQL chạy mãi | Bấm **Stop**, thêm `LIMIT` hoặc lọc khoảng ngày; tránh chạy lúc 07:00–08:00 khi pipeline đang nạp |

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

### 1.1. Tạo kết nối Trino trong Superset bằng giao diện

Kết nối `Trino - Iceberg` có sẵn (tạo bằng script ở [01-cai-dat.md bước 8](01-cai-dat.md#bước-8-nối-superset-với-trino)) dùng tài khoản `superset_service`, **chỉ thấy catalog `iceberg`**. Muốn truy vấn cả nguồn Oracle trong SQL Lab (vd đối soát nguồn với lakehouse) thì tạo thêm 1 kết nối bằng tài khoản `hocvien`. Cần đăng nhập Superset bằng tài khoản admin.

| Kết nối | Tài khoản Trino | Thấy catalog | Dùng cho |
|---|---|---|---|
| `Trino - Iceberg` (có sẵn) | `superset_service` | `iceberg` (chỉ đọc) | Phân tích, đọc bronze / silver / gold / audit |
| `Trino - Doi soat` (tạo theo mục này) | `hocvien` | `iceberg` + `oracle` | Đối soát nguồn Oracle với lakehouse |

Một kết nối là truy vấn được mọi catalog mà tài khoản có quyền: gõ tên đầy đủ `<catalog>.<schema>.<bảng>`, JOIN chéo được trong cùng 1 câu, vd `oracle.lakehouse.sales` với `iceberg.bronze.sales`.

**Làm:** **Settings → Database Connections → + Database → Trino**, rồi điền:

| Tab | Ô | Giá trị |
|---|---|---|
| Basic | Display name | `Trino - Doi soat` |
| Basic | SQLAlchemy URI | `trino://hocvien@trino:8443/iceberg` |
| Advanced → Security | Secure Extra | xem (a) bên dưới |
| Advanced → Security | Root certificate | xem (b) bên dưới |
| Advanced → SQL Lab | Expose database in SQL Lab | Bật |
| Advanced → SQL Lab | Allow DML | **Tắt**: `hocvien` có quyền ghi `iceberg`, tắt ô này để SQL Lab chặn mọi lệnh ghi |

Các ô khác để mặc định. Bấm **Test Connection**, rồi **Connect**.

Giải thích URI `trino://hocvien@trino:8443/iceberg`:
- `trino:8443`: Superset chạy trong mạng Docker nên gọi Trino bằng tên `trino`, cổng nội bộ 8443. Không dùng `localhost:8082` (cổng đó dành cho máy của bạn, vd DBeaver).
- `iceberg`: chỉ là catalog mặc định khi câu SQL không ghi tên catalog.
- Không ghi mật khẩu vào URI: mật khẩu để ở Secure Extra (Superset lưu mã hoá).

**(a) Secure Extra: thông tin đăng nhập Trino**

```json
{"auth_method": "basic", "auth_params": {"username": "hocvien", "password": "<mật khẩu hocvien>"}}
```

Mật khẩu là mật khẩu Trino của tài khoản `hocvien`, đặt ở [01-cai-dat.md bước 5](01-cai-dat.md#bước-5-tạo-chứng-chỉ-và-tài-khoản-trino). Bản sao nằm trong `.env`, biến `TRINO_PASSWORD_HOCVIEN`. Trino chỉ lưu mã băm (bcrypt) trong `infrastructure/trino/.auth/files/password.db`. Nếu `.env` không khớp với Trino thì đặt lại theo [09-tai-khoan-phan-quyen.md](09-tai-khoan-phan-quyen.md#đổi-mật-khẩu). Kết nối dùng tài khoản khác thì thay `username` / `password`, vd `superset_service` / `TRINO_SUPERSET_PASSWORD`.

**(b) Root certificate: chứng chỉ gốc (CA) của Trino**

Trino chỉ nhận HTTPS. Superset chỉ chuyển sang HTTPS khi ô này có chứng chỉ; để trống sẽ gặp lỗi `BadStatusLine('\x15\x03\x03...')` (xem bảng lỗi bên dưới).

- Nguồn gốc: script `infrastructure/trino/init-auth.sh` (chạy ở [01-cai-dat.md bước 5](01-cai-dat.md#bước-5-tạo-chứng-chỉ-và-tài-khoản-trino)) tự tạo 1 CA nội bộ tên `Project DE Trino Lab CA`, dùng CA đó ký chứng chỉ máy chủ Trino (hợp lệ cho tên `localhost` và `trino`, hạn 365 ngày), rồi chép CA công khai ra `infrastructure/trino/.auth/public/ca.crt`.
- Lấy nội dung: mở file `infrastructure/trino/.auth/public/ca.crt` bằng trình soạn thảo, hoặc chạy `Get-Content infrastructure/trino/.auth/public/ca.crt` (PowerShell) / `cat infrastructure/trino/.auth/public/ca.crt` (Git Bash). Dán **nguyên khối**, gồm cả 2 dòng `-----BEGIN CERTIFICATE-----` và `-----END CERTIFICATE-----`.
- File này là chứng chỉ công khai, chia sẻ được. **Không** dùng các file trong `.auth/files/` (có khoá riêng của Trino).
- Chạy lại `init-auth.sh` sau khi xoá `.auth/files/tls` (vd khi chứng chỉ hết hạn) sẽ sinh CA mới: phải dán lại ô này ở mọi kết nối Trino trong Superset.

**Đúng khi thấy:** Test Connection báo thành công. Trong SQL Lab, chọn database `Trino - Doi soat`, chạy câu dưới ra 3 cột có số:

```sql
SELECT current_user                                                            AS tai_khoan,
       (SELECT count(*) FROM oracle.lakehouse.sales)                               AS nguon_oracle,
       (SELECT count(*) FROM iceberg.bronze.sales WHERE _source_system = 'oracle') AS bronze_oracle
```

`tai_khoan` = `hocvien`. Hai số không bắt buộc bằng nhau: Bronze có thêm các dòng nạp lại khi xử lý lại.

**Nếu lỗi:**

| Lỗi | Cách xử lý |
|---|---|
| `BadStatusLine('\x15\x03\x03...')`, `Connection aborted` | Superset đang gọi HTTP vào cổng HTTPS: chưa dán Root certificate. Đã dán mà vẫn lỗi: thêm `{"connect_args": {"http_scheme": "https"}}` vào **Advanced → Other → Engine Parameters** |
| `certificate verify failed` | Dán thiếu dòng / thừa khoảng trắng, hoặc CA đã được tạo lại: dán lại nguyên nội dung `public/ca.crt` hiện tại |
| `'latin-1' codec can't encode character ...` | Mật khẩu trong Secure Extra có ký tự tiếng Việt có dấu, thường do dán nguyên chữ mẫu `<mật khẩu hocvien>`. Thay bằng mật khẩu thật, bỏ cả dấu `<` `>`. Mật khẩu Trino gửi qua HTTP Basic (mã latin-1) nên chỉ dùng ký tự không dấu |
| `401`, `Unauthorized`, `Authentication failed` | Sai mật khẩu trong Secure Extra, hoặc `.env` không khớp `password.db`: đặt lại mật khẩu (xem (a)) |
| `Access Denied: Cannot access catalog oracle` | Đang dùng `superset_service` (bị chặn catalog `oracle` trong `rules.json`): đổi sang `hocvien` |
| `Connection refused`, `Name or service not known` | Trino chưa bật: `docker compose up -d trino` |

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

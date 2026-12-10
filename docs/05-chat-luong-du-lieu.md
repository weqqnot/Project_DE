# 05. Chất lượng dữ liệu (DQ)

Chất lượng được kiểm ở 2 mức:
- **Từng dòng** (Silver): dòng vi phạm bị tách sang `quarantine.silver_rejects`, dòng đúng vẫn được ghi. Pipeline **không** dừng.
- **Cả bảng** (Silver, Gold): kiểm sau khi ghi. Không đạt thì bảng được trả về snapshot trước khi ghi và task **failed** (không thử lại).

Danh mục mã luật: `src/config/dq_rules.yaml`. Luật từng dòng khai báo trong `src/transform/tables/<bảng>.py` (thuộc tính `rules`). Luật cả bảng nằm trong `src/transform/silver_runner.py` và `src/serving/gold_runner.py`.

---

## 1. Mã luật

| Mã | Tên | Mức | Ý nghĩa |
|---|---|---|---|
| DQ-01 | Completeness | Dòng | Cột bắt buộc không được trống |
| DQ-02 | Range | Dòng | Số nằm trong khoảng hợp lý |
| DQ-03 | Consistency | Dòng | Các cột trong cùng dòng phải khớp nhau |
| DQ-04 | Date Validity | Dòng | Ngày không được ở tương lai. **Có trong danh mục, chưa bảng nào dùng** |
| DQ-05 | Referential Integrity | Dòng | Mã tham chiếu phải có trong bảng master |
| DQ-06 | Uniqueness | Bảng | Không trùng khoá |
| DQ-07 | Current Version | Bảng | Bảng SCD2: mỗi mã có đúng 1 bản `is_current` |
| DQ-08 | Reconciliation | Bảng | Không mất dòng; số liệu khớp giữa các tầng |

---

## 2. Luật từng bảng

### Silver: luật từng dòng (vi phạm → quarantine)

| Bảng | DQ-01 (không trống) | Luật khác |
|---|---|---|
| customers | `customer_code`, `name` | — |
| stores | `store_code`, `country`, `state` | DQ-02: cửa hàng `IN_STORE` có `square_meters` trống hoặc ≤ 0 |
| products | `product_code`, `product_name`, `unit_cost_usd`, `unit_price_usd`, `subcategory_key`, `subcategory`, `category_key`, `category` | DQ-02: `unit_price_usd <= 0` (BR-06), `unit_cost_usd < 0`; DQ-03: `unit_cost_usd > unit_price_usd` |
| sales | `order_number`, `line_item`, `order_date`, `quantity`, `customer_code`, `store_code`, `product_code` | DQ-02: `quantity <= 0` (BR-07); DQ-05: `customer_code`, `store_code`, `product_code` không có trong bảng master Silver |

Dòng trùng khoá **trong cùng một lô** không bị coi là lỗi: Silver giữ bản mới nhất theo `updated_at`, rồi `_ingested_at`.

DQ-05 phụ thuộc thứ tự chạy: `silver.sales` chạy sau 3 bảng master. Nếu master chưa được nạp, mọi dòng sales của lô rơi vào quarantine với DQ-05.

### Silver: luật cả bảng (không đạt → lùi bảng, task failed)

| Mã | Kiểm tra |
|---|---|
| DQ-08 | Mọi khoá vừa đọc (hợp lệ) đều có trong bảng Silver sau khi ghi |
| DQ-06 | Bảng SCD1: không trùng khoá chính. Bảng SCD2: không trùng khoá + `valid_from` |
| DQ-07 | Bảng SCD2: mỗi khoá có đúng 1 dòng `is_current` |

### Gold: luật cả bảng

| Bảng | DQ-06 | DQ-08 (đối soát với Silver) | Mức |
|---|---|---|---|
| `dim_date` | `date_key` | — | ERROR |
| `dim_products`, `dim_stores`, `dim_customers` | khoá chính | Số dòng = số dòng `is_current` của bảng Silver, theo từng nguồn | ERROR |
| `fact_sales` | `sales_line_id` | Số dòng và tổng `quantity` = `silver.sales`, theo từng nguồn | **BLOCKER** |
| `agg_customer_segment` | `customer_id` | Số dòng = số khách `is_current`, theo từng nguồn | ERROR |

Cấu hình đối soát: `reconcile_*` trong `src/config/gold_tables.yaml`.

---

## 3. Khi kiểm tra không đạt

```
Silver:  đọc lô → tách dòng lỗi → MERGE dòng đúng → kiểm cả bảng
           ├─ đạt      → ghi dòng lỗi vào quarantine → SUCCESS
           └─ không đạt → lùi bảng về snapshot trước → không ghi quarantine → exit 3 → task FAILED
Gold:    build → MERGE → kiểm cả bảng
           └─ không đạt → lùi bảng về snapshot trước → exit 3 → task FAILED
```

- Quarantine được ghi **sau cùng**, chỉ khi Silver đạt; lô bị lùi thì mốc Silver không đổi.
- Lỗi DQ không thử lại: chạy lại sẽ đọc đúng lô đó, kiểm bằng đúng luật đó và lỗi y hệt. Phải sửa nguyên nhân trước ([07-xu-ly-su-co.md mục 3.1](07-xu-ly-su-co.md#31-pipeline-lỗi-giữa-chừng)).
- Mỗi lần kiểm ghi 1 dòng vào `audit.dq_check_results`, kể cả khi đạt.

---

## 4. Xem kết quả

Chạy trong Superset SQL Lab, database `Trino - Iceberg`.

**Kết quả kiểm tra của lần chạy gần nhất:**

```sql
SELECT layer, table_name, rule_code, check_name, severity, status, expected_value, actual_value, rows_failed
FROM iceberg.audit.dq_check_results
WHERE batch_code = (SELECT max_by(batch_code, checked_at) FROM iceberg.audit.dq_check_results)
ORDER BY layer, table_name, rule_code
```

**Đúng khi thấy:** mọi dòng `status = 'PASS'`.

**Số dòng lỗi theo bảng, mã lỗi, ngày:**

```sql
SELECT table_rejects, _error_code, _source_system, date(_quarantined_at) AS ngay, count(*) AS so_dong
FROM iceberg.quarantine.silver_rejects
GROUP BY 1, 2, 3, 4
ORDER BY ngay DESC, so_dong DESC
```

**Xem chi tiết vài dòng lỗi:**

```sql
SELECT _source_system, _source_key, _error_code, _error_reason, _raw_payload
FROM iceberg.quarantine.silver_rejects
WHERE table_rejects = 'sales'
ORDER BY _quarantined_at DESC
LIMIT 20
```

---

## 5. Cảnh báo tự động (Superset Alerts)

3 cảnh báo chạy **08:00 hằng ngày** trên Superset (sau lượt pipeline 07:00), gửi email (môi trường hiện tại: Mailpit http://localhost:8025). Đã báo thì 23 giờ sau mới báo lại. Email kèm bảng chi tiết; cột `vi_pham = true` là dòng gây báo động.

| Cảnh báo | Kêu khi | SQL |
|---|---|---|
| `[DQ] Tỉ lệ dòng lỗi Silver vượt ngưỡng` | Một lô Silver trong 24 giờ qua có ≥ 1.000 dòng lỗi, hoặc > 1% với lô đọc ≥ 1.000 dòng | `infrastructure/superset/canh_bao/01_ty_le_dong_loi.sql` |
| `[Freshness] Quá 26 giờ không có dữ liệu sales mới` | Một nguồn (Oracle hoặc CSV) của Bronze sales quá 26 giờ không nạp được dòng mới (pipeline không chạy, hoặc chạy mà nguồn không gửi) | `02_do_tuoi_du_lieu.sql` |
| `[Volume] Khối lượng nạp Bronze bất thường` | Lần nạp Bronze gần nhất < 50% hoặc > 200% trung bình 7 lần trước (cần ≥ 3 lần để so) | `03_khoi_luong_bat_thuong.sql` |

**Tạo hoặc cập nhật cảnh báo** (chạy lại an toàn):

```powershell
python infrastructure/scripts/tao_canh_bao_superset.py --env-file .env
```

**Đúng khi thấy:** Superset → **Settings → Alerts & reports** có 3 cảnh báo trên, cột Active bật.

Cảnh báo đặt ở Superset thay vì thêm task trong DAG: Airflow dừng hoặc DAG bị tắt thì task cảnh báo cũng không chạy, đúng lúc cần báo nhất. Đổi lại, cần `superset`, `superset-worker`, `superset-beat`, `redis`, `trino` đang chạy.

Môi trường thử không có dữ liệu mới mỗi ngày nên `[Freshness]` sẽ kêu giữa các lần chạy thử. Tắt khi không cần: **Alerts & reports** → gạt Active.

Nhận email cảnh báo thì làm gì: [07-xu-ly-su-co.md mục 4](07-xu-ly-su-co.md#4-nhận-email-cảnh-báo).

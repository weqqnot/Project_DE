# Bộ dữ liệu thử pipeline (10/12/2026)

3 bộ dữ liệu, nạp **lần lượt**, mỗi bộ chạy `full_pipeline_DAG` 1 lần rồi đối chiếu bằng SQL trên Trino.

| Bộ | Mục đích | CSV | Oracle | Kỳ vọng |
|---|---|---|---|---|
| 1 | Tính đầy đủ: dữ liệu sạch, SCD2, dòng lặp, dòng sửa | `2026-12-10.csv` (4 bảng) | `updated_at` ngày 10/12 | pipeline SUCCESS, quarantine +0 |
| 2 | Luật DQ + cảnh báo tỉ lệ dòng lỗi | `2026-12-11.csv` (4 bảng) | `updated_at` ngày 11/12 | pipeline SUCCESS, quarantine +1.716 (master 16 + sales 1.700), cảnh báo 1 kêu |
| 3 | Pipeline Failed: file CSV thiếu cột | `sales/2026-12-12.csv` | không có | Bronze Failed sau 1 lần thử lại, Silver/Gold không chạy, email FAILED |

Số kỳ vọng chi tiết: `ket-qua/<bộ>/ky-vong.md`.

## 0. Sinh file (không cần Docker)

```bash
python infrastructure/testdata/bo-thu-1210/sinh_du_lieu.py
```

Kết quả nằm trong `ket-qua/` (không đưa lên git; chạy lại ra y hệt).

## 1. Trước khi nạp bộ 1

1. Bật Docker, kiểm tra 10 DAG: chỉ bật `full_pipeline_DAG`, `bronze`, `silver`, `gold`.
2. **Ghi lại mốc** để so phần tăng thêm và để lùi lại sau này:
   - số dòng từng bảng bronze / silver / gold / quarantine (và số dòng `is_current` của 3 bảng master Silver);
   - snapshot hiện tại của từng bảng (`SELECT snapshot_id, made_current_at FROM iceberg.<tầng>."<bảng>$history" ORDER BY made_current_at DESC LIMIT 1`).
3. Chỉ chép file CSV ngay trước khi bấm chạy: `full_pipeline_DAG` chạy theo lịch @daily, có thể tự nạp nếu file nằm sẵn trong `data/`.

## 2. Nạp và chạy từng bộ

Chạy từ thư mục gốc repo, trong Git Bash (`B=infrastructure/testdata/bo-thu-1210/ket-qua`):

```bash
# Bộ 1
MSYS_NO_PATHCONV=1 docker exec -i oracle-db sqlplus -s "/ as sysdba" < $B/bo1-day-du/oracle.sql
for t in customers products stores sales; do cp $B/bo1-day-du/csv/$t/2026-12-10.csv data/$t/; done
# -> Trigger full_pipeline_DAG, chờ xong, đối chiếu với bo1-day-du/ky-vong.md

# Bộ 2 (sau khi bộ 1 đã chạy xong: sales bộ 2 trỏ tới khách / sản phẩm / cửa hàng của bộ 1)
MSYS_NO_PATHCONV=1 docker exec -i oracle-db sqlplus -s "/ as sysdba" < $B/bo2-quy-tac-dq/oracle.sql
for t in customers products stores sales; do cp $B/bo2-quy-tac-dq/csv/$t/2026-12-11.csv data/$t/; done
# -> Trigger, đối chiếu bo2-quy-tac-dq/ky-vong.md; bật superset/superset-worker/superset-beat/redis/trino để thử cảnh báo

# Bộ 3
cp $B/bo3-loi-pipeline/csv/sales/2026-12-12.csv data/sales/
# -> Trigger, xem bo3-loi-pipeline/ky-vong.md; xong thì xoá file rồi chạy lại cho DAG xanh
```

`oracle.sql` tự kiểm tra trước khi ghi (chưa ghi bộ này, nguồn chưa có dòng mới hơn ngày của bộ) và đếm lại sau khi ghi;
lệch là ROLLBACK toàn bộ, Oracle giữ nguyên. Thấy dòng `... (dung ky vong)` cho cả 4 bảng và `da ghi xong` là đạt.

## 3. Bảng dùng khi viết SQL đối chiếu trên Trino

| Cần | Bảng | Lọc dòng thử |
|---|---|---|
| Nguồn Oracle | `oracle.lakehouse.customers / products / stores / sales` | `updated_at` trong ngày của bộ; dòng có sẵn bị đổi: `oracle.lakehouse.bt1210_khach_chon / bt1210_sp_chon / bt1210_ch_goc / bt1210_ban_goc` |
| Bronze | `iceberg.bronze.<bảng>` | CSV: `_source_file = '2026-12-10.csv'`; Oracle: `_source_system = 'oracle' AND updated_at >= TIMESTAMP '2026-12-10 00:00:00'`; hoặc `_batch_code` = run_id |
| Silver | `iceberg.silver.<bảng>` | `customer_code / product_code / store_code` theo dải mã; sales: `order_number` theo dải đơn |
| Quarantine | `iceberg.quarantine.silver_rejects` | `table_rejects`, `_source_system`, `_error_code`, `_batch_code` |
| Gold | `iceberg.gold.dim_* / fact_sales / agg_customer_segment` | giống Silver |
| Nhật ký | `iceberg.audit.etl_run_log`, `iceberg.audit.dq_check_results` | `batch_code` = run_id của lần chạy |

Dải mã: xem docstring đầu `sinh_du_lieu.py`.

## 4. Dọn dẹp

1. Oracle: `MSYS_NO_PATHCONV=1 docker exec -i oracle-db sqlplus -s "/ as sysdba" < infrastructure/testdata/bo-thu-1210/99-don-dep.sql`
2. CSV: xoá `data/*/2026-12-10.csv`, `data/*/2026-12-11.csv`, `data/sales/2026-12-12.csv`.
3. Lakehouse: lùi từng bảng về snapshot đã ghi ở mục 1 theo `docs/platform/runbook-xu-ly-lai.md` (rollback snapshot).
   Bảng audit giữ nguyên (nhật ký thật của các lần chạy thử).

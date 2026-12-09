-- =====================================================================
-- CẢNH BÁO 1: TỈ LỆ DÒNG LỖI (QUARANTINE) CỦA CÁC LẦN CHẠY SILVER TRONG 24 GIỜ QUA
-- =====================================================================
-- Mỗi dòng kết quả = 1 bảng Silver trong 1 lần chạy (lô) có dòng lỗi.
-- vi_pham = true khi:
--   - số dòng lỗi >= 1000, HOẶC
--   - lô đủ lớn (đọc >= 1000 dòng) và tỉ lệ lỗi > 1%
-- (lô nhỏ, vd 40 dòng stores có 2 dòng lỗi = 5%, không tính là vi phạm để tránh báo động giả)
--
-- Vd: sales đọc 442.481 dòng, 424 dòng lỗi -> 0,1% -> không vi phạm.
--
-- Superset dùng file này 2 lần (infrastructure/scripts/tao_canh_bao_superset.py):
--   - làm dataset cho bảng chi tiết gửi kèm email
--   - alert: SELECT count(*) FROM (<file này>) WHERE vi_pham  -> > 0 thì gửi email
-- Không để dấu ; ở cuối (Superset bọc câu này trong 1 truy vấn con).
-- =====================================================================
WITH lan_chay AS (
    SELECT batch_code, target_table, rows_read, started_at
    FROM iceberg.audit.etl_run_log
    WHERE target_table LIKE 'lakehouse.silver.%'
      AND status = 'SUCCESS'
      AND started_at >= current_timestamp - INTERVAL '24' HOUR
),
dong_loi AS (
    SELECT _batch_code AS batch_code,
           'lakehouse.silver.' || table_rejects AS target_table,
           count(*) AS so_dong_loi,
           array_join(array_agg(DISTINCT _error_code), ' | ') AS ma_loi
    FROM iceberg.quarantine.silver_rejects
    WHERE _quarantined_at >= current_timestamp - INTERVAL '24' HOUR
    GROUP BY 1, 2
)
SELECT c.target_table                                              AS bang,
       c.batch_code                                                AS lo_chay,
       c.started_at                                                AS luc_chay,
       c.rows_read                                                 AS so_dong_doc,
       l.so_dong_loi,
       round(100e0 * l.so_dong_loi / c.rows_read, 2)              AS ty_le_loi_pct,
       l.ma_loi,
       (l.so_dong_loi >= 1000
        OR (c.rows_read >= 1000 AND 100e0 * l.so_dong_loi / c.rows_read > 1)) AS vi_pham
FROM lan_chay c
JOIN dong_loi l ON l.batch_code = c.batch_code AND l.target_table = c.target_table

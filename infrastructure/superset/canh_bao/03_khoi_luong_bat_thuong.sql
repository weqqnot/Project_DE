-- =====================================================================
-- CẢNH BÁO 3: KHỐI LƯỢNG NẠP BẤT THƯỜNG Ở BRONZE
-- =====================================================================
-- Mỗi dòng kết quả = 1 bảng Bronze x 1 nguồn có lần nạp trong 24 giờ qua.
-- So số dòng của lần nạp gần nhất với TRUNG BÌNH tối đa 7 lần nạp trước đó.
-- Chỉ tính lần nạp thường (bỏ load_mode = 'reload' của xử lý lại) và có ghi dòng (rows_written > 0);
-- lần nạp 0 dòng đã do cảnh báo 2 (độ tươi) lo.
--
-- vi_pham = true khi có ít nhất 3 lần trước để so VÀ lần này:
--   - < 50% trung bình  (nguồn gửi thiếu, vd chỉ gửi nửa file)  HOẶC
--   - > 200% trung bình (nguồn gửi trùng, gửi lại cả lịch sử)
--
-- Vd: sales/oracle 7 lần trước trung bình 20.000 dòng, lần này 4.000 dòng -> 20% -> vi phạm.
-- =====================================================================
WITH lan_nap AS (
    SELECT target_table, source_system, rows_written, ended_at,
           row_number() OVER (PARTITION BY target_table, source_system ORDER BY ended_at DESC) AS thu_tu
    FROM iceberg.audit.etl_run_log
    WHERE target_table LIKE 'lakehouse.bronze.%'
      AND status = 'SUCCESS'
      AND load_mode <> 'reload'
      AND rows_written > 0
),
so_sanh AS (
    SELECT target_table, source_system,
           max(CASE WHEN thu_tu = 1 THEN ended_at END)                 AS luc_nap,
           max(CASE WHEN thu_tu = 1 THEN rows_written END)             AS lan_nay,
           avg(CASE WHEN thu_tu BETWEEN 2 AND 8 THEN rows_written END) AS tb_cac_lan_truoc,
           count(CASE WHEN thu_tu BETWEEN 2 AND 8 THEN 1 END)          AS so_lan_truoc
    FROM lan_nap
    GROUP BY 1, 2
)
SELECT target_table                                      AS bang,
       source_system                                     AS nguon,
       luc_nap,
       lan_nay,
       round(tb_cac_lan_truoc)                           AS tb_cac_lan_truoc,
       so_lan_truoc,
       round(100e0 * lan_nay / tb_cac_lan_truoc)         AS lan_nay_so_voi_tb_pct,
       (so_lan_truoc >= 3
        AND (lan_nay < 0.5e0 * tb_cac_lan_truoc OR lan_nay > 2e0 * tb_cac_lan_truoc)) AS vi_pham
FROM so_sanh
WHERE luc_nap >= current_timestamp - INTERVAL '24' HOUR

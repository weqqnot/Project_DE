-- =====================================================================
-- CẢNH BÁO 2: ĐỘ TƯƠI DỮ LIỆU - NGUỒN NGỪNG GỬI DỮ LIỆU BÁN HÀNG
-- =====================================================================
-- Mỗi dòng kết quả = 1 nguồn (oracle / csv) của bảng Bronze sales.
-- lan_cuoi_co_dong_moi = lần nạp gần nhất GHI ĐƯỢC ít nhất 1 dòng mới (bỏ qua lần nạp 0 dòng).
-- vi_pham = true khi đã quá 26 giờ không có dòng mới (lịch chạy hằng ngày + 2 giờ dư).
--
-- Bắt được cả 2 trường hợp pipeline vẫn "xanh" mà dữ liệu đứng yên:
--   - nguồn ngừng gửi (pipeline chạy, đọc 0 dòng, SKIPPED)
--   - pipeline không chạy (Airflow dừng, DAG bị pause)
--
-- Chỉ xét sales: bảng giao dịch, ngày nào cũng phải có. Bảng master (customers, products, stores)
-- có thể nhiều ngày không đổi nên không đưa vào, tránh báo động giả.
--
-- Lưu ý môi trường thử: dữ liệu nguồn không đổ vào hằng ngày nên cảnh báo này SẼ kêu giữa các
-- lần chạy thử. Đó là đúng hành vi; tắt alert trong Superset (Active = off) khi không cần.
-- =====================================================================
WITH lan_co_dong_moi AS (
    SELECT target_table, source_system, max(ended_at) AS lan_cuoi_co_dong_moi
    FROM iceberg.audit.etl_run_log
    WHERE target_table = 'lakehouse.bronze.sales'
      AND status = 'SUCCESS'
      AND rows_written > 0
    GROUP BY 1, 2
)
SELECT target_table                                              AS bang,
       source_system                                             AS nguon,
       lan_cuoi_co_dong_moi,
       date_diff('hour', lan_cuoi_co_dong_moi, current_timestamp) AS so_gio_khong_co_dong_moi,
       date_diff('hour', lan_cuoi_co_dong_moi, current_timestamp) > 26 AS vi_pham
FROM lan_co_dong_moi

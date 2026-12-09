# Hướng dẫn vận hành Dashboard Chất lượng Dữ liệu

Dashboard này là trang tổng quan gồm 6 chỉ số và 3 biểu đồ, đọc dữ liệu qua kết nối Trino hiện có. Tạo hoặc làm mới dashboard không chạy lại pipeline.

## 1. Chuẩn bị máy local

Thực hiện các bước này riêng trên **mỗi máy**. Superset, PostgreSQL, Trino và dữ liệu nằm trong Docker volumes local; không dùng Superset database ID, container IP hay mật khẩu từ máy thành viên khác.

1. Clone/pull cùng nhánh và cùng phiên bản repo. Mở PowerShell tại thư mục chứa `docker-compose.yml`.
2. Cài Docker Desktop (Linux containers) và Python 3.10 trở lên; Python 3.12 được khuyến nghị.
3. Tạo `.env` local từ mẫu nếu chưa có:

   ```powershell
   if (-not (Test-Path .env)) { Copy-Item .env.example .env }
   ```

   Hoàn thành các giá trị cấu hình theo [hướng dẫn dựng máy mới](dung-may-moi.md), đặc biệt các mật khẩu Superset/PostgreSQL và Trino. Không commit hoặc gửi file `.env` cho thành viên khác. `SUPERSET_ADMIN_USER` và `SUPERSET_ADMIN_PASSWORD` phải đúng với tài khoản Superset của volume đang chạy; đổi biến trong `.env` không tự đổi mật khẩu user đã khởi tạo trước đó.
4. Tạo chứng chỉ/tài khoản xác thực Trino theo [hướng dẫn xác thực Trino](xac-thuc-trino.md), rồi kiểm tra cấu hình Compose:

   ```powershell
   docker compose config --quiet
   ```

5. Bật stack local. Đây là lệnh chuẩn trong hướng dẫn dựng máy mới; Compose sẽ tự khởi động các service phụ thuộc như PostgreSQL, MinIO, Iceberg REST Catalog và Spark Master:

   ```powershell
   docker compose up -d --build oracle-db spark-worker trino airflow-scheduler airflow-webserver superset mailpit
   docker compose ps -a
   ```

   Đợi Superset và Trino sẵn sàng. Mặc định mở Superset tại <http://localhost:8088>.

## 2. Thiết lập kết nối Trino trên từng Superset local

Kết nối Superset là cấu hình trong metadata DB local, không được chia sẻ chỉ bằng cách pull code. Trên mỗi máy:

1. Đăng nhập Superset bằng tài khoản admin local.
2. Làm theo mục [Nối Superset SQL Lab với Trino](xac-thuc-trino.md#6-nối-superset-sql-lab-với-trino), gồm SQLAlchemy URI, CA certificate, Secure extra và kiểm tra kết nối.
3. Đặt tên connection là **`Trino - Iceberg`** hoặc **`Trino`**. Script tìm database theo hai tên này; database phải trỏ tới catalog `iceberg`.
4. Trong Superset SQL Lab, chạy các truy vấn xác nhận nguồn DQ tồn tại và đọc được:

   ```sql
   SHOW TABLES FROM iceberg.audit;
   SHOW TABLES FROM iceberg.quarantine;
   SELECT * FROM iceberg.audit.etl_run_log LIMIT 1;
   SELECT * FROM iceberg.audit.dq_check_results LIMIT 1;
   SELECT * FROM iceberg.quarantine.silver_rejects LIMIT 1;
   ```

   Nếu bảng chưa tồn tại hoặc chưa có dữ liệu thì dashboard không thể tự sinh dữ liệu; cần chạy pipeline theo hướng dẫn dự án trước. Setup dashboard không trigger DAG.

## 3. Tạo hoặc cập nhật dashboard

Chạy lệnh từ thư mục gốc repo, dùng Python 3.12:

```powershell
py -3.12 -X utf8 -m monitoring.superset_dashboard_setup dq
```

Lệnh này dùng entry point setup chung, lấy kết nối Trino đã cấu hình và tạo/cập nhật 4 virtual datasets, 9 charts cùng dashboard **Tổng quan Chất lượng Dữ liệu**. Khi chạy xong, mở URL dashboard được in ở terminal. Chạy lại lệnh để đồng bộ cấu hình sau khi cập nhật code.

Mặc định script gọi `http://localhost:8088`. Nếu Superset trên máy local dùng URL/cổng khác, thêm `SUPERSET_BASE_URL` vào `.env` của máy đó, ví dụ `SUPERSET_BASE_URL=http://localhost:8089`; URL này phải khớp port host đã publish trong Compose. Script tìm connection và dataset theo tên, tự lấy ID tương ứng của Superset local.

Các câu SQL để chỉnh nằm trong [`monitoring/sql/dq_dashboard/`](../monitoring/sql/dq_dashboard/); cấu hình charts và bố cục nằm trong [`monitoring/dq_dashboard_charts.py`](../monitoring/dq_dashboard_charts.py). Việc kết nối Superset và điều phối đồng bộ datasets/dashboard nằm trong [`monitoring/superset_dashboard_setup.py`](../monitoring/superset_dashboard_setup.py).

Có thể dùng lệnh tương thích cũ `py -3.12 -X utf8 -m monitoring.dq_dashboard`; lệnh này gọi lại setup chung cho dashboard DQ.

## 3. Nội dung dashboard

| Tên hiển thị | Cách tính / ý nghĩa |
| --- | --- |
| Tổng số bản ghi | Tổng `rows_read` của các lần chạy Silver thành công trong 30 ngày gần nhất, đã loại lần retry mới nhất cho mỗi lần chạy/bảng. Đây là lượt xử lý cộng dồn, không phải số bản ghi duy nhất đang lưu trong Gold. |
| Bản ghi hợp lệ | Tổng số bản ghi trừ số `_quarantine_id` duy nhất, ghép theo bảng và ngày giờ Việt Nam. Quarantine giữ batch ID từ Bronze, khác batch ID của job Silver. |
| Bản ghi bị loại | Số `_quarantine_id` duy nhất trong `silver_rejects` của 30 ngày gần nhất. |
| Tỷ lệ đạt chất lượng | `Bản ghi hợp lệ / Tổng số bản ghi * 100`. |
| Quy tắc có vi phạm | Số rule DQ-01 đến DQ-06 có vi phạm trong 30 ngày; DQ-01..05 lấy từ `_error_code`, DQ-06 uniqueness lấy từ `dq_check_results.rows_failed`. |
| Bảng bị ảnh hưởng | Số bảng Silver có ít nhất một vi phạm DQ-01..06 trong cùng khoảng thời gian. |
| Tỷ lệ đạt chất lượng theo bảng | Tỷ lệ đạt tổng hợp theo bảng trong 30 ngày gần nhất. |
| Lượt vi phạm theo quy tắc | Số lượt vi phạm theo DQ rule. Một record có thể vi phạm nhiều rule nên tổng các lát donut có thể lớn hơn số Bản ghi bị loại. DQ-06 là số duplicate keys từ audit, không phải record đã ghi vào Quarantine. |
| Xu hướng chất lượng dữ liệu | Tỷ lệ đạt tổng hợp theo ngày trong 30 ngày gần nhất. Ngày không có lần chạy Silver sẽ không có điểm trên biểu đồ. |

## 4. Giới hạn cần biết

- `silver_runner` chỉ ghi dòng lỗi vào Quarantine sau khi các kiểm tra cấp bảng hoàn tất. Vì vậy các KPI bản ghi dùng những lần chạy Silver `SUCCESS`; lần chạy `FAILED` không luôn có đủ reject rows để tính chính xác.
- `rows_written` không dùng làm số bản ghi hợp lệ vì dedup/merge có thể làm số ghi khác số bản ghi qua kiểm tra DQ.
- Donut biểu diễn **lượt vi phạm theo rule**, không phải các nhóm record loại trừ lẫn nhau.
- Các KPI và charts là cửa sổ trượt 30 ngày. Muốn xem dữ liệu mới, chạy pipeline trước rồi refresh dashboard trong Superset; refresh không trigger DAG.

## 5. Kiểm tra khi dashboard trống hoặc lỗi

1. Kiểm tra các dịch vụ: `docker compose ps superset trino iceberg-rest minio`.
2. Trong Superset SQL Lab, chọn connection Trino local và chạy lại các truy vấn kiểm tra ở mục 2.

   `SHOW TABLES` chỉ xác nhận catalog liệt kê được bảng; các câu `SELECT` mới kiểm tra Trino đọc được metadata Iceberg. Nếu `SELECT` báo `ICEBERG_CATALOG_ERROR`, xác nhận MinIO đang chạy; nếu cần, khởi động lại bằng `docker compose up -d minio`, rồi thử lại.
3. Nếu script báo thiếu connection, kiểm tra tên database là `Trino` hoặc `Trino - Iceberg` và hoàn tất mục 2.
4. Nếu gặp `401/403`, kiểm tra admin credentials trong `.env` có khớp với tài khoản của Superset volume đang chạy không. Nếu URL không đúng, đặt `SUPERSET_BASE_URL` trong `.env`.
5. Nếu truy vấn chạy được nhưng dashboard trống, xác minh pipeline đã ghi audit/Quarantine trong 30 ngày gần nhất.

# Mục lục tài liệu

Tài liệu được xếp theo việc người đọc cần làm. Người mới đọc theo thứ tự ở mục 1. Cột "Chủ" là người sửa file đó khi nội dung thay đổi.

## 1. Mới vào: đọc theo thứ tự

| # | Tài liệu | Đọc để biết | Chủ |
|---|---|---|---|
| 1 | [Bản đồ hạ tầng](platform/ban-do-ha-tang.md) | Mỗi service để làm gì, đáp ứng hạng mục nào của đề bài | Platform |
| 2 | [Dựng máy mới (Windows)](dung-may-moi.md) | Dựng stack từ đầu, từng bước có kết quả để đối chiếu | Platform |
| 3 | [Kiến thức Data Platform](platform/kien-thuc-data-platform.md) | Giải thích từ đầu cho người chưa biết hạ tầng, có bảng thuật ngữ | Platform |
| 4 | [Kiến trúc kỹ thuật](architecture/technical-architecture.md) | Kiến trúc tổng thể, luồng Bronze → Silver → Gold | DE |

## 2. Dựng và vận hành

| Tài liệu | Nội dung | Chủ |
|---|---|---|
| [Hướng dẫn chạy hạ tầng](huong-dan-chay-ha-tang.md) | Chạy từng bước, bảng truy cập, dừng và xoá, lỗi thường gặp | DE |
| [Giải thích cấu hình hạ tầng](platform/giai-thich-cau-hinh.md) | Vì sao từng dòng trong compose, Dockerfile, Spark, Trino, script có giá trị đó, và cách rollback (file cấu hình không có comment) | Platform |
| [Giải thích docker-compose.yml](docker-compose-guide.md) | Ý nghĩa các trường cấu hình và vai trò từng service | Platform, DE |
| [Vận hành Data Platform](platform/van-hanh-platform.md) | Việc hằng ngày, sao lưu, khôi phục, dọn log | Platform |
| [Runbook sự cố hạ tầng](platform/runbook-ha-tang.md) | Xử lý lỗi theo 4 nhóm của đề bài | Platform |
| [Lệnh vận hành và giám sát](lenh-van-hanh-giam-sat.md) | Lệnh xem RAM/CPU, thời gian job, task lỗi, nạp lại dữ liệu | DE |
| [Tổng hợp lỗi và cách sửa](tong-hop-loi-va-cach-fix.md) | Lỗi đã gặp, nguyên nhân, cách sửa | DE |
| [Stack thử cô lập](platform/stack-thu.md) | Dựng stack riêng để thử lỗi mà không đụng stack chính | Platform |

## 3. Bảo mật, Trino và Superset

| Tài liệu | Nội dung | Chủ |
|---|---|---|
| [Xác thực Trino](xac-thuc-trino.md) | Tạo tài khoản, bật HTTPS, nối Superset | Platform |
| [Tài khoản và phân quyền](bao-cao-tai-khoan-phan-quyen.md) | Ai dùng tài khoản nào, được quyền gì | Platform |
| [Các luồng Superset](luong-superset-chi-tiet.md) | SQL Lab truy vấn Lakehouse qua Trino, phân quyền, cảnh báo | DE |
| [Dựng Ops Dashboard](ops-dashboard-quickstart.md) | Tạo dashboard giám sát từ code trong `monitoring/` | DataOps |
| [Thiết kế Ops Dashboard](ops-dashboard-guide.md) | Ghi chú thiết kế dataset và chart | DataOps |

## 4. Thiết kế và lựa chọn

| Tài liệu | Nội dung | Chủ |
|---|---|---|
| [Phạm vi và kế hoạch Data Platform](platform/pham-vi-va-ke-hoach-data-platform.md) | Phạm vi phần Platform theo đề bài | Platform |
| [Bộ image đã chốt](platform/bo-image-da-chot.md) | Image và phiên bản dùng cho từng service | Platform |
| [Đánh giá và lựa chọn image](platform/danh-gia-va-lua-chon-image.md) | Các ứng viên đã so sánh | Platform |
| `design/` | Thiết kế cột (xlsx, csv) của DE; notebook thiết kế bảng Oracle của Platform | DE, Platform |

## 5. Nghiệm thu và ôn tập

| Tài liệu | Nội dung | Chủ |
|---|---|---|
| [Báo cáo nghiệm thu 12/2026](platform/nghiem-thu/bao-cao-nghiem-thu-2026-12.md) | ĐẠT / KHÔNG ĐẠT kèm bằng chứng | Platform |
| [Hiện trạng và baseline](platform/nghiem-thu/01-hien-trang-va-baseline.md) | Số đo trước nghiệm thu | Platform |
| [Kiểm thử Oracle 09/12](platform/nghiem-thu/kiem-thu-oracle-2026-12-09.md) | Oracle chỉ là nguồn: chạy ổn trên image gốc, lakehouse chỉ đọc | Platform |
| [Cảnh báo được chấp nhận](platform/nghiem-thu/canh-bao-duoc-chap-nhan.md) | Các dòng log đã giải thích, không tính là lỗi | Platform |
| [Diễn tập khôi phục](platform/bien-ban-dien-tap-khoi-phuc.md) | Biên bản khôi phục catalog Iceberg từ bản sao lưu | Platform |
| [Câu hỏi vấn đáp](platform/cau-hoi-van-dap.md) | Ôn trước buổi vấn đáp | Platform |

## 6. Bàn giao và đánh giá (bản chụp theo ngày)

Các file dưới đây ghi lại tình trạng **tại ngày ghi trong tên file**. Đường dẫn hoặc commit nhắc trong đó có thể không còn trên nhánh hiện tại. Đó là chủ đích, không sửa lại.

| Tài liệu | Nội dung |
|---|---|
| [Bàn giao trưởng nhóm 09/12](platform/ban-giao/truong-nhom-2026-12-09.md) | Nghiệm thu nhanh, việc còn mở, thay đổi so với `main` |
| [Dọn repo 09/12](platform/ban-giao/don-repo-2026-12-09.md) | File của DE/DataOps cần chủ file chuyển hoặc xoá |
| [Bàn giao DataOps 09/12](platform/ban-giao/dataops-2026-12-09.md), [08/12](platform/ban-giao/dataops-2026-12-08.md) | Lỗi DAG và đề xuất cho DataOps |
| [Bàn giao DE 08/12](platform/ban-giao/de-2026-12-08.md) | Câu hỏi và đề xuất cho DE |
| [Đánh giá hạ tầng 12/2026](review/danh-gia-ha-tang-2026-12.md) | Chấm điểm, phát hiện P0–P3, lộ trình |

## 7. File không phải Markdown

| File | Nội dung | Chủ |
|---|---|---|
| `FlowDE_architecture.drawio` | Sơ đồ kiến trúc | DE |
| `Data_model_gold.png` | Mô hình dữ liệu Gold | DataOps |
| `Rule_list.png`, `Task_Ops.jpg`, `Flow cảnh báo….webp` | Hình minh hoạ luật DQ, việc Ops, luồng cảnh báo | DataOps |
| `KiemThu_Lakehouse_DataOps.xlsx`, `TestCases_Connectivity.xlsx` | Ca kiểm thử | DataOps |
| `healthcheck_all.py` | Script kiểm tra sức khoẻ service | DataOps |

Đề bài gốc (`DataLakehouse_BigDataPlatform_Fresher.pdf`) không nằm trong repo. Xin trưởng nhóm nếu cần.

# YÊU CẦU: Xây dựng Dashboard giám sát vận hành Lakehouse trên Apache Superset

## 1. Bối cảnh dự án

Tôi đang xây dựng Mini Project Lakehouse với kiến trúc gồm các thành phần:

- Nguồn dữ liệu: Oracle Database, CSV Files.
- Điều phối Pipeline: Apache Airflow.
- Xử lý dữ liệu: Apache Spark.
- Lưu trữ đối tượng: MinIO.
- Định dạng bảng: Apache Iceberg.
- Công cụ truy vấn: Trino.
- Cơ sở dữ liệu Metadata và Monitoring: PostgreSQL.
- Công cụ trực quan hóa: Apache Superset.
- Hạ tầng triển khai: Docker Compose.

Dashboard được xây dựng nhằm phục vụ vai trò DataOps, tập trung giám sát Pipeline và tình trạng các dịch vụ có khả năng ảnh hưởng đến quá trình vận hành Pipeline.

## 2. Mục tiêu

Xây dựng Dashboard giám sát vận hành Lakehouse trên Apache Superset, cho phép DataOps:

1. Theo dõi tình trạng hoạt động của toàn bộ DAG và Task trong Airflow.
2. Theo dõi hiệu suất thực thi Pipeline.
3. Theo dõi tình trạng hoạt động của các dịch vụ trong hệ thống.
4. Theo dõi dung lượng lưu trữ của MinIO và Iceberg.
5. Theo dõi hiệu suất thực thi của Spark.
6. Phát hiện sớm các vấn đề có khả năng khiến Pipeline chạy chậm, thất bại hoặc không thể thực thi.
7. Hỗ trợ xác định nguyên nhân sự cố và đánh giá mức độ ảnh hưởng đến Pipeline.

## 3. Phạm vi Dashboard

Thiết kế 4 màn hình chính.

### MÀN HÌNH 01: TỔNG QUAN VẬN HÀNH HỆ THỐNG

Màn hình tổng quan tình trạng hệ thống.

Các thẻ KPI:
- Tổng số DAG Runs.
- Số DAG Runs thành công.
- Số DAG Runs thất bại.
- Số DAG Runs đang chạy.
- Tỷ lệ DAG chạy thành công.
- Thời gian chạy trung bình của DAG.
- Số Task thất bại.
- Số dịch vụ HEALTHY / Tổng số dịch vụ.
- Lần chạy Pipeline thành công gần nhất.

Các biểu đồ:
- Thống kê DAG Run theo trạng thái.
- Xu hướng DAG thành công và thất bại theo thời gian.
- Xu hướng thời gian thực thi Pipeline.
- Tổng quan trạng thái các dịch vụ.
- Danh sách các DAG Run thất bại gần đây.
- Danh sách các sự cố hạ tầng gần đây.

### MÀN HÌNH 02: GIÁM SÁT PIPELINE

Giám sát chi tiết hoạt động của Airflow.

A. Giám sát DAG

Thông tin hiển thị:
- DAG ID.
- DAG Run ID.
- DAG Status.
- Start Time.
- End Time.
- Duration.
- Execution Date.
- Run Type.
- Queued Time nếu có.

Các chỉ số:
- Tổng số DAG Runs.
- Số DAG SUCCESS.
- Số DAG FAILED.
- Số DAG RUNNING.
- Số DAG QUEUED.
- Tỷ lệ DAG chạy thành công.
- Thời gian chạy trung bình của DAG.
- Thời gian chạy dài nhất của DAG.
- Lần chạy thành công gần nhất.
- Số DAG đang chạy đồng thời.

B. Giám sát Task

Thông tin hiển thị:
- DAG ID.
- Task ID.
- Run ID.
- Task Status.
- Start Time.
- End Time.
- Duration.
- Try Number.
- Max Tries.
- Retry Count.
- Error Message nếu có.

Các chỉ số:
- Tổng số Task.
- Số Task đang chạy.
- Số Task thành công.
- Số Task thất bại.
- Số Task có trạng thái UPSTREAM_FAILED.
- Số Task đang được Retry.
- Thời gian thực thi trung bình của Task.
- Tổng số Task thất bại.
- Tổng số lần Retry của Task.

C. Giám sát số lượng Task chạy đồng thời

Theo dõi:
- Số lượng Task RUNNING tại từng thời điểm.
- Số Task chạy đồng thời theo từng DAG.
- Tổng số Task chạy đồng thời trên toàn hệ thống.
- Xu hướng số lượng Task chạy đồng thời theo thời gian.

D. Giám sát hiệu suất thực thi

Các biểu đồ:
- Xu hướng thời gian chạy DAG.
- Xu hướng thời gian chạy Task.
- Xu hướng số lượng Task thất bại.
- Xu hướng số lần Retry của Task.
- Top 10 Task có thời gian thực thi dài nhất.
- Top 10 Task có số lần Retry cao nhất.

### MÀN HÌNH 03: GIÁM SÁT HẠ TẦNG VÀ CÁC DỊCH VỤ

Giám sát tình trạng hoạt động của các thành phần trong Lakehouse.

A. Trạng thái hoạt động của các dịch vụ

Theo dõi các dịch vụ:

- Airflow Webserver.
- Airflow Scheduler.
- Airflow Worker (nếu triển khai).
- PostgreSQL.
- Oracle.
- MinIO.
- Spark Master / Worker hoặc các thành phần Spark thực tế.
- Trino Coordinator / Worker.
- Superset.

Thông tin hiển thị:
- Service Name.
- Health Status: HEALTHY / UNHEALTHY / UNKNOWN.
- Container Status.
- Last Health Check.
- Restart Count.
- CPU Usage.
- Memory Usage.
- Error Information nếu có.

Phân biệt container đang RUNNING với dịch vụ thực sự HEALTHY. Ưu tiên sử dụng Healthcheck hoặc kiểm tra Endpoint thực tế.

B. Giám sát dung lượng lưu trữ MinIO

Theo dõi:
- Trạng thái hoạt động của MinIO.
- Tổng dung lượng lưu trữ nếu xác định được.
- Dung lượng đã sử dụng.
- Dung lượng còn trống.
- Tỷ lệ sử dụng dung lượng (%).
- Tổng số Bucket.
- Tổng số Object.
- Xu hướng tăng dung lượng lưu trữ.
- Dung lượng sử dụng theo từng Bucket.

C. Giám sát Iceberg

Theo dõi:
- Tổng số Iceberg Tables.
- Số lượng Table theo Database/Schema.
- Tổng số Snapshot.
- Tổng số Data Files.
- Tổng số Manifest Files.
- Tổng dung lượng dữ liệu của các Table.
- Dung lượng Metadata nếu có thể thu thập.
- Xu hướng tăng số lượng Snapshot.
- Orphan Files nếu có cơ chế kiểm tra.

Lưu ý: Dung lượng Iceberg cần được tính từ Metadata và Data Files, không được nhầm với tổng dung lượng lưu trữ của MinIO.

D. Giám sát Spark

Theo dõi:
- Application ID.
- Application Name.
- Application Status.
- Start Time.
- End Time.
- Execution Duration.
- Tổng số Job.
- Số Job hoàn thành.
- Số Job thất bại.
- Số Job đang chạy.
- Tổng số Stage.
- Số Stage thất bại.
- Tổng số Task.
- Số Task thất bại.
- Số Executor đang hoạt động.
- Số Executor thất bại.
- Dung lượng bộ nhớ Executor đang sử dụng.
- Mức sử dụng CPU nếu có dữ liệu.

Các biểu đồ:
- Thống kê Spark Application theo trạng thái.
- Thời gian thực thi Job.
- Xu hướng Job thất bại.
- Mức độ sử dụng Executor.
- Xu hướng Task thất bại.

E. Giám sát Trino

Theo dõi:
- Trạng thái hoạt động của Trino.
- Tổng số Query.
- Số Query đang chạy.
- Số Query thất bại.
- Số Query hoàn thành.
- Thời gian thực thi Query.
- Xu hướng Query thất bại.
- Mức sử dụng bộ nhớ nếu có dữ liệu.

### MÀN HÌNH 04: GIÁM SÁT SỰ CỐ VÀ HIỆU SUẤT

Màn hình hỗ trợ điều tra sự cố.

A. Danh sách sự cố gần đây

Thông tin hiển thị:
- Timestamp.
- Component.
- Service Name.
- DAG ID.
- Task ID.
- Error Type.
- Error Message.
- Severity.
- Incident Status.

B. Theo dõi xu hướng hiệu suất

Theo dõi:
- Xu hướng thời gian chạy DAG.
- Xu hướng thời gian chạy Task.
- Xu hướng số lần Retry.
- Xu hướng số lượng Pipeline thất bại.
- Thời gian thực thi Spark.
- Xu hướng tăng dung lượng MinIO.
- Số lần khởi động lại của các dịch vụ.

C. Phân tích mức độ ảnh hưởng đến Pipeline

Cần có khả năng liên kết sự cố hạ tầng với Pipeline bị ảnh hưởng.

Ví dụ:

MinIO UNHEALTHY
→ Spark không thể ghi dữ liệu
→ Task bronze_ingestion FAILED
→ DAG FAILED.

Hoặc:

Oracle UNHEALTHY
→ Không thể trích xuất dữ liệu
→ Task bronze_oracle FAILED
→ Các Task phía sau không thể tiếp tục.

## 4. Kiến trúc thu thập dữ liệu giám sát

Trước khi triển khai, hãy khảo sát cách thu thập dữ liệu từ từng thành phần.

Nguồn dữ liệu đề xuất:

| Thành phần | Nguồn thu thập |
|---|---|
| Airflow | Airflow Metadata DB / REST API |
| Docker | Docker API / cAdvisor |
| MinIO | MinIO Metrics Endpoint / Admin API |
| Iceberg | Iceberg Metadata / Catalog |
| Spark | Spark REST API / History Server |
| Trino | Trino REST API / System Tables |
| Oracle | SQL Health Check |
| PostgreSQL | pg_isready / SQL Metrics |

Ưu tiên sử dụng PostgreSQL schema `ops` để lưu trữ dữ liệu giám sát có cấu trúc, lịch sử ETL, trạng thái Healthcheck và kết quả tổng hợp.

Có thể sử dụng Prometheus để thu thập Metrics hạ tầng dạng Time-series.

Apache Superset kết nối tới các nguồn dữ liệu này để xây dựng Dashboard.

Không được giả định mọi dữ liệu giám sát đã có sẵn. Phải kiểm tra khả năng truy cập và phương thức thu thập thực tế.

## 5. Thiết kế Data Model

Khảo sát và thiết kế các bảng cần thiết trong schema `ops`.

Các bảng tham khảo:

- ops.pipeline_run_log
- ops.task_instance_monitoring
- ops.service_health
- ops.storage_metrics
- ops.spark_application_metrics
- ops.trino_query_metrics
- ops.data_quality_results
- ops.incident_log

Đối với mỗi bảng, cần xác định:
- Column Name.
- Data Type.
- Primary Key.
- Foreign Key nếu cần.
- Source System.
- Collection Frequency.
- Data Retention.

Đảm bảo dữ liệu lịch sử không bị ghi đè bởi những lần thu thập mới.

## 6. Yêu cầu thiết kế Dashboard

Thiết kế giao diện theo phong cách Enterprise Operations Dashboard.

Yêu cầu:
- Giao diện trực quan, dễ quan sát.
- Các thẻ KPI đặt ở phần đầu mỗi màn hình.
- Sử dụng màu sắc phân biệt trạng thái:
  - SUCCESS / HEALTHY: Xanh lá.
  - FAILED / UNHEALTHY: Đỏ.
  - RUNNING: Xanh dương.
  - WARNING: Cam.
  - UNKNOWN: Xám.
- Có bộ lọc thời gian.
- Có bộ lọc DAG ID.
- Có bộ lọc Task ID.
- Có bộ lọc Service.
- Có khả năng đi sâu từ màn hình tổng quan đến DAG Run và Task Instance.
- Có khả năng xem lịch sử và xu hướng theo thời gian.
- Ưu tiên bố cục dễ đọc, không nhồi nhét quá nhiều biểu đồ.

## 7. Quy tắc nghiệp vụ và cách tính Metrics

Đảm bảo các quy tắc:

- DAG SUCCESS chỉ tính DAG Run có trạng thái SUCCESS.
- DAG FAILED chỉ tính DAG Run có trạng thái FAILED.
- DAG RUNNING chỉ tính DAG Run đang RUNNING.
- DAG Duration = End Time - Start Time.
- Task Duration = End Time - Start Time.
- Last Successful Run lấy lần kết thúc SUCCESS gần nhất.
- Retry Count phải dựa trên lịch sử Attempt hoặc Try Number, không được đồng nhất với số Task FAILED.
- Concurrent Tasks phải tính theo số Task Instance có trạng thái RUNNING tại từng thời điểm, không cộng dồn các lần chạy.
- Phân biệt dữ liệu UNKNOWN với UNHEALTHY.
- Không sử dụng dữ liệu giả lập để hiển thị như dữ liệu thực tế.

Cần xử lý các trường hợp:
- Task chưa bắt đầu.
- Task đang RUNNING và chưa có End Time.
- Task có trạng thái SKIPPED.
- Task có trạng thái UPSTREAM_FAILED.
- DAG Run bị CANCELLED hoặc có trạng thái khác.
- Dữ liệu Metrics bị thiếu.

## 8. Yêu cầu khảo sát và triển khai

Trước khi viết code:

1. Đọc cấu trúc Repository của dự án.
2. Kiểm tra docker-compose.yml và các file cấu hình liên quan.
3. Xác định phiên bản Airflow, Spark, MinIO, Iceberg, Trino, PostgreSQL và Superset.
4. Xác định các Container, Network, Port và Volume đang sử dụng.
5. Xác định Airflow Metadata DB và cách truy cập.
6. Xác định chế độ triển khai Spark.
7. Xác định Iceberg Catalog hiện tại.
8. Xác định khả năng truy cập Metrics của từng dịch vụ.

Sau khi khảo sát, hãy trình bày:

- Kiến trúc Monitoring đề xuất.
- Luồng thu thập dữ liệu.
- Data Model.
- Danh sách Metrics có thể thu thập thực tế.
- Danh sách Metrics chưa thể thu thập và nguyên nhân.
- Các File cần tạo hoặc chỉnh sửa.

Sau khi thống nhất phương án, triển khai từng phần.

Các yêu cầu quan trọng:

- Không tự ý thay đổi cấu hình Docker Compose dùng chung của cả nhóm nếu chưa đánh giá ảnh hưởng đến các dịch vụ khác.
- Không thay đổi Port, Volume, Network, Environment Variables hoặc phiên bản Image một cách tùy tiện.
- Không ghi cứng thông tin xác thực trong Source Code.
- Không làm ảnh hưởng Pipeline Ingest hiện tại.
- Ưu tiên sử dụng các dịch vụ và hạ tầng sẵn có.
- Nếu cần bổ sung Container Monitoring, phải giải thích rõ mục đích và tài nguyên cần thiết.

## 9. Tiêu chí nghiệm thu

Dashboard được xem là hoàn thành khi:

1. Hiển thị được trạng thái DAG thực tế từ Airflow.
2. Hiển thị được trạng thái và thời gian chạy từng Task.
3. Theo dõi được Retry và Task FAILED.
4. Theo dõi được số Task chạy đồng thời theo thời gian.
5. Hiển thị được lần chạy thành công gần nhất.
6. Hiển thị được trạng thái Health của các dịch vụ.
7. Theo dõi được dung lượng lưu trữ MinIO.
8. Theo dõi được dung lượng dữ liệu Iceberg.
9. Theo dõi được Spark Application và Job Execution.
10. Có thể nhận diện vấn đề hạ tầng ảnh hưởng đến Pipeline.
11. Dữ liệu được cập nhật tự động theo chu kỳ thu thập.
12. Các KPI và biểu đồ sử dụng dữ liệu thực tế, có thể đối chiếu với hệ thống nguồn.

## 10. Các giai đoạn thực hiện

Không triển khai toàn bộ một cách vội vàng.

Thực hiện theo thứ tự:

- Giai đoạn 1: Khảo sát Repository và Hạ tầng.
- Giai đoạn 2: Thiết kế Kiến trúc Monitoring.
- Giai đoạn 3: Xây dựng Data Collection và Monitoring Database.
- Giai đoạn 4: Xây dựng Dataset và Chart trên Superset.
- Giai đoạn 5: Hoàn thiện Dashboard.
- Giai đoạn 6: Kiểm thử và Đối chiếu dữ liệu.

Sau mỗi giai đoạn, trình bày kết quả và những thay đổi đã thực hiện.

Ưu tiên tính chính xác của dữ liệu giám sát và tính ổn định của Pipeline hơn hình thức giao diện.


## 9. Yêu cầu về chất lượng Code và khả năng bảo trì

Tôi không có nền tảng chuyên sâu về lập trình và không muốn nhận những đoạn code quá phức tạp, khó đọc hoặc khó bảo trì.

Vì vậy, khi triển khai Monitoring System và Dashboard, bắt buộc tuân thủ các nguyên tắc sau:

### 9.1. Code phải rõ ràng và dễ hiểu

- Viết code đơn giản, dễ đọc, dễ theo dõi luồng xử lý.
- Ưu tiên cách viết trực quan thay vì sử dụng những kỹ thuật lập trình phức tạp khi không thực sự cần thiết.
- Đặt tên biến, hàm, class và file có ý nghĩa, phản ánh đúng chức năng.
- Không sử dụng tên viết tắt khó hiểu.
- Mỗi hàm nên đảm nhiệm một nhiệm vụ cụ thể.
- Tránh viết các hàm quá dài hoặc gộp nhiều chức năng không liên quan vào cùng một đoạn code.
- Không viết code quá ngắn theo kiểu tối giản khiến người đọc khó hiểu.

### 9.2. Bắt buộc có Comment giải thích

Các đoạn code quan trọng phải có comment bằng tiếng Việt để giải thích:

- Đoạn code này dùng để làm gì?
- Tại sao cần thực hiện bước xử lý này?
- Dữ liệu đầu vào là gì?
- Kết quả đầu ra là gì?
- Những xử lý đặc biệt hoặc điều kiện cần lưu ý.

Đặc biệt cần comment tại:
- Các câu SQL truy vấn Airflow Metadata DB.
- Các hàm thu thập Metrics từ các Service.
- Các hàm tính toán KPI.
- Các đoạn xử lý trạng thái DAG và Task.
- Các đoạn tính toán thời gian chạy và số Task đồng thời.
- Các đoạn xử lý lỗi và kết nối giữa các Service.
- Các cấu hình quan trọng.

Không cần comment từng dòng code đơn giản. Comment phải giải thích được mục đích và logic nghiệp vụ, tránh comment dư thừa.

### 9.3. Tổ chức thư mục khoa học

- Phân chia code theo từng chức năng.
- Tách biệt phần thu thập dữ liệu, xử lý dữ liệu, lưu trữ dữ liệu và hiển thị Dashboard.
- Không viết toàn bộ logic vào một file Python duy nhất.
- Không tạo quá nhiều file hoặc chia nhỏ một cách không cần thiết.
- Đặt tên file và thư mục dễ hiểu.
- Giữ nguyên cấu trúc dự án hiện tại nếu không có lý do thực sự cần thay đổi.

### 9.4. Quản lý cấu hình

- Không Hardcode thông tin kết nối Database, Password, Host, Port trong code.
- Sử dụng Environment Variables hoặc file cấu hình phù hợp.
- Có file `.env.example` mô tả các biến môi trường cần thiết.
- Có comment giải thích ý nghĩa của từng biến cấu hình.
- Không ghi thông tin nhạy cảm vào Git.

### 9.5. Xử lý lỗi và ghi Log

- Các thao tác kết nối Database, API và Service cần có xử lý lỗi rõ ràng.
- Khi xảy ra lỗi, Log phải thể hiện được Service nào gặp lỗi và nguyên nhân nếu xác định được.
- Không sử dụng `except` chung chung rồi bỏ qua lỗi.
- Không để một Service không khả dụng làm toàn bộ Monitoring System ngừng hoạt động nếu có thể xử lý độc lập.
- Phân biệt rõ lỗi kết nối, lỗi truy vấn, lỗi xử lý và lỗi dữ liệu.
- Có cơ chế ghi nhận thời điểm thu thập Metrics thất bại.

### 9.6. Giải thích Code sau mỗi giai đoạn

Sau khi hoàn thành từng giai đoạn triển khai, cần trình bày:

1. Đã tạo hoặc chỉnh sửa những file nào?
2. Mỗi file có chức năng gì?
3. Luồng hoạt động của code như thế nào?
4. Dữ liệu được lấy từ đâu?
5. Dữ liệu được xử lý và lưu trữ ra sao?
6. Cách kiểm tra kết quả hoạt động.
7. Cách xử lý những lỗi thường gặp.

Khi cung cấp lệnh Terminal, cần giải thích ngắn gọn lệnh đó thực hiện việc gì và chạy ở thư mục nào.

Không chỉ đưa code mà không giải thích cách hoạt động.

### 9.7. Nguyên tắc khi chỉnh sửa Code

- Trước khi sửa một file, phải đọc và hiểu nội dung hiện tại.
- Không tự ý viết lại toàn bộ file nếu chỉ cần sửa một phần.
- Không xóa các chức năng đang hoạt động nếu không có lý do.
- Không tạo code trùng lặp với chức năng đã tồn tại.
- Tận dụng các hàm, module và cấu hình hiện có.
- Sau khi sửa phải kiểm tra cú pháp và khả năng hoạt động.
- Đảm bảo những thay đổi mới không làm ảnh hưởng đến Pipeline hiện tại.

### 9.8. Yêu cầu bàn giao

Code sau khi hoàn thành phải đáp ứng:

- Dễ đọc.
- Dễ hiểu.
- Có comment tiếng Việt tại các logic quan trọng.
- Có cấu trúc rõ ràng.
- Có thể kiểm tra và bảo trì.
- Có hướng dẫn chạy và kiểm thử.
- Có tài liệu mô tả luồng hoạt động.

Ưu tiên chất lượng, tính minh bạch và khả năng bảo trì của code hơn việc viết code ngắn hoặc sử dụng kỹ thuật phức tạp.
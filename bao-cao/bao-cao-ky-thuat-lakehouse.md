# BÁO CÁO KỸ THUẬT — HỆ THỐNG DATA LAKEHOUSE BÁN LẺ

---

# CHƯƠNG 1. BÀI TOÁN VÀ MỤC TIÊU

## 1.1. Bối cảnh, hiện trạng và hạn chế

### 1.1.1. Bối cảnh

Doanh nghiệp bán lẻ đa quốc gia vận hành mạng lưới cửa hàng vật lý tại nhiều quốc gia, song song với kênh bán trực tuyến (Online). Dữ liệu giao dịch và danh mục được thu thập từ hai hệ thống riêng biệt: hệ thống Oracle quản lý giao dịch nội bộ, và tệp CSV xuất khẩu định kỳ từ các hệ thống vệ tinh. Nhu cầu phân tích nghiệp vụ tập trung vào bốn câu hỏi chính:

- Doanh thu và lợi nhuận theo thời gian, theo kênh bán và theo địa lý là bao nhiêu?
- Giá bán và giá vốn tại thời điểm đặt hàng là bao nhiêu, kể cả khi danh mục sản phẩm đã thay đổi sau đó?
- Lịch sử thay đổi thông tin khách hàng, cửa hàng, sản phẩm là gì?
- Phân khúc hành vi khách hàng (VIP, thường xuyên, mới, chỉ đăng ký) theo từng nguồn là thế nào?

### 1.1.2. Hiện trạng nguồn dữ liệu

**Nguồn Oracle** lưu bốn bảng giao dịch và danh mục trong schema `LAKEHOUSE`:

| Bảng | Nội dung | Đặc điểm |
|---|---|---|
| `CUSTOMERS` | Thông tin khách hàng | Có `updated_at`, `is_deleted` |
| `STORES` | Thông tin cửa hàng | Có `updated_at`, `is_deleted` |
| `PRODUCTS` | Danh mục sản phẩm | Có `updated_at`, `is_deleted` |
| `SALES` | Dòng hàng của đơn đặt | Có `updated_at`, `is_deleted` |

Mỗi bảng Oracle có cột `updated_at` (thời điểm sửa tại nguồn) và `is_deleted` (xóa mềm). Tuy nhiên, schema nguồn không có ràng buộc khóa ngoại (FK) hay NOT NULL được thực thi ở tầng cơ sở dữ liệu.

**Nguồn CSV** là các tệp được đặt tên theo ngày (`YYYY-MM-DD.csv`) trong các thư mục theo thực thể. Nguồn này xuất dữ liệu tương ứng bốn thực thể nhưng không có cột `is_deleted`, và mã khóa (`customer_key`, `store_key`, `product_key`) không duy nhất so với Oracle — cùng một giá trị `customer_key = 1` ở Oracle và CSV là hai khách hàng hoàn toàn khác nhau.

### 1.1.3. Hạn chế của hiện trạng

**Hai nguồn tách biệt, không có cơ sở thống nhất.** Dữ liệu Oracle và CSV được lưu tách nhau, không có lớp trung gian để hợp nhất và phân biệt nguồn gốc. Người dùng phân tích phải tự tra cứu và ghép từ hai hệ thống.

**Chất lượng dữ liệu không đồng nhất.** Nhiều vấn đề quan sát được trong dữ liệu nguồn: chuỗi ký tự có khoảng trắng thừa, mã bưu chính bị cắt mất số 0 đứng đầu (ví dụ: Mỹ cần 5 chữ số), giới tính không chuẩn hóa, giá trị `open_date` nghi ngờ là giá trị mặc định (01/01/2010 cho nhiều cửa hàng), không có cơ chế tự động phát hiện và cách ly dòng lỗi. `[CẦN BỔ SUNG MINH CHỨNG]` tỷ lệ dòng lỗi thực tế khi vận hành.

**Không lưu lịch sử thay đổi danh mục.** Khi giá sản phẩm hoặc thông tin khách hàng thay đổi tại nguồn, bản ghi cũ bị ghi đè. Hệ quả là không thể trả lời câu hỏi "giá bán tại thời điểm đặt hàng là bao nhiêu?" với các đơn hàng lịch sử.

**Không có cơ chế phát hiện thiếu dữ liệu.** Khi nguồn không gửi dữ liệu nhiều ngày liên tiếp, hệ thống không có cảnh báo tự động, dẫn đến báo cáo bị thiếu số liệu mà người dùng không hay.

**Khó kiểm soát và tái tạo.** Không có nhật ký ghi lại từng lần nạp dữ liệu, không có thông tin về số dòng đọc/ghi, không có cơ chế rollback khi phát hiện lô dữ liệu sai.

---

## 1.2. Mục tiêu, phạm vi và yêu cầu nghiệp vụ

### 1.2.1. Mục tiêu hệ thống

Dự án xây dựng nền tảng dữ liệu tập trung (Data Lakehouse) đáp ứng bốn mục tiêu:

1. **Thu thập và hợp nhất** dữ liệu từ Oracle và CSV vào một kho lưu trữ thống nhất, có thể truy vấn bằng SQL chuẩn.
2. **Chuẩn hóa và kiểm soát chất lượng** tự động: làm sạch dữ liệu, phân tách và cách ly dòng lỗi, ghi nhật ký từng lần chạy.
3. **Lưu lịch sử thay đổi** danh mục (khách hàng, cửa hàng, sản phẩm) để phục vụ phân tích hồi cứu và chụp giá tại thời điểm giao dịch.
4. **Phục vụ khai thác** thông qua giao diện SQL Lab tập trung, không yêu cầu người dùng truy cập trực tiếp vào nguồn.

### 1.2.2. Phạm vi

**Trong phạm vi:**
- Bốn thực thể dữ liệu: khách hàng, cửa hàng, sản phẩm, dòng hàng đặt.
- Ba tầng lưu trữ Medallion: Bronze (thô), Silver (đã làm sạch), Gold (mô hình phân tích), cùng tầng Quarantine và Audit.
- Hai nguồn dữ liệu: Oracle XE và tệp CSV.
- Môi trường triển khai: máy đơn, container hóa bằng Docker Compose.
- Cổng khai thác: Superset SQL Lab qua Trino.

**Ngoài phạm vi:**
- CDC (Change Data Capture) thời gian thực.
- Dashboard BI đầy đủ với biểu đồ trực quan.
- Tự động ẩn danh (masking) dữ liệu cá nhân (PII).
- Tự động xử lý lại dòng bị cách ly trong Quarantine.
- Triển khai môi trường production với tính sẵn sàng cao (HA).

### 1.2.3. Yêu cầu nghiệp vụ

| Mã | Yêu cầu |
|---|---|
| YN-01 | Tính doanh thu, lợi nhuận gộp theo giá tại thời điểm đặt hàng, không phải giá hiện tại |
| YN-02 | Lưu lịch sử thay đổi thông tin khách hàng, cửa hàng, sản phẩm để tra cứu ngược |
| YN-03 | Phân biệt doanh số theo kênh bán (cửa hàng vật lý và trực tuyến) |
| YN-04 | Phân khúc khách hàng theo hành vi mua hàng: VIP, thường xuyên, một lần, chỉ đăng ký |
| YN-05 | Nhóm khách theo độ tuổi tính đến ngày chạy báo cáo |
| YN-06 | Tự động phát hiện và cách ly dòng dữ liệu không hợp lệ, không làm gián đoạn luồng xử lý |
| YN-07 | Cập nhật dữ liệu định kỳ hằng ngày, tự phục hồi nếu bỏ qua vài ngày |
| YN-08 | Người dùng tự viết SQL và xuất kết quả, không phụ thuộc vào nhóm kỹ thuật |

---

# CHƯƠNG 2. THIẾT KẾ KIẾN TRÚC

## 2.1. Yêu cầu, nguyên tắc và định hướng Lakehouse

### 2.1.1. Yêu cầu kiến trúc

Từ các hạn chế hiện trạng và yêu cầu nghiệp vụ, hệ thống cần đáp ứng các yêu cầu kỹ thuật sau:

| Mã | Yêu cầu kỹ thuật |
|---|---|
| YK-01 | Hỗ trợ đọc tăng dần (incremental load) dựa trên mốc thời gian, không cần bảng trạng thái ngoài |
| YK-02 | Catalog bảng dùng chung giữa công cụ xử lý (Spark) và công cụ truy vấn (Trino) |
| YK-03 | Schema bảng khai báo tập trung bằng DDL, không phân tán trong code |
| YK-04 | Tự động khôi phục (rollback) bảng đích khi job gặp lỗi |
| YK-05 | Mỗi lần ghi tạo một phiên bản (snapshot), hỗ trợ tra cứu dữ liệu tại thời điểm quá khứ |
| YK-06 | Cổng kiểm soát chất lượng: tách dòng lỗi, kiểm tra sau khi ghi, mã thoát báo cho bộ điều phối |
| YK-07 | Nhật ký vận hành tập trung: số dòng đọc/ghi, mốc thời gian, trạng thái, snapshot ID |
| YK-08 | Truy vấn SQL chuẩn trên định dạng lưu trữ cột, bảo mật bằng xác thực người dùng |

### 2.1.2. Nguyên tắc thiết kế

**Tách biệt lưu trữ, xử lý và truy vấn.** Dữ liệu được lưu trên MinIO (object storage), xử lý bằng Spark (compute engine), truy vấn bằng Trino (query engine). Ba thành phần có thể mở rộng hoặc thay thế độc lập.

**Kiến trúc Medallion.** Dữ liệu đi qua ba tầng có mục tiêu rõ ràng: Bronze giữ nguyên dữ liệu thô, Silver chuẩn hóa và kiểm soát chất lượng, Gold phục vụ phân tích. Mỗi tầng có hợp đồng (contract) đầu vào và đầu ra xác định.

**Idempotent — chạy lại cho cùng kết quả.** Mọi job Spark đọc dữ liệu dựa trên mốc (watermark) lấy từ chính bảng đích, không dựa vào ngày lịch Airflow. Chạy lại cùng lô không ghi chồng thêm dữ liệu trùng.

**Truy vết toàn trình.** Mỗi dòng dữ liệu mang theo thông tin nguồn gốc: hệ thống nguồn, tệp nguồn, thời điểm nạp, mã lô (`_batch_code`), và UUID của lần chạy (`_batch_id`). Nhật ký chạy và kết quả kiểm tra chất lượng được lưu trong tầng Audit.

**Watermark tự suy luận.** Mốc nạp được tính từ giá trị lớn nhất của cột thời gian trong bảng đích, không dùng bảng trạng thái ngoài. Khi rollback bảng, mốc tự lùi theo.

### 2.1.3. Định hướng Lakehouse với Apache Iceberg

Hệ thống áp dụng kiến trúc Data Lakehouse: lưu dữ liệu dạng file Parquet trên object storage, nhưng cung cấp khả năng giao dịch (ACID) và truy vấn SQL thông qua định dạng bảng Apache Iceberg. Iceberg cung cấp ba tính năng quan trọng cho dự án: snapshot versioning (phục vụ rollback), schema evolution (thêm cột không làm vỡ pipeline), và phân vùng ẩn (hidden partitioning) không yêu cầu người dùng biết cấu trúc phân vùng khi truy vấn.

---

## 2.2. Kiến trúc tổng thể

### 2.2.1. Sơ đồ kiến trúc logic

```
┌─────────────────────────────────────────────────────────────────┐
│  NGUỒN                        XỬ LÝ               LƯU TRỮ     │
│                                                                  │
│  Oracle XE ──────┐          ┌─────────┐    ┌────────────────┐  │
│  (schema LAKEHOUSE)         │  Spark  │    │  Iceberg REST  │  │
│                   ├────────►│ 3.5.5   │───►│  Catalog       │  │
│  CSV files ───────┘  JDBC / │         │    │  (Postgres)    │  │
│  data/<thực thể>/ file read └─────────┘    └───────┬────────┘  │
│  YYYY-MM-DD.csv                                     │           │
│                                                     ▼           │
│          ĐIỀU PHỐI              METADATA    ┌──────────────┐    │
│         ┌──────────┐           ┌──────────┐ │  MinIO       │    │
│         │ Airflow  │──spark-   │ Postgres │ │  bucket      │    │
│         │ 2.9.3    │  submit   │ 16       │ │  lakehouse   │    │
│         └──────────┘           └──────────┘ │  (Parquet)   │    │
│                                             └──────┬───────┘    │
│         KHAI THÁC                                  │            │
│         ┌──────────┐    HTTPS  ┌──────────┐        │            │
│         │ Superset │──────────►│  Trino   │◄───────┘            │
│         │ SQL Lab  │           │  455     │   Iceberg REST       │
│         └──────────┘           └──────────┘                     │
└─────────────────────────────────────────────────────────────────┘
```

**Hình 2.1 — Kiến trúc logic hệ thống**
*[CẦN BỔ SUNG MINH CHỨNG: thay bằng sơ đồ đồ họa từ file `docs/architecture/technical-architecture.md` hoặc vẽ lại theo hình trên]*

### 2.2.2. Các nhóm thành phần

Hệ thống gồm 19 container chia thành năm nhóm chức năng:

| Nhóm | Container | Vai trò |
|---|---|---|
| **Nguồn** | `oracle-db` | Cơ sở dữ liệu nguồn, schema `LAKEHOUSE`, Oracle XE 21-slim |
| **Lưu trữ** | `minio`, `minio-init` | Object storage lưu file Parquet; `minio-init` tạo bucket và tài khoản một lần |
| **Metadata** | `postgres`, `pg-backup`, `iceberg-rest` | Postgres lưu metadata Airflow, Superset và Iceberg catalog; `iceberg-rest` cung cấp REST API catalog cho Spark và Trino |
| **Xử lý & Điều phối** | `spark-master`, `spark-worker`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `airflow-log-cleanup` | Spark chạy job xử lý; Airflow lập lịch và theo dõi |
| **Khai thác** | `trino`, `superset-init`, `superset`, `superset-worker`, `superset-beat`, `redis`, `mailpit` | Trino truy vấn Iceberg; Superset cung cấp SQL Lab và cảnh báo; Mailpit nhận email thông báo |

### 2.2.3. Tên catalog và không gian bảng

Spark gọi catalog là `lakehouse`, Trino gọi là `iceberg`. Hai tên trỏ về cùng một Iceberg REST Catalog và cùng bucket `lakehouse` trên MinIO. Các namespace (không gian bảng) trong catalog:

| Namespace | Mục đích |
|---|---|
| `bronze` | Dữ liệu thô từ nguồn, không biến đổi |
| `silver` | Dữ liệu đã làm sạch và chuẩn hóa |
| `gold` | Mô hình star schema phục vụ phân tích |
| `quarantine` | Dòng dữ liệu không qua kiểm tra chất lượng |
| `audit` | Nhật ký vận hành và kết quả kiểm tra |

---

## 2.3. Lựa chọn công nghệ

| Thành phần | Công nghệ | Phiên bản | Vai trò | Lý do chọn |
|---|---|---|---|---|
| Nguồn giao dịch | Oracle XE | 21-slim | Hệ thống OLTP nguồn | Nguồn đã có, driver JDBC ojdbc11 kết nối Spark |
| Nguồn tệp | CSV (`YYYY-MM-DD.csv`) | — | Dữ liệu xuất từ hệ thống vệ tinh | Định dạng phổ biến; đặt tên theo ngày tạo mốc tự nhiên |
| Công cụ xử lý | Apache Spark | 3.5.5 | Đọc nguồn, biến đổi, ghi Iceberg | Hỗ trợ JDBC Oracle, đọc CSV, ghi Iceberg; xử lý phân tán khi cần mở rộng |
| Định dạng bảng | Apache Iceberg | 1.6.1 | Lưu trữ ACID, snapshot, phân vùng | ACID trên object storage; snapshot rollback; schema evolution; hỗ trợ bởi cả Spark và Trino |
| REST Catalog | Tabular Iceberg REST | 1.6.0 | Catalog dùng chung giữa Spark và Trino | Một catalog duy nhất; không cần Polaris hay Nessie; Postgres đã có sẵn làm backend |
| Object storage | MinIO | 2025.4.22 | Lưu file Parquet | Tương thích S3 API; chạy on-premise; bật versioning giữ bản cũ 7 ngày |
| Metadata store | PostgreSQL | 16 | Lưu metadata Iceberg, Airflow, Superset | Một database phục vụ ba hệ thống; không thêm service |
| Điều phối | Apache Airflow | 2.9.3 | Lập lịch, theo dõi, truyền tham số cho Spark | DAG Python linh hoạt; pool tài nguyên kiểm soát song song |
| Công cụ truy vấn | Trino | 455 | SQL phân tích trên Iceberg | Tách biệt lớp truy vấn; hỗ trợ Iceberg REST; HTTPS + mật khẩu |
| Cổng khai thác | Apache Superset | 3.1.0 | SQL Lab, lưu truy vấn, cảnh báo tự động | Giao diện web; không cần dashboard; Alerts không cần cài Chromium |
| Hàng đợi cảnh báo | Valkey (Redis) | 8.1.9 | Message broker cho Superset Celery | Tích hợp sẵn Superset; nhẹ |
| Email nội bộ | Mailpit | 1.34.1 | Nhận email thử; không gửi ra ngoài | Kiểm tra cảnh báo mà không cần SMTP thật |

> Các công cụ được xem xét và loại trừ: dbt (không có trong mã nguồn — biến đổi thực hiện bằng Spark Python), Polaris và PyIceberg (không sử dụng — catalog quản lý qua Tabular iceberg-rest).

---

## 2.4. Mô hình Medallion, luồng end-to-end và các điểm kiểm soát

### 2.4.1. Mục tiêu từng tầng

| Tầng | Namespace | Mục tiêu | Cách ghi |
|---|---|---|---|
| **Bronze** | `bronze` | Giữ toàn bộ dữ liệu thô từ nguồn, có schema, có truy vết lô. Không biến đổi giá trị. | Chỉ thêm (append); lần đầu của một nguồn ghi đè dữ liệu cũ của chính nguồn đó |
| **Silver** | `silver` | Dữ liệu đã làm sạch, chuẩn hóa, có khóa thay thế, lưu lịch sử thay đổi (SCD2 cho danh mục). Dòng lỗi được cách ly. | MERGE theo khóa chính; bảng danh mục dùng SCD2 |
| | `quarantine` | Cách ly dòng vi phạm luật chất lượng, kèm nguyên nhân để xử lý sau | Chỉ thêm |
| **Gold** | `gold` | Star schema phục vụ phân tích: 4 bảng dimension, 1 bảng fact, 1 bảng tổng hợp phân khúc | MERGE copy-on-write theo khóa chính |
| **Audit** | `audit` | Nhật ký từng lần chạy job và kết quả từng lần kiểm tra chất lượng | Chỉ thêm |

### 2.4.2. Luồng end-to-end

```
                 ┌─────────────────────────────────────────────────┐
                 │                AIRFLOW (DAG cha)                 │
                 │    bronze >> silver >> gold >> hoàn tất          │
                 └──────┬──────────────┬──────────────┬────────────┘
                        │              │              │
              ┌─────────▼────┐  ┌──────▼──────┐  ┌───▼──────────┐
              │ bronze DAG   │  │ silver DAG  │  │ gold DAG     │
              │ 8 task       │  │ 4 task      │  │ 6 task       │
              └─────────┬────┘  └──────┬──────┘  └───┬──────────┘
                        │              │              │
   Oracle ──────────────►              │              │
   (JDBC, incremental)  │   Bronze.*   │   Silver.*   │   Gold.*
   CSV files ───────────► ──────────► ──────────────► ─────► Trino ► SQL Lab
   (file date watermark)
                        │              │              │
                        ▼              ▼              ▼
                     Audit.etl_run_log + Audit.dq_check_results
```

**Hình 2.2 — Luồng end-to-end từ nguồn đến khai thác**

Quy trình hằng ngày: Airflow kích hoạt DAG cha (`full_pipeline_DAG`) lúc 00:00 UTC (07:00 giờ Việt Nam). DAG cha gọi lần lượt ba DAG con. Bronze nạp song song tám task (bốn bảng × hai nguồn, Oracle trước CSV cho mỗi bảng). Silver xử lý ba bảng danh mục trước rồi mới xử lý `sales` (vì `sales` cần tra cứu khóa trong ba bảng kia). Gold xây dựng bốn dimension song song, rồi `fact_sales`, cuối cùng là `agg_customer_segment`.

### 2.4.3. Các điểm kiểm soát

| Điểm kiểm soát | Vị trí | Hành vi khi thất bại |
|---|---|---|
| Ép kiểu và ánh xạ cột Bronze | Nạp vào Bronze | Giá trị thành NULL, cảnh báo; không dừng pipeline |
| Luật từng dòng (DQ-01 đến DQ-05) | Làm sạch Silver | Dòng vi phạm vào Quarantine; dòng đúng vẫn được ghi |
| Kiểm tra cả bảng (DQ-06, 07, 08) | Sau ghi Silver và Gold | Rollback bảng về snapshot trước khi ghi; task Failed, không thử lại |
| Mã thoát Spark | Mỗi job | 0: thành công; 99: không có dữ liệu mới (Skipped); 3: lỗi DQ bảng (Failed không retry); 1: lỗi khác (Failed, retry 1 lần) |
| Nhật ký vận hành | Mỗi job | Luôn ghi `audit.etl_run_log` kể cả khi job lỗi; không xóa dữ liệu audit dù rollback |
| Cảnh báo tự động | Superset (08:00 hằng ngày) | Email qua Mailpit khi tỉ lệ dòng lỗi vượt ngưỡng, dữ liệu quá cũ, hoặc khối lượng bất thường |

---

# CHƯƠNG 4. DATA PIPELINE

## 4.1. Thiết kế chung

### 4.1.1. Các giai đoạn và hợp đồng vào/ra

Pipeline gồm ba giai đoạn chính, mỗi giai đoạn có hợp đồng (contract) đầu vào và đầu ra xác định:

| Giai đoạn | Đầu vào | Đầu ra | Điều kiện chuyển tiếp |
|---|---|---|---|
| **Bronze** (nạp thô) | Bảng Oracle / tệp CSV | `lakehouse.bronze.*` với metadata đầy đủ | Job exit 0; Bronze DAG Success |
| **Silver** (chuẩn hóa) | `bronze.*` (phần chưa nạp) | `silver.*` đã làm sạch + `quarantine.silver_rejects` | Job exit 0; DQ bảng pass |
| **Gold** (phân tích) | `silver.*` (phần chưa xử lý) | `gold.*` star schema | Job exit 0; DQ bảng pass |

**Điểm quan trọng:** Silver chỉ chạy khi Bronze thành công. Gold chỉ chạy khi Silver thành công. Nếu một tầng lỗi, các tầng sau không chạy trong cùng lượt đó.

### 4.1.2. Chế độ nạp: Full Load, Incremental và Reload

Hệ thống không có công tắc runtime để chuyển giữa full load và incremental. Chế độ nạp được xác định tự động từ trạng thái bảng đích:

| Trường hợp | Chế độ | Hành vi |
|---|---|---|
| Nguồn chưa có dữ liệu trong bảng đích (mốc = NULL) | **Full load tự động** | Đọc toàn bộ nguồn; ghi đè phần dữ liệu của nguồn đó trong bảng (không ảnh hưởng nguồn khác) |
| Nguồn đã có mốc | **Incremental** | Chỉ đọc phần mới hơn mốc; ghi thêm vào bảng |
| Truyền `--from-date` / `--to-date` cho Bronze | **Reload** | Đọc lại khoảng ngày đã nạp; phải `to_date ≤ mốc hiện tại`; luôn ghi thêm (không ghi đè) |

Trường hợp bỏ qua nhiều ngày không chạy, job tự đọc bù toàn bộ phần chưa nạp trong một lần chạy duy nhất, vì mốc là giá trị liên tục không ràng buộc với ngày lịch Airflow.

> Lưu ý: `load_mode` ghi vào `audit.etl_run_log` chỉ có giá trị ghi nhận (`incremental`, `reload`, `merge`, `full`), không phải công tắc điều khiển hành vi.

### 4.1.3. Cơ chế Watermark

Mốc nạp (watermark) được tính trực tiếp từ bảng đích, không có bảng trạng thái ngoài:

| Chặng | Cột mốc | Lấy từ đâu | Điều kiện đọc dữ liệu mới |
|---|---|---|---|
| Oracle → Bronze | `updated_at` (nguồn) | `max(updated_at)` trong `bronze.*` với `_source_system = 'oracle'` | `updated_at > TO_TIMESTAMP(mốc)` |
| CSV → Bronze | `_file_date` (tên tệp) | `max(_file_date)` với `_source_system = 'csv'` | Tên tệp `YYYY-MM-DD.csv` có ngày > mốc |
| Bronze → Silver | `_ingested_at` | `max(_ingested_at)` gộp từ `silver.*` **và** `quarantine.silver_rejects` (đúng bảng), tính riêng từng nguồn | `_ingested_at > mốc` của từng nguồn |
| Silver → Gold (`fact_sales`) | `_silver_updated_at` | `max(_silver_updated_at)` trong `gold.fact_sales` | `_silver_updated_at > mốc` |
| Silver → Gold (dim, agg) | Không dùng mốc | — | Tính lại toàn bộ, chỉ MERGE dòng thay đổi |

**Hệ quả quan trọng:** Khi rollback bảng về snapshot cũ hơn, mốc tự động lùi theo giá trị còn trong bảng. Lần chạy tiếp theo tự đọc lại phần bị rollback mà không cần can thiệp thủ công.

**Mốc Silver gộp cả Quarantine:** một dòng Bronze đã được đọc qua Silver (dù bị loại vào Quarantine) sẽ không được đọc lại lần sau, tránh xử lý trùng lắp.

### 4.1.4. Quy ước bảng Iceberg

| Chủ đề | Quy ước |
|---|---|
| Định dạng | Iceberg `format-version = 2` tất cả bảng |
| Phân vùng | Bronze: `days(_ingested_at)`; Silver `sales`: `months(order_date)`; Gold `fact_sales`: `months(order_date)`; Quarantine: `days(_quarantined_at)`; Dimension và Audit: không phân vùng |
| Chế độ ghi Gold | `copy-on-write` (CoW) cho tất cả 6 bảng Gold — đọc nhiều, ghi ít mỗi ngày; CoW tránh phải gộp file xóa khi Trino đọc |
| Tạo bảng | DDL tập trung tại `src/sql/ddl/<namespace>/<bảng>.sql`, dùng `CREATE TABLE IF NOT EXISTS`; `{table}` là placeholder cho tên đầy đủ |
| Khóa thay thế | SHA-256 của `_source_system | mã nguồn`; cửa hàng Online (mã 0) dùng chung id `sha2("ONLINE")`; `sales_line_id = sha256(nguồn|số đơn|dòng hàng)` |
| Snapshot và rollback | Mỗi lần ghi tạo một snapshot Iceberg; Silver và Gold lưu snapshot ID trước khi ghi — nếu kiểm tra DQ thất bại thì gọi `CALL system.rollback_to_snapshot()` |
| Truy vết lô | `_batch_code` = Airflow `run_id`; `_batch_id` = UUID của lần chạy job |

---

## 4.2. Oracle/CSV → Bronze

### 4.2.1. Nguyên tắc tổ chức

Mỗi thực thể (customers, stores, products, sales) tương ứng với **một bảng Bronze duy nhất**. Dữ liệu từ Oracle và CSV được ghi chung vào cùng bảng đó, phân biệt bằng cột `_source_system`. Ánh xạ từ cột nguồn sang cột Bronze khai báo trong `src/config/bronze_tables.yaml`; cấu trúc bảng định nghĩa trong `src/sql/ddl/bronze/<bảng>.sql`.

### 4.2.2. Các bước nạp một bảng

Hàm `load_table` trong `bronze_ingestor.py` thực hiện theo sáu bước cho mỗi cặp (bảng Bronze, nguồn):

**Bước 1 — Tạo bảng** từ DDL nếu chưa tồn tại. Kiểm tra các cột khai báo trong yaml phải có trong DDL; sai tên thì dừng ngay.

**Bước 2 — Xác định mốc nạp** của nguồn này trong bảng Bronze. Nếu truyền `--from-date/--to-date` (reload), kiểm tra khoảng ngày phải nằm trong phần đã nạp.

**Bước 3 — Đọc dữ liệu mới:**
- *Oracle:* Kết nối JDBC với `sessionInitStatement` thiết lập định dạng timestamp (`NLS_TIMESTAMP_FORMAT`). Với bảng lớn (`num_partitions > 1`, ví dụ `sales` dùng 8 partition), tính khoảng `[MIN, MAX]` của cột chia luồng rồi đọc song song.
- *CSV:* Lọc các tệp đặt tên đúng dạng `YYYY-MM-DD.csv` có ngày mới hơn mốc. Mọi cột đọc lên dạng chuỗi. Thêm tên tệp và ngày từ metadata Spark.

**Bước 4 — Ánh xạ, ép kiểu và thêm metadata.** Tạo từng cột Bronze theo ánh xạ trong yaml: cột nguồn tương ứng, hằng số khai báo sẵn (ví dụ: `is_deleted = false` cho CSV), hoặc NULL nếu không có nguồn. Ép kiểu theo DDL Bronze; giá trị ép thất bại thành NULL với cảnh báo (không loại dòng). Thêm cột metadata: `_ingested_at`, `_batch_code`, `_batch_id`, `_source_system`, `_source_file`, `_file_date`.

**Bước 5 — Ghi vào Bronze.** Lần đầu của một nguồn (`first_load = true`): ghi đè phần dữ liệu có `_source_system` tương ứng (không ảnh hưởng nguồn khác). Các lần sau: ghi thêm (append).

**Bước 6 — Ghi nhật ký** vào `audit.etl_run_log` với số dòng đọc, mốc từ/đến, snapshot ID, trạng thái.

**Hình 4.1** — *[CẦN BỔ SUNG MINH CHỨNG: sơ đồ 6 bước load_table, file `bao-cao/hinh/hinh-4-1-bronze.png`]*

### 4.2.3. Ví dụ ánh xạ cột — bảng sales

| Cột Bronze | Nguồn Oracle | Nguồn CSV | Kiểu |
|---|---|---|---|
| `order_number` | `order_number` | `order_number` | STRING |
| `line_item` | `line_item` | `line_item` | INT |
| `order_date` | `order_date` | `order_date` | DATE |
| `quantity` | `quantity` | `quantity` | INT |
| `is_deleted` | `is_deleted` | *hằng* `false` | BOOLEAN |
| `updated_at` | `updated_at` | `updated_at` | TIMESTAMP |
| `_source_system` | `'oracle'` | `'csv'` | STRING |
| `_source_file` | NULL | Từ metadata tệp | STRING |
| `_file_date` | NULL | 10 ký tự đầu tên tệp | STRING |

### 4.2.4. Điều phối Bronze trong Airflow

DAG `bronze` có tám task (bốn bảng × hai nguồn). Với mỗi bảng, task Oracle chạy trước task CSV để hai nguồn ghi tuần tự, tránh xung đột ghi trên cùng bảng Iceberg. Task CSV dùng `trigger_rule=all_done` nên vẫn chạy dù task Oracle lỗi hoặc bị skipped. Khi job Spark báo exit code 99 (không có dữ liệu mới), Airflow đánh dấu task là **Skipped** thay vì Failed.

---

## 4.3. Bronze → Silver: làm sạch, MERGE, SCD2 và Quarantine

### 4.3.1. Tám bước xử lý một bảng Silver

Class `BaseSilver` trong `silver_runner.py` thực hiện theo thứ tự:

1. Tạo bảng Silver và bảng Quarantine từ DDL nếu chưa có.
2. Đọc phần mới của Bronze (sau mốc đã nạp, tính riêng từng nguồn, gộp cả Quarantine). Gắn `_natural_key` và `_raw_payload` để ghi vào Quarantine nếu dòng bị loại.
3. Làm sạch và tạo cột Silver (hàm `transform()` của từng bảng).
4. Tách dòng đúng / dòng lỗi theo luật DQ từng dòng (thuộc tính `rules` của từng bảng).
5. Loại bỏ trùng lặp trong cùng lô: giữ dòng mới nhất theo `updated_at` giảm dần, hòa thì giữ theo `_ingested_at` giảm dần.
6. Ghi dòng đúng vào Silver (MERGE SCD1 hoặc SCD2).
7. Kiểm tra cả bảng (DQ-06, DQ-07, DQ-08) trên các khóa vừa ghi.
8. Ghi dòng lỗi vào Quarantine.

**Thứ tự ghi quan trọng:** Quarantine được ghi sau cùng (bước 8), chỉ khi Silver đã kiểm tra thành công (bước 7). Nếu bước 6–7 thất bại, Silver rollback về snapshot trước và Quarantine không được ghi — đảm bảo lần chạy lại sẽ xử lý lại toàn bộ lô đó.

**Phụ thuộc bảng:** `sales` không chạy nếu bất kỳ bảng nào trong ba bảng `customers`, `stores`, `products` gặp lỗi, vì `sales` cần tra cứu khóa thay thế trong ba bảng đó.

### 4.3.2. Đọc tăng dần từ Bronze

Silver đọc từ bảng Bronze theo điều kiện: với mỗi nguồn (`_source_system`), chỉ lấy dòng có `_ingested_at` lớn hơn mốc đã nạp của nguồn đó. Mốc được tính bằng cách lấy `max(_ingested_at)` gộp từ cả bảng Silver lẫn các dòng liên quan trong Quarantine, tính riêng cho từng `_source_system`. Nguồn chưa có mốc (lần đầu) thì lấy toàn bộ.

### 4.3.3. Làm sạch và chuẩn hóa theo bảng

| Bảng | Các biến đổi chính |
|---|---|
| **customers** | `TRIM` và đổi chuỗi rỗng thành NULL; `city` viết hoa chữ đầu; `state_code` viết hoa; `zip_code` thêm số 0 đứng đầu theo quốc gia (Mỹ, Đức, Pháp, Ý: 5 chữ số; Úc: 4 chữ số); giới tính chuẩn hóa thành `Male`, `Female` hoặc `Unknown`; sửa trường hợp đặc biệt `state_code = NULL` và `state = 'Napoli'` thành `NA` |
| **stores** | Phát hiện cửa hàng Online (mã = 0 hoặc `country = 'Online'`); đặt tên cửa hàng (`Online Store` hoặc `state - country`); phân loại kênh bán (`ONLINE`/`IN_STORE`); phân hạng diện tích (`SMALL` < 500 m², `MEDIUM` < 1500 m², `LARGE` ≥ 1500 m²); diện tích Online = 0 |
| **products** | Ép sang `DECIMAL(18,2)`; tính lợi nhuận đơn vị (`unit_margin_usd = price - cost`) và tỷ suất lợi nhuận (`margin_pct`); phân hạng giá: `BUDGET` < 50 USD, `MID_RANGE` < 500 USD, `PREMIUM` ≥ 500 USD |
| **sales** | Tạo khóa thay thế `sales_line_id`, `order_id` bằng SHA-256; xác định kênh bán và trạng thái giao hàng; tính số ngày giao hàng; tra cứu và gắn `customer_id`, `store_id`, `product_id` từ bảng master Silver |

### 4.3.4. Khóa thay thế và tra cứu toàn vẹn tham chiếu

Mỗi bảng Silver sử dụng **khóa thay thế (surrogate key)** tính bằng SHA-256 từ `_source_system` và mã nghiệp vụ gốc. Cơ chế này đảm bảo cùng mã nguồn từ hai hệ thống khác nhau không xung đột. Ví dụ:

- `customer_id = sha256('oracle|1')` ≠ `sha256('csv|1')`
- Cửa hàng Online (mã 0): tất cả nguồn dùng chung `sha256('ONLINE')`, vì cửa hàng Online là thực thể duy nhất

Với bảng `sales`, sau khi tính khóa ứng viên cho `customer_id`, `store_id`, `product_id`, job thực hiện LEFT JOIN với bảng master Silver (chỉ lấy dòng `is_current`). Nếu mã không tìm thấy trong master, cột id trả về NULL — dòng đó vi phạm DQ-05 và bị đưa vào Quarantine.

### 4.3.5. Loại bỏ trùng lặp và MERGE SCD1

Với bảng `sales` (SCD1), mỗi mã `sales_line_id` chỉ được giữ một dòng. Trước khi MERGE, job dùng `ROW_NUMBER()` phân vùng theo `sales_line_id`, sắp xếp theo `updated_at` giảm dần rồi `_ingested_at` giảm dần — giữ lại dòng xếp hạng 1.

MERGE SCD1 cập nhật bảng Silver khi `source.updated_at >= target.updated_at`, đảm bảo bản cũ hơn không ghi đè bản mới hơn — idempotent khi chạy lại.

### 4.3.6. SCD Type 2 cho bảng danh mục

Ba bảng danh mục (`customers`, `stores`, `products`) lưu lịch sử thay đổi theo SCD Type 2. Mỗi khi một trong các cột được theo dõi (`tracked_columns` khai báo trong `silver_tables.yaml`) thay đổi, dòng cũ được đóng và dòng mới được thêm vào.

Cơ chế SCD2 trong `iceberg_writer.py`:

| Cột | Ý nghĩa |
|---|---|
| `valid_from` | Thời điểm phiên bản bắt đầu đúng (`updated_at` nguồn; nếu trống thì dùng `_ingested_at`) |
| `valid_to` | Thời điểm phiên bản hết đúng; NULL nghĩa là phiên bản hiện tại |
| `is_current` | `true` ở dòng là phiên bản mới nhất |

**Xử lý phiên bản đến trễ (late arrival):** Nếu một phiên bản có `valid_from` nhỏ hơn phiên bản đang có trong bảng, job vẫn chèn đúng vị trí trong timeline và tính lại `valid_to` cho các phiên bản xung quanh. Phiên bản trùng nội dung (`tracked_columns` không đổi so với bản liền trước) thì bị bỏ; bản liền trước nhận `updated_at` và metadata nạp của dòng bị bỏ.

**Ví dụ minh họa SCD2 — khách hàng thay đổi thành phố:**

| `customer_id` | `city` | `valid_from` | `valid_to` | `is_current` |
|---|---|---|---|---|
| `sha256('oracle\|101')` | `New York` | `2026-01-15 09:00` | `2026-06-01 10:30` | false |
| `sha256('oracle\|101')` | `Los Angeles` | `2026-06-01 10:30` | NULL | true |

Truy vấn bản hiện tại: `WHERE is_current`. Xem lịch sử: `WHERE customer_code = 101 ORDER BY valid_from`.

### 4.3.7. Luật kiểm tra chất lượng từng dòng

| Mã luật | Tên | Áp dụng bảng | Điều kiện vi phạm (đại diện) |
|---|---|---|---|
| DQ-01 | Completeness | Tất cả | Cột bắt buộc là NULL sau khi transform |
| DQ-02 | Range | stores, products, sales | `square_meters <= 0`; `unit_price_usd <= 0`; `unit_cost_usd < 0`; `quantity <= 0` |
| DQ-03 | Consistency | products | `unit_cost_usd > unit_price_usd` |
| DQ-05 | Referential Integrity | sales | `customer_id`, `store_id`, hoặc `product_id` là NULL sau khi tra cứu master |

Dòng vi phạm được ghi vào bảng `quarantine.silver_rejects` với `_error_code`, `_error_reason` và `_raw_payload` (toàn bộ dòng gốc dạng JSON).

### 4.3.8. Kiểm tra cả bảng sau khi ghi

Sau khi MERGE vào Silver, job kiểm tra các khóa vừa ghi theo ba luật cả bảng:

| Mã luật | Kiểm tra | Áp dụng |
|---|---|---|
| DQ-08 | Mọi khóa đọc vào (hợp lệ) đều có trong Silver sau khi ghi | Tất cả bảng Silver |
| DQ-06 | SCD1: không trùng khóa chính; SCD2: không trùng (khóa, `valid_from`) | Tất cả bảng Silver |
| DQ-07 | Mỗi khóa có đúng một dòng `is_current = true` | Chỉ bảng SCD2 |

Nếu một trong các kiểm tra này thất bại, Silver rollback về snapshot trước khi ghi, Quarantine không được cập nhật, task Airflow báo Failed và không thử lại tự động.

**Hình 4.2** — *[CẦN BỔ SUNG MINH CHỨNG: sơ đồ luồng Silver với một bảng Bronze, quarantine và master, file `bao-cao/hinh/hinh-4-3-silver.png`]*

---

## 4.4. Silver → Gold: Dimension, Fact, bảng tổng hợp và mô hình dữ liệu

### 4.4.1. Mô hình dữ liệu Gold — Star Schema

```
              dim_date              dim_customers
                │                       │
                │                       │
                │   ┌─────────────┐     │
  dim_stores ───┼───┤  fact_sales ├─────┘
                │   └──────┬──────┘
                │          │
              dim_products │
                           │
                     agg_customer_segment
                     (1-1 với dim_customers)
```

**Hình 4.3** — *[CẦN BỔ SUNG MINH CHỨNG: ERD đầy đủ từ file `bao-cao/hinh/hinh-4-5-gold-erd.png` với đủ cột và quan hệ FK]*

### 4.4.2. Grain, khóa chính và khóa ngoại

| Bảng | Grain (một dòng là) | Khóa chính | Nguồn | Cách ghi |
|---|---|---|---|---|
| `dim_date` | Một ngày trong lịch | `date_key` (INT, YYYYMMDD) | Khoảng ngày từ `silver.sales` và `silver.stores` | upsert (tính lại, MERGE dòng thay đổi) |
| `dim_customers` | Một khách hàng (bản hiện tại) | `customer_id` | `silver.customers WHERE is_current` | upsert |
| `dim_stores` | Một cửa hàng (bản hiện tại) | `store_id` | `silver.stores WHERE is_current` | upsert |
| `dim_products` | Một sản phẩm (bản hiện tại) | `product_id` | `silver.products WHERE is_current` | upsert |
| `fact_sales` | Một dòng hàng trong đơn đặt | `sales_line_id` | `silver.sales` + giá từ `silver.products` | merge incremental |
| `agg_customer_segment` | Một khách hàng | `customer_id` | `silver.customers` + `gold.fact_sales` | upsert (sau fact_sales) |

Dimension Gold là SCD1: lịch sử lưu ở Silver, Gold chỉ giữ bản hiện tại. Dimension không xóa dòng: khách hàng, sản phẩm, cửa hàng bị xóa mềm ở nguồn vẫn còn trong Gold với `is_deleted = true` để `fact_sales` không mất khóa ngoại.

### 4.4.3. Dimension — upsert từ Silver hiện tại

Các bảng dimension được tính lại toàn bộ trong mỗi lần chạy, nhưng chỉ ghi những dòng thực sự thay đổi (phương thức `changed_rows` dùng `subtract` để tìm sự khác biệt). Dòng không thay đổi không được ghi lại — `_gold_loaded_at` phản ánh lần cuối dòng đó có biến đổi.

**dim_customers** bổ sung hai cột tính toán theo ngày chạy Gold:
- `age`: số tuổi tính từ `birthday` đến ngày chạy.
- `age_group`: phân nhóm tuổi theo ngưỡng `<25`, `25-34`, `35-44`, `45-54`, `55-64`, `65+`, `Unknown`.

**dim_stores** bổ sung `is_online`, `store_age_years` và cờ `is_default_open_date` (đánh dấu cửa hàng có `open_date = 2010-01-01`, nghi ngờ là giá trị mặc định của nguồn).

**dim_products** giữ cả sản phẩm chưa bán và đã xóa mềm để bảo toàn toàn vẹn tham chiếu với `fact_sales`.

### 4.4.4. Fact Sales — incremental với chụp giá tại thời điểm đặt hàng

`fact_sales` xử lý theo chế độ incremental: chỉ đọc phần `silver.sales` có `_silver_updated_at` lớn hơn mốc hiện tại trong `gold.fact_sales`.

**Chụp giá (BR-05):** Giá bán (`unit_price_usd`) và giá vốn (`unit_cost_usd`) được lấy từ phiên bản `silver.products` tương ứng với **ngày đặt hàng** (`order_date`), không phải giá hiện tại. Điều này đảm bảo fact_sales phản ánh đúng giá trị kinh tế tại thời điểm giao dịch, kể cả khi sản phẩm đã thay đổi giá nhiều lần sau đó.

Ví dụ minh họa:

| Phiên bản sản phẩm P1 | `unit_price_usd` | `valid_from` | `valid_to` |
|---|---|---|---|
| Phiên bản 1 | 80 USD | 2019-01-01 | 2021-01-01 |
| Phiên bản 2 | 100 USD | 2021-01-01 | NULL |

- Đơn đặt ngày 15/01/2020 → lấy giá 80 USD.
- Đơn đặt ngày 01/02/2021 → lấy giá 100 USD.

Giá được chụp một lần duy nhất khi dòng được nạp lần đầu vào Gold (`preserve_on_update = ("unit_price_usd", "unit_cost_usd", "price_snapshot_at")`). Khi dòng được cập nhật sau (ví dụ `quantity` thay đổi), MERGE giữ nguyên giá đã chụp và tính lại các measure (`gross_revenue_usd = quantity × unit_price_usd` đã chụp).

**Các cột measure trong fact_sales:**

| Cột | Công thức |
|---|---|
| `gross_revenue_usd` | `quantity × unit_price_usd` |
| `total_cost_usd` | `quantity × unit_cost_usd` |
| `gross_profit_usd` | `quantity × (unit_price_usd − unit_cost_usd)` |

### 4.4.5. Phân khúc khách hàng — agg_customer_segment

Bảng `agg_customer_segment` chạy sau `fact_sales` và gắn 1-1 với `dim_customers`. Mỗi dòng tổng hợp chỉ số mua hàng và phân khúc của một khách hàng.

**Thuật toán phân khúc (BR-12)** áp dụng trong cùng nguồn (`_source_system`), vì Oracle và CSV là hai tập khách hàng độc lập:

| Phân khúc | Điều kiện |
|---|---|
| `REGISTERED_ONLY` | Chưa có đơn hàng nào |
| `VIP` | Top 10% doanh thu trọn đời (`lifetime_revenue_usd`) trong số khách đã mua của cùng nguồn (ưu tiên kiểm tra trước `ONE_TIME`/`REPEAT`) |
| `ONE_TIME` | Đúng một đơn hàng |
| `REPEAT` | Từ hai đơn hàng trở lên |

Tỷ lệ VIP (`vip_top_pct = 0.10`) khai báo trong `src/config/gold_tables.yaml`, không viết cứng trong code.

### 4.4.6. Kiểm tra cả bảng Gold (DQ-06, DQ-08) và thứ tự chạy

Sau mỗi lần MERGE vào Gold, job kiểm tra:

| Luật | Kiểm tra | Mức độ |
|---|---|---|
| DQ-06 | Không trùng khóa chính trong các dòng vừa ghi | ERROR |
| DQ-08 | Số dòng (và tổng `quantity` với `fact_sales`) khớp với bảng Silver nguồn, theo từng `_source_system` | ERROR (dim/agg), BLOCKER (`fact_sales`) |

Mức BLOCKER của `fact_sales` đồng nghĩa với ERROR về hành vi: khi kiểm tra DQ-08 thất bại, bảng Gold rollback, task Failed, không thử lại.

**Thứ tự chạy trong Airflow:**

```
dim_date  ┐
dim_products ├─ chạy song song ─► fact_sales ─► agg_customer_segment
dim_stores  ┤
dim_customers ┘
```

---

## 4.5. Khai thác dữ liệu bằng Trino và Superset SQL Lab

### 4.5.1. Trino đọc Iceberg

Trino kết nối Iceberg REST Catalog qua cùng endpoint với Spark (`http://iceberg-rest:8181`) và truy cập các file Parquet trên MinIO. Tên catalog trong Trino là `iceberg` (Spark dùng `lakehouse`), nhưng cả hai trỏ về cùng danh mục và cùng bucket. Trino chạy với HTTPS và xác thực mật khẩu (không hỗ trợ truy vấn ẩn danh).

Phân quyền tại Trino: tài khoản dịch vụ `superset_service` và `airflow_service` chỉ được đọc catalog `iceberg`, không có quyền trên catalog `oracle` hay `system`.

### 4.5.2. Superset SQL Lab kết nối Trino

Superset kết nối Trino qua URI `trino://superset_service@trino:8443/iceberg`. Người dùng mở **SQL Lab**, chọn database `Trino - Iceberg`, chọn schema (`gold`, `silver`, `audit`, `quarantine`) rồi viết truy vấn tự do.

Luồng xử lý khi người dùng chạy SQL: trình duyệt gửi lệnh đến Superset Web → Superset lưu trạng thái vào Postgres metadata của Superset → Superset gửi SQL tới Trino qua HTTPS → Trino hỏi Iceberg REST Catalog để biết danh sách file Parquet mới nhất → Trino đọc file từ MinIO → kết quả trả về Superset và hiển thị.

Superset RBAC phân quyền theo schema:

| Nhóm | Bronze | Audit / Quarantine | silver.customers (PII) | Gold |
|---|---|---|---|---|
| Admin | ✅ | ✅ | ✅ | ✅ |
| DE_Custom | ✅ | ✅ | ✅ | ✅ |
| Analyst_Custom | ❌ | ❌ | ❌ | ✅ |

> `[CẦN XÁC MINH]` cấu hình Role DE_Custom / Analyst_Custom trong mã nguồn (tài liệu `docs/luong-superset-chi-tiet.md` mô tả chi tiết nhưng chưa có script tạo role tự động trong repo).

### 4.5.3. Truy vấn nghiệp vụ mẫu trên tầng Gold

Người dùng thực hiện toàn bộ phân tích qua Trino với prefix `iceberg.` cho tên catalog:

**Doanh thu và lợi nhuận theo tháng và kênh bán:**
```sql
SELECT
    DATE_TRUNC('month', order_date)  AS order_month,
    sales_channel,
    SUM(gross_revenue_usd)           AS revenue,
    SUM(gross_profit_usd)            AS profit,
    COUNT(DISTINCT order_id)         AS orders
FROM iceberg.gold.fact_sales
WHERE NOT is_deleted
GROUP BY 1, 2
ORDER BY 1 DESC, 2;
```

**Hiệu suất cửa hàng theo hạng diện tích:**
```sql
SELECT
    s.store_size_tier,
    s.country,
    COUNT(DISTINCT f.order_id)       AS total_orders,
    SUM(f.gross_revenue_usd)         AS total_revenue
FROM iceberg.gold.fact_sales f
JOIN iceberg.gold.dim_stores s USING (store_id)
WHERE NOT f.is_deleted
GROUP BY 1, 2
ORDER BY total_revenue DESC;
```

**Phân bổ phân khúc khách hàng theo nguồn:**
```sql
SELECT
    _source_system,
    customer_segment,
    COUNT(*) AS customers
FROM iceberg.gold.agg_customer_segment
GROUP BY 1, 2
ORDER BY 1, customers DESC;
```

**Theo dõi vận hành — nhật ký chạy job gần nhất:**
```sql
SELECT
    dag_id, job_name, target_table, source_system,
    load_mode, status, rows_read, rows_written,
    duration_sec, started_at
FROM iceberg.audit.etl_run_log
ORDER BY started_at DESC
LIMIT 20;
```

**Hình 4.4** — *[CẦN BỔ SUNG MINH CHỨNG: ảnh chụp SQL Lab với một trong các truy vấn trên và kết quả trả về]*

### 4.5.4. Đánh giá khả năng khai thác

Mô hình Gold đáp ứng đầy đủ các yêu cầu nghiệp vụ đã đặt ra:

- **Giá tại thời điểm đặt hàng (YN-01):** `fact_sales` chụp `unit_price_usd` và `unit_cost_usd` lúc nạp lần đầu; lấy từ phiên bản `silver.products` khớp ngày đặt hàng.
- **Lịch sử danh mục (YN-02):** Lưu ở Silver (SCD2); Gold dimension giữ bản hiện tại; người dùng muốn tra lịch sử truy vấn trực tiếp `iceberg.silver.customers` hoặc `iceberg.silver.products`.
- **Kênh bán (YN-03):** Cột `sales_channel` trong `fact_sales` và `dim_stores` với `store_type`, `is_online`.
- **Phân khúc khách hàng (YN-04):** Bảng `agg_customer_segment` sẵn sàng JOIN với `dim_customers`.
- **Nhóm tuổi (YN-05):** Cột `age` và `age_group` trong `dim_customers`, tính theo ngày chạy Gold.
- **Đếm đơn chính xác (tránh đếm trùng):** Dùng `COUNT(DISTINCT order_id)` thay vì `COUNT(*)` vì một đơn có thể nhiều dòng hàng.

---

*Tài liệu kết thúc tại đây. Các phần chưa có căn cứ từ mã nguồn đã được đánh dấu `[CẦN XÁC MINH]` hoặc `[CẦN BỔ SUNG MINH CHỨNG]`. Hình minh họa (4.1, 4.2, 4.3, 4.4) và ảnh vận hành cần bổ sung từ kết quả chạy thực tế.*

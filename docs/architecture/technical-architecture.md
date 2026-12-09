# Tài liệu Kiến trúc Kỹ thuật — Hệ thống Data Lakehouse bán lẻ

| Thuộc tính | Nội dung |
|---|---|
| Loại tài liệu | Technical Architecture Document |
| Phiên bản | 1.0 — 05/12/2026 |
| Căn cứ | Mã nguồn và cấu hình của nhánh `trang/ingestion` tại ngày 05/12/2026 (gồm cả các thay đổi chưa commit), đối chiếu với bảng tính thiết kế cấu trúc bảng và các tài liệu vận hành của dự án |
| Đối tượng đọc | Data Engineer, người vận hành nền tảng, người review kiến trúc |

**Quy ước trạng thái** dùng xuyên suốt tài liệu:

| Nhãn | Ý nghĩa |
|---|---|
| **[Đã triển khai]** | Xác minh được trong mã nguồn hoặc cấu hình triển khai |
| **[Cấu hình thủ công]** | Thực hiện qua giao diện quản trị, không nằm trong mã nguồn; chỉ được mô tả trong tài liệu hướng dẫn nên không xác minh được trạng thái thực tế |
| **[Chưa triển khai]** | Có trong thiết kế hoặc đề xuất, chưa có trong mã nguồn |
| **[Rủi ro]** | Hạn chế hoặc điểm cần kiểm chứng phát hiện khi đối chiếu thiết kế với triển khai |

Phần không ghi nhãn là mô tả thiết kế đang chạy, tức **[Đã triển khai]**.

## Mục lục

1. [Tổng quan hệ thống và phạm vi](#1-tổng-quan-hệ-thống-và-phạm-vi)
2. [Kiến trúc tổng thể và vai trò các thành phần](#2-kiến-trúc-tổng-thể-và-vai-trò-các-thành-phần)
3. [Kiến trúc hạ tầng và triển khai](#3-kiến-trúc-hạ-tầng-và-triển-khai)
4. [Kiến trúc luồng dữ liệu từ nguồn đến tầng khai thác](#4-kiến-trúc-luồng-dữ-liệu-từ-nguồn-đến-tầng-khai-thác)
5. [Thiết kế chi tiết Bronze, Silver, Quarantine và Gold](#5-thiết-kế-chi-tiết-bronze-silver-quarantine-và-gold)
6. [Mô hình dữ liệu và quan hệ giữa các thực thể](#6-mô-hình-dữ-liệu-và-quan-hệ-giữa-các-thực-thể)
7. [Ingestion, Incremental Load, Watermark, Deduplication và SCD](#7-ingestion-incremental-load-watermark-deduplication-và-scd)
8. [Data Quality và xử lý dữ liệu không hợp lệ](#8-data-quality-và-xử-lý-dữ-liệu-không-hợp-lệ)
9. [Điều phối quy trình, phụ thuộc và xử lý lỗi](#9-điều-phối-quy-trình-phụ-thuộc-và-xử-lý-lỗi)
10. [Audit, Logging, Monitoring và khả năng khôi phục](#10-audit-logging-monitoring-và-khả-năng-khôi-phục)
11. [Phân quyền và kiểm soát truy cập dữ liệu](#11-phân-quyền-và-kiểm-soát-truy-cập-dữ-liệu)
12. [Mở rộng, bảo trì, hạn chế và hướng phát triển](#12-mở-rộng-bảo-trì-hạn-chế-và-hướng-phát-triển)
- [Phụ lục A — Danh mục bảng dữ liệu](#phụ-lục-a--danh-mục-bảng-dữ-liệu)

---

## 1. Tổng quan hệ thống và phạm vi

### 1.1. Bài toán

Dữ liệu bán hàng của một chuỗi bán lẻ đa quốc gia (khách hàng, cửa hàng, sản phẩm, dòng hàng bán) nằm ở hai hệ nguồn độc lập:

- **Cơ sở dữ liệu giao dịch Oracle**: bốn bảng nghiệp vụ trong một schema ứng dụng. Các bảng không khai báo khóa chính, khóa ngoại hay ràng buộc NOT NULL; mỗi bảng có cột thời điểm cập nhật và cờ xóa mềm.
- **File CSV xuất theo ngày**: mỗi thực thể một thư mục, mỗi file mang ngày dữ liệu trong tên file. Cấu trúc nghiệp vụ tương tự Oracle nhưng không có cờ xóa mềm.

Hồ sơ profiling nguồn cho thấy dữ liệu có lỗi chất lượng thực tế (mã bưu chính mất số 0 đầu, mã tỉnh bị hiểu nhầm thành giá trị trống, chữ hoa/thường không thống nhất, ngày khai trương mặc định), giá sản phẩm chỉ có giá hiện hành, và mọi ràng buộc toàn vẹn phải do pipeline đảm nhận.

Hệ thống Data Lakehouse giải quyết bài toán này bằng cách:

1. Thu thập **gia tăng** từ cả hai nguồn về một kho lưu trữ mở, giữ dấu vết nguồn của từng dòng.
2. Làm sạch, chuẩn hóa, kiểm tra chất lượng; **cách ly** dữ liệu lỗi thay vì loại bỏ âm thầm.
3. Lưu **lịch sử thay đổi** của dữ liệu danh mục để tính doanh thu theo đúng giá tại thời điểm bán.
4. Cung cấp **mô hình hình sao** (star schema) cho phân tích và một cổng truy vấn SQL tập trung.
5. Vận hành tự động hằng ngày, có nhật ký chạy, đối soát số liệu và khả năng khôi phục.

### 1.2. Mục tiêu kiến trúc

| Mục tiêu | Cách kiến trúc đáp ứng | Chi tiết |
|---|---|---|
| Nạp gia tăng, không đọc lại dữ liệu cũ | Watermark riêng theo từng nguồn ở từng chặng | §7.2 |
| Chạy lại an toàn (idempotent) | Watermark suy ra từ bảng đích, ghi bằng MERGE, rollback theo snapshot | §7.2, §10.6 |
| Chất lượng dữ liệu có kiểm soát | Luật mức dòng, kiểm tra mức bảng sau ghi, vùng Quarantine, cổng chặn | §8 |
| Truy vết được từng dòng và từng lần chạy | Cột metadata lan truyền qua các tầng, bảng audit | §4.4, §10 |
| Giữ lịch sử dữ liệu danh mục | SCD Type 2 ở Silver | §7.4 |
| Tách lưu trữ, xử lý và truy vấn | Iceberg trên MinIO; Spark ghi; Trino đọc | §2 |
| Mở rộng bằng khai báo | Khung xử lý chung theo tầng, cấu hình bảng dạng khai báo | §12.1 |

### 1.3. Phạm vi

| Trong phạm vi **[Đã triển khai]** | Ngoài phạm vi hoặc **[Chưa triển khai]** |
|---|---|
| Hai nguồn (Oracle, CSV) cho bốn thực thể: customers, stores, products, sales | Thu thập thời gian thực, CDC dựa trên log, phát hiện xóa cứng ở nguồn |
| Các vùng dữ liệu Bronze, Silver, Quarantine, Gold Core (4 dimension + 1 fact + 1 bảng tổng hợp khách hàng), Audit | Năm data mart tổng hợp ở Gold (thiết kế cho giai đoạn 2) |
| Điều phối hằng ngày bằng Airflow, phụ thuộc chéo giữa các pipeline qua Dataset | Cơ chế tự xử lý lại (replay) dữ liệu trong Quarantine |
| Truy vấn qua Trino, khai thác qua Superset SQL Lab | Dashboard (Superset chỉ dùng làm SQL Lab và xuất dữ liệu) |
| Email thông báo kết quả từng lượt chạy pipeline | Che dữ liệu cá nhân (masking), báo cáo định kỳ tự động |
| Môi trường lab một máy chạy Docker Compose | Môi trường production nhiều node, high availability, disaster recovery |

### 1.4. Quy mô dữ liệu tham chiếu

| Nguồn số liệu | Quy mô |
|---|---|
| Profiling Oracle ngày 20/11/2026 | 4 bảng, 80.734 dòng (sales 62.884; customers 15.266; products 2.517; stores 67) |
| File CSV hiện có trong dự án | sales: 20 file theo ngày (04/11–23/11/2026), khoảng 500 nghìn dòng; customers, products, stores: mỗi thực thể một file ngày 23/11/2026 (50.000 / 20.000 / 300 dòng) |
| Nhật ký vận hành ngày 29/11/2026 | silver.sales và gold.fact_sales đạt khoảng 10,5 triệu dòng sau khi mở rộng dữ liệu nguồn; lần nạp đầu Silver sales mất khoảng 33 phút |

### 1.5. Thuật ngữ

| Thuật ngữ | Nghĩa trong hệ thống này |
|---|---|
| Bronze / Silver / Gold | Ba tầng dữ liệu: tiếp nhận có kiểu chuẩn → làm sạch và kiểm tra → mô hình phân tích |
| Quarantine | Vùng cách ly các dòng vi phạm luật chất lượng ở tầng Silver |
| Audit | Vùng chứa nhật ký chạy và kết quả kiểm tra chất lượng |
| Watermark (mốc nạp) | Giá trị lớn nhất của một cột thời gian/ngày đã được nạp; lần sau chỉ đọc dữ liệu mới hơn mốc |
| Natural key / Surrogate key | Mã gốc từ nguồn / khóa đại diện do pipeline sinh ra |
| SCD Type 1 / Type 2 | Ghi đè bản cũ / giữ mọi phiên bản với khoảng hiệu lực |
| Snapshot | Phiên bản của một bảng Iceberg sau mỗi lần commit; dùng cho time travel và rollback |
| Soft delete | Xóa mềm: dòng được đánh dấu xóa nhưng không bị xóa vật lý |
| Dataset (Airflow) | Tín hiệu dữ liệu dùng để kích hoạt pipeline phụ thuộc |
| Control totals / Reconciliation | Đối soát số dòng và tổng các cột giữa hai tầng |

---

## 2. Kiến trúc tổng thể và vai trò các thành phần

### 2.1. Sơ đồ kiến trúc logic

```mermaid
flowchart LR
    subgraph SRC["Nguồn dữ liệu"]
        ORA[("Oracle XE<br/>4 bảng nghiệp vụ")]
        CSV[/"File CSV theo ngày<br/>YYYY-MM-DD.csv"/]
    end

    subgraph CTRL["Điều phối"]
        AF["Apache Airflow<br/>scheduler + webserver"]
        SMTP["SMTP<br/>Mailpit / Gmail"]
    end

    subgraph PROC["Xử lý"]
        DRV["Spark driver<br/>(chạy trong Airflow)"]
        SPK["Spark standalone<br/>master + worker"]
    end

    subgraph STORE["Lưu trữ Lakehouse"]
        REST["Iceberg REST Catalog"]
        PGC[("PostgreSQL<br/>metadata catalog")]
        MINIO[("MinIO · bucket warehouse<br/>Parquet + metadata Iceberg")]
        NS["Namespace: bronze · silver · quarantine · gold · audit"]
    end

    subgraph SERVE["Truy vấn và khai thác"]
        TRINO["Trino"]
        SS["Superset SQL Lab"]
        CEL["Celery worker/beat + Redis<br/>(alert của Superset)"]
    end

    AF -->|"spark-submit theo task"| DRV
    DRV --> SPK
    ORA -->|"JDBC"| DRV
    CSV -->|"đọc file cục bộ"| SPK
    DRV -->|"commit bảng"| REST
    SPK -->|"ghi file"| MINIO
    REST --- PGC
    REST --- MINIO
    MINIO --- NS
    TRINO -->|"metadata"| REST
    TRINO -->|"đọc file"| MINIO
    SS -->|"SQL"| TRINO
    CEL -->|"SQL điều kiện"| TRINO
    AF -->|"email kết quả DAG"| SMTP
    CEL -->|"email alert"| SMTP
```

### 2.2. Vai trò và trách nhiệm các thành phần

| Thành phần | Công nghệ | Vai trò | Trách nhiệm trong hệ thống |
|---|---|---|---|
| Hệ nguồn giao dịch | Oracle Database XE 21c | Nguồn OLTP | Cung cấp bốn bảng nghiệp vụ cho Spark qua JDBC; Trino cũng có catalog đọc trực tiếp hệ nguồn |
| Nguồn file | CSV trên filesystem của máy chủ, mount chỉ-đọc | Nguồn batch theo ngày | Mỗi thực thể một thư mục, mỗi ngày một file; ngày trong tên file là mốc nạp |
| Object storage | MinIO (tương thích S3) | Lớp lưu trữ vật lý | Bucket `warehouse` chứa data file Parquet và metadata Iceberg của mọi bảng |
| Table format | Apache Iceberg (format v2) | Quản lý bảng | Commit nguyên tử, snapshot, MERGE, partition transform, time travel và rollback |
| Catalog | Iceberg REST Catalog, lưu trạng thái trong PostgreSQL | Danh mục bảng dùng chung | Spark (tên catalog `lakehouse`) và Trino (tên catalog `iceberg`) nhìn cùng một tập bảng; catalog cấp vị trí lưu bảng |
| Compute | Apache Spark 3.5 standalone | Xử lý batch | Ingest, biến đổi, kiểm tra chất lượng, ghi bảng; driver chạy trong container Airflow |
| Orchestration | Apache Airflow 2.9 (LocalExecutor) | Điều phối | Lịch chạy, chuỗi phụ thuộc, retry, timeout, giới hạn đồng thời, kích hoạt qua Dataset, email kết quả |
| Query engine | Trino | Truy vấn SQL tương tác | Đọc bảng Iceberg cho người dùng và Superset; catalog Oracle cho truy vấn liên nguồn |
| Data access | Apache Superset 3.1 | Cổng truy vấn tập trung | SQL Lab, lưu truy vấn, xuất CSV, phân quyền theo vai trò, alert theo điều kiện SQL; không dựng dashboard |
| Hạ tầng alert | Redis + Celery worker/beat | Chạy tác vụ nền của Superset | Lập lịch và thực thi alert/report, gửi email |
| Metadata DB | PostgreSQL 16 | Lưu metadata dịch vụ | Ba cơ sở dữ liệu tách biệt với ba người dùng riêng: Airflow, Superset, Iceberg catalog |
| SMTP | Mailpit (mặc định) hoặc Gmail SMTP | Kênh thông báo | Nhận email kết quả DAG và email alert |

### 2.3. Nguyên tắc kiến trúc

1. **Tách lưu trữ, xử lý và truy vấn.** Dữ liệu nằm ở định dạng mở (Iceberg trên MinIO); Spark là engine ghi duy nhất, Trino là engine đọc tương tác. Không engine nào sở hữu dữ liệu.
2. **Một catalog cho mọi engine.** Spark và Trino dùng chung Iceberg REST Catalog nên metadata bảng không bị lệch giữa phía ghi và phía đọc.
3. **Phân vùng dữ liệu theo mục đích.** Năm namespace tách biệt: `bronze`, `silver`, `quarantine`, `gold`, `audit`.
4. **Khai báo thay vì lập trình.** Ánh xạ nguồn, khóa, loại SCD, cột watermark, quy tắc đối soát được khai báo trong cấu hình theo tầng; cấu trúc bảng định nghĩa bằng DDL tách khỏi logic. Mỗi bảng chỉ cần viết phần biến đổi đặc thù; các bước chung (tạo bảng, đọc gia tăng, kiểm tra, ghi, rollback, ghi nhật ký) do khung xử lý theo tầng đảm nhận.
5. **Trạng thái nằm trong dữ liệu.** Watermark được tính từ chính bảng đích, không lưu ở kho trạng thái riêng (§7.2).
6. **Ghi theo giao dịch, kiểm tra sau ghi, rollback khi sai.** Mỗi lần ghi là một commit Iceberg; kiểm tra chất lượng thất bại thì bảng được trả về snapshot trước khi chạy (§8.4).
7. **Pipeline theo thực thể.** Mỗi thực thể chạy trọn chuỗi Bronze → Silver → Gold trong một pipeline; phụ thuộc giữa thực thể được biểu diễn bằng tín hiệu dữ liệu (§9).

---

## 3. Kiến trúc hạ tầng và triển khai

### 3.1. Mô hình triển khai

Toàn bộ hệ thống chạy bằng Docker Compose trên một máy (Windows, Docker Desktop với backend WSL2), gồm 16 service trên một mạng bridge chung. Các service gọi nhau bằng tên service qua DNS nội bộ của Docker. Yêu cầu tối thiểu khoảng 8 GB RAM trống.

```mermaid
flowchart TB
    subgraph HOST["Máy chủ Docker · mạng lakehouse_net"]
        subgraph D1["Dữ liệu và metadata"]
            ORA["oracle-db<br/>:1521"]
            MINIO["minio<br/>:9000 API · :9001 console"]
            PG["postgres<br/>:5432"]
            REST["iceberg-rest<br/>:8181"]
        end
        subgraph D2["Xử lý"]
            SM["spark-master<br/>:7077 · UI :8080"]
            SW["spark-worker<br/>2 core · 2 GB · UI :8081"]
        end
        subgraph D3["Điều phối"]
            AI["airflow-init (chạy 1 lần)"]
            AW["airflow-webserver<br/>:8083"]
            AS["airflow-scheduler<br/>+ Spark driver"]
        end
        subgraph D4["Truy vấn và khai thác"]
            TR["trino<br/>:8082"]
            SI["superset-init (chạy 1 lần)"]
            SU["superset<br/>:8088"]
            SWK["superset-worker"]
            SB["superset-beat"]
            RD["redis"]
            MP["mailpit<br/>UI 127.0.0.1:8025"]
        end
    end

    V1[("oracle_data")] --- ORA
    V2[("minio_data")] --- MINIO
    V3[("postgres_data")] --- PG
    V4[("superset_home")] --- SU
    B1[/"Thư mục CSV của host<br/>mount chỉ-đọc"/] --- AS
    B1 --- SW
    B2[/"Log Airflow ra host"/] --- AS
```

### 3.2. Danh mục dịch vụ

| Service | Image | Kiểu | Vai trò và cấu hình đáng chú ý |
|---|---|---|---|
| oracle-db | Oracle XE 21c (slim) | Dài hạn | Hệ nguồn; dữ liệu trong volume riêng; bảng nguồn không tự tạo khi khởi động |
| minio | MinIO bản đóng gói Bitnami | Dài hạn | Tự tạo bucket `warehouse` khi khởi động; bật console |
| postgres | PostgreSQL 16 | Dài hạn | Script khởi tạo tạo ba database và ba người dùng riêng |
| iceberg-rest | Iceberg REST Catalog 1.6 | Dài hạn | Backend JDBC tới PostgreSQL; warehouse `s3://warehouse/`; truy cập S3 kiểu path-style |
| spark-master | Spark 3.5.5 + Python 3.12 (image tự build) | Dài hạn | Master của cụm standalone |
| spark-worker | Như trên | Dài hạn | 2 core, 2 GB; tự dọn thư mục ứng dụng cũ hơn 1 ngày; mount thư mục CSV chỉ-đọc |
| trino | Trino 455 | Dài hạn | Một node vừa là coordinator vừa là worker; heap 1,5 GB; giới hạn bộ nhớ truy vấn 1 GB (900 MB/node) |
| airflow-init | Airflow 2.9.3 + JDK 17 + PySpark (image tự build) | Chạy một lần | Migrate metadata DB, tạo pool `spark` 1 slot, tạo tài khoản admin |
| airflow-webserver | Như trên | Dài hạn | Giao diện quản trị; 2 worker web |
| airflow-scheduler | Như trên | Dài hạn | Lập lịch và chạy task (LocalExecutor); nơi chạy Spark driver |
| superset-init | Superset 3.1 + driver Trino (image tự build) | Chạy một lần | Migrate metadata DB, tạo admin, khởi tạo vai trò mặc định |
| superset | Như trên | Dài hạn | Giao diện SQL Lab |
| superset-worker / superset-beat | Như trên | Dài hạn | Celery worker và bộ lập lịch cho alert/report |
| redis | Redis 7.4 | Dài hạn | Broker và result backend cho Celery |
| mailpit | Mailpit | Dài hạn | SMTP thử nghiệm; giao diện web chỉ mở trên localhost |

### 3.3. Thứ tự khởi động và kiểm tra sức khỏe

```mermaid
flowchart LR
    PG["postgres<br/>(pg_isready)"] --> AI["airflow-init"]
    AI -->|"hoàn tất thành công"| AW["airflow-webserver<br/>(HTTP /health)"]
    AI -->|"hoàn tất thành công"| AS["airflow-scheduler"]
    PG --> REST["iceberg-rest<br/>(GET /v1/config)"]
    MINIO["minio<br/>(mc ready)"] --> REST
    REST -->|"healthy"| AS
    REST -->|"healthy"| TR["trino"]
    PG --> SI["superset-init"] --> SU["superset"]
    SU -->|"healthy"| SWK["superset-worker"]
    RD["redis (ping)"] --> SWK
    SWK --> SB["superset-beat"]
    SM["spark-master"] --> SW["spark-worker"]
```

Scheduler và Trino chỉ khởi động khi catalog đã trả lời được, để job Spark và truy vấn không thất bại do catalog chưa sẵn sàng. Scheduler không chờ Oracle hay cụm Spark; lỗi kết nối tới hai thành phần này xuất hiện ở mức task và được xử lý bằng retry (§9.5).

### 3.4. Mô hình thực thi Spark

- Mỗi task Airflow gọi `spark-submit` ở **client deploy mode**: Spark driver là một tiến trình con trong container scheduler (do LocalExecutor chạy task ngay trong scheduler), executor chạy trên spark-worker.
- Hệ quả thiết kế: image Airflow phải có JVM 17 và PySpark cùng phiên bản với cụm; Python của driver và executor phải cùng phiên bản minor (3.12), nên image Spark được build thêm Python 3.12.
- Cấu hình phía client (Iceberg extension, catalog REST, S3FileIO, thư viện Oracle JDBC) được nạp từ tệp cấu hình mặc định của Spark mount vào container Airflow; executor nhận cấu hình từ driver.
- Thư viện Iceberg runtime, Iceberg AWS bundle và Oracle JDBC được tải từ Maven ở lần chạy đầu rồi lưu trong volume cache, nên lần đầu cần truy cập Internet.
- File CSV được đọc từ đường dẫn cục bộ: driver liệt kê và lọc file, executor đọc nội dung. Vì vậy thư mục CSV được mount cùng đường dẫn vào cả container Airflow và spark-worker. Nguồn CSV vì thế gắn với filesystem của máy chủ, không phải object storage.
- Pool `spark` có 1 slot: mọi job Spark của mọi pipeline chạy tuần tự vì worker chỉ có 2 core và 2 GB.

### 3.5. Lưu trữ bền vững

| Volume | Nội dung | Hệ quả khi mất |
|---|---|---|
| minio_data | Toàn bộ data file và metadata của các bảng Lakehouse | Mất dữ liệu Lakehouse |
| postgres_data | Metadata Airflow, Superset và **danh mục bảng Iceberg** | Mất lịch sử chạy, cấu hình Superset, và catalog không còn biết bảng nào tồn tại dù file vẫn nằm trên MinIO |
| oracle_data | Dữ liệu hệ nguồn mẫu | Mất dữ liệu nguồn |
| superset_home | Dữ liệu runtime của Superset | Mất cache và tài nguyên runtime |

Danh mục bảng (PostgreSQL) và dữ liệu bảng (MinIO) nằm ở hai volume khác nhau, nên mọi phương án sao lưu phải chụp cả hai một cách nhất quán. Hệ thống chưa có cơ chế sao lưu tự động cho các volume này (§10.6).

### 3.6. Quản lý cấu hình và bí mật

- Mọi mật khẩu và secret key tập trung trong một tệp biến môi trường nằm ngoài Git; Docker Compose truyền vào container. Phiên bản image, cổng và tên database ghi trực tiếp trong cấu hình Compose.
- Thông tin truy cập MinIO được cấp dưới dạng biến môi trường chuẩn của AWS SDK cho Spark driver, Spark worker (executor kế thừa), Iceberg REST và Trino. Tệp cấu hình Spark và catalog Trino không chứa mật khẩu; Trino đọc qua cơ chế thay thế biến môi trường.
- Chuỗi kết nối metadata DB của Airflow được sinh lúc chạy, có mã hóa URL cho mật khẩu, nên mật khẩu được phép chứa ký tự đặc biệt. Superset không có cơ chế tương đương nên mật khẩu metadata DB của Superset không được chứa ký tự dành riêng của URL.
- Mật khẩu ứng dụng Gmail (khi dùng Gmail SMTP) lưu trong Airflow Connection, được mã hóa bằng Fernet key; Fernet key phải được đặt trước khi lưu thông tin SMTP.
- Phiên bản thành phần được ghim (image tag, gói Python, tọa độ Maven) để môi trường tái lập được.

### 3.7. Quyết định tinh chỉnh hạ tầng có căn cứ vận hành

Các cấu hình dưới đây được đưa ra sau sự cố thực tế ghi trong nhật ký vận hành (27–29/11/2026):

| Quyết định | Căn cứ |
|---|---|
| Tắt vectorized reader của Iceberg (cả môi trường chạy lẫn môi trường test) | Iceberg 1.6.1 làm hỏng dữ liệu cột chuỗi và crash JVM khi đọc bảng lớn; tái hiện trên cả Java 11 và Java 17 |
| Bộ nhớ executor 2 GB | Executor hết heap khi MERGE ghi Parquet với các cột hash 64 ký tự gần như duy nhất |
| Dùng S3FileIO của Iceberg, bỏ thư viện s3a | Bộ thư viện mỗi executor giảm từ khoảng 430 MB xuống 78 MB; thư mục làm việc của worker từng phình 13 GB |
| Worker tự dọn thư mục ứng dụng sau 1 ngày; cache thư viện trong volume | Tránh phình ổ đĩa và tải lại thư viện mỗi lần tạo lại container |
| Giảm heap Trino, giới hạn bộ nhớ truy vấn, giảm số worker web Airflow | Máy thiếu RAM dẫn đến task Airflow bị đánh dấu zombie |
| Timeout task 3 giờ, timeout lượt chạy DAG 4 giờ | Lần nạp đầu khoảng 10 triệu dòng sales ở Silver mất 35–60 phút |
| Healthcheck cho catalog; scheduler và Trino chờ catalog | Tránh job khởi chạy khi catalog chưa sẵn sàng |

---

## 4. Kiến trúc luồng dữ liệu từ nguồn đến tầng khai thác

### 4.1. Sơ đồ luồng dữ liệu

```mermaid
flowchart LR
    subgraph S["Nguồn"]
        O[("Oracle<br/>CUSTOMERS · STORES<br/>PRODUCTS · SALES")]
        F[/"CSV<br/>customers · stores<br/>products · sales"/]
    end

    subgraph B["Bronze · append"]
        BC["bronze.customers"]
        BS["bronze.stores"]
        BP["bronze.products"]
        BSA["bronze.sales"]
    end

    subgraph SV["Silver · MERGE"]
        SC["silver.customers<br/>SCD2"]
        SS["silver.stores<br/>SCD2"]
        SP["silver.products<br/>SCD2"]
        SSA["silver.sales<br/>SCD1"]
    end

    Q["quarantine.silver_rejects<br/>append"]

    subgraph G["Gold · MERGE"]
        DD["dim_date"]
        DP["dim_products"]
        DS["dim_stores"]
        FS["fact_sales"]
        DC["dim_customers"]
        AG["agg_customer_segment"]
    end

    A["audit.etl_run_log<br/>audit.dq_check_results"]
    T["Trino"] --> U["Superset SQL Lab"]

    O -->|"JDBC, updated_at > mốc"| B
    F -->|"ngày file > mốc"| B
    BC --> SC
    BS --> SS
    BP --> SP
    BSA --> SSA
    SC -.->|"tra khóa ngoại"| SSA
    SS -.->|"tra khóa ngoại"| SSA
    SP -.->|"tra khóa ngoại"| SSA
    BC & BS & BP & BSA -->|"dòng vi phạm luật<br/>(phát hiện khi xử lý Silver)"| Q
    SP --> DP
    SS --> DS
    SSA & SS --> DD
    SSA & SP --> FS
    SC --> DC
    SC & FS --> AG
    B & SV & G -.->|"nhật ký, kết quả DQ"| A
    G & SV & Q & A --> T
```

### 4.2. Diễn tiến một chu kỳ xử lý

1. Ba pipeline dữ liệu danh mục (customers, stores, products) chạy theo lịch hằng ngày. Mỗi pipeline nạp Bronze từ Oracle, rồi từ CSV, xử lý Silver, xây dimension Gold tương ứng (nếu có) và phát tín hiệu hoàn thành.
2. Khi đủ ba tín hiệu, pipeline sales chạy: nạp Bronze từ hai nguồn, xử lý Silver (tra khóa ngoại trên Silver của ba thực thể danh mục), rồi lần lượt xây `dim_date`, `fact_sales`, `agg_customer_segment`.
3. Mọi job ghi nhật ký chạy; job Silver và Gold ghi thêm kết quả kiểm tra chất lượng.
4. Người dùng truy vấn Gold, Silver, Quarantine và Audit qua Superset SQL Lab; Superset chuyển câu SQL xuống Trino, Trino lấy metadata từ catalog và đọc file trên MinIO.

Chi tiết điều phối nằm ở §9.

### 4.3. Hợp đồng dữ liệu giữa các chặng

| Chặng | Đầu vào | Chọn dữ liệu mới | Phép ghi | Đầu ra |
|---|---|---|---|---|
| Nguồn → Bronze | Bảng Oracle; file CSV | Oracle: thời điểm cập nhật > mốc; CSV: ngày trong tên file > mốc | Append; lần nạp đầu của một nguồn thì ghi đè phần dữ liệu của chính nguồn đó | Bốn bảng Bronze |
| Bronze → Silver | Bảng Bronze tương ứng; Silver danh mục (với sales) | Thời điểm nạp Bronze > mốc của từng nguồn | MERGE (SCD2 hoặc SCD1); dòng lỗi append vào Quarantine | Bốn bảng Silver; Quarantine |
| Silver → Gold (dimension) | Phiên bản hiện hành của Silver | Tính lại toàn bộ, chỉ giữ dòng khác bảng đích | MERGE (upsert) | Bốn dimension |
| Silver → Gold (fact) | silver.sales; lịch sử giá silver.products | Thời điểm ghi Silver > mốc của fact | MERGE; lần ghi đầu append | fact_sales |

### 4.4. Metadata truy vết lan truyền qua các tầng

| Cột metadata | Sinh ra ở | Ý nghĩa | Có mặt ở |
|---|---|---|---|
| `_source_system` | Bronze | Hệ nguồn của dòng: oracle hoặc csv | Bronze, Silver, Quarantine, Gold |
| `_batch_code` | Bronze | Mã lượt chạy DAG đã nạp dòng (Airflow run_id) | Bronze, Silver, Quarantine |
| `_batch_id` | Bronze | UUID của job đã nạp dòng | Bronze, Silver, Quarantine |
| `_ingested_at` | Bronze | Thời điểm dòng được ghi vào Bronze; là watermark của chặng Bronze → Silver | Bronze, Silver, Quarantine |
| `_source_file`, `_file_date` | Bronze (chỉ CSV) | Tên file và ngày dữ liệu của file | `_source_file` tới Silver, Quarantine |
| `_silver_updated_at` | Silver | Thời điểm dòng được MERGE vào Silver; là watermark của fact | Silver, gold.fact_sales |
| `valid_from`, `valid_to`, `is_current` | Silver (SCD2) | Khoảng hiệu lực của phiên bản | Silver danh mục |
| `_gold_loaded_at` | Gold | Lần gần nhất dòng được thêm hoặc thay đổi ở Gold | Gold |
| `_quarantined_at`, `_raw_payload`, `_error_code` | Quarantine | Thời điểm cách ly, bản gốc, mã luật vi phạm | Quarantine |

Dòng Silver mang mã lượt chạy của lần **nạp Bronze** (không phải của lần xử lý Silver). Gold không mang cột batch; truy vết Gold dựa vào `_silver_updated_at` và nhật ký chạy.

---

## 5. Thiết kế chi tiết Bronze, Silver, Quarantine và Gold

### 5.1. Tầng Bronze

| Khía cạnh | Thiết kế |
|---|---|
| **Mục đích** | Vùng tiếp nhận dữ liệu nguồn với kiểu dữ liệu chuẩn, giữ mọi lần nạp, làm điểm phát lại cho Silver |
| **Đầu vào** | Bốn bảng Oracle; bốn thư mục CSV |
| **Lưu trữ** | Bốn bảng Iceberg, **mỗi thực thể một bảng chứa cả hai nguồn**, phân biệt bằng `_source_system`; phân vùng theo ngày nạp (`days(_ingested_at)`) |
| **Đầu ra** | bronze.customers, bronze.stores, bronze.products, bronze.sales; một dòng nhật ký cho mỗi (bảng, nguồn, lần chạy) |

**Phương thức xử lý** cho mỗi cặp (thực thể, nguồn):

1. Tạo bảng theo DDL nếu chưa có; kiểm tra mọi cột đích được khai báo trong cấu hình ánh xạ đều tồn tại trong DDL, sai thì dừng ngay.
2. Xác định mốc nạp của chính nguồn này trong bảng (§7.2).
3. Đọc phần mới của nguồn (§7.1).
4. Chuẩn hóa về schema Bronze: ánh xạ cột nguồn sang cột đích đúng thứ tự và kiểu theo DDL; điền hằng số cho cột nguồn không có (CSV không có cờ xóa mềm nên nhận `false`); cột đích không có nguồn để NULL kèm cảnh báo; cột nguồn không được ánh xạ bị bỏ qua kèm cảnh báo.
5. Trong cùng một lượt quét: đếm số dòng, tính mốc mới và đếm số giá trị không ép được kiểu.
6. Gắn cột metadata (§4.4) và ghi bảng.

**Quy tắc quan trọng:**

- **Append-only.** Bronze giữ mọi phiên bản nhận được, không khử trùng lặp, không áp luật nghiệp vụ.
- **Lần nạp đầu của một nguồn ghi đè phần dữ liệu của chính nguồn đó** và không đụng dữ liệu của nguồn còn lại. Nhờ vậy nạp lại từ đầu một nguồn (sau khi xóa) là idempotent.
- **Hai nguồn ghi tuần tự** vào cùng một bảng (Oracle trước, CSV sau) vì dùng chung bảng đích; giới hạn đồng thời ở §9.5 cũng bảo đảm không có hai job ghi cùng lúc.
- **Báo trạng thái "không có dữ liệu mới"** cho Airflow để task được đánh dấu bỏ qua (§9.4).
- **[Rủi ro]** Bronze lưu dữ liệu **đã ép kiểu**, không phải bản sao nguyên gốc của nguồn. Giá trị không ép được kiểu (ví dụ số lượng dạng chữ) trở thành NULL; số lượng lỗi chỉ được ghi vào log cảnh báo, không vào bảng audit hay Quarantine, nên giá trị gốc bị mất.

### 5.2. Tầng Silver

| Khía cạnh | Thiết kế |
|---|---|
| **Mục đích** | Dữ liệu đã làm sạch, chuẩn hóa, có khóa đại diện, đã kiểm tra chất lượng; là nguồn dữ liệu chuẩn cho Gold |
| **Đầu vào** | Phần mới của bảng Bronze theo mốc từng nguồn; với sales, thêm phiên bản hiện hành của ba bảng Silver danh mục để tra khóa ngoại |
| **Lưu trữ** | Ba bảng danh mục (customers, stores, products) dạng SCD2, không phân vùng; một bảng giao dịch (sales) dạng SCD1, phân vùng theo tháng ngày đặt hàng (`months(order_date)`) |
| **Đầu ra** | silver.customers, silver.stores, silver.products, silver.sales; dòng lỗi sang Quarantine; nhật ký chạy và kết quả DQ |

**Phương thức xử lý** cho mỗi bảng:

1. Tạo bảng Silver và bảng Quarantine nếu chưa có; kiểm tra các cột được cấu hình (khóa, watermark, cột sắp xếp khử trùng, cột theo dõi SCD2) có trong bảng.
2. Đọc phần mới của Bronze theo mốc từng nguồn (§7.2); đóng gói khóa tự nhiên và **toàn bộ dòng Bronze dạng JSON** để dùng khi dòng bị cách ly.
3. Biến đổi đặc thù thực thể: chuẩn hóa giá trị, sinh khóa đại diện, tính thuộc tính dẫn xuất (§6.2, §6.5).
4. Áp luật chất lượng mức dòng, tách dòng hợp lệ và dòng lỗi (§8.2).
5. Khử trùng lặp dòng hợp lệ (§7.3).
6. Ghi dòng hợp lệ vào Silver bằng MERGE theo SCD2 hoặc SCD1 (§7.4).
7. Kiểm tra mức bảng trên các khóa vừa ghi; thất bại thì rollback (§8.3, §8.4).
8. Ghi dòng lỗi vào Quarantine (§5.3).

**Quy tắc quan trọng:**

- Silver chỉ có **bảng danh mục** và **bảng giao dịch**; khái niệm dimension/fact chỉ xuất hiện ở Gold.
- Bảng danh mục được xử lý trước bảng giao dịch. Khi một lần chạy xử lý nhiều bảng, bảng phụ thuộc bị bỏ qua nếu bảng tiền đề lỗi, để tránh cách ly nhầm đơn hàng chỉ vì không tìm thấy khách hàng.
- Xóa mềm được giữ như một thuộc tính (`is_deleted`), không xóa vật lý. Với bảng SCD2, xóa và khôi phục đều tạo phiên bản mới.
- Job luôn ghi nhật ký chạy và kết quả DQ ở cuối, kể cả khi có bảng lỗi.

### 5.3. Vùng Quarantine

| Khía cạnh | Thiết kế |
|---|---|
| **Mục đích** | Cách ly các dòng vi phạm luật chất lượng mức dòng ở Silver, giữ nguyên bản gốc để điều tra |
| **Đầu vào** | Dòng lỗi từ bước tách luật của từng bảng Silver |
| **Lưu trữ** | **Một bảng dùng chung** cho mọi bảng Silver, phân biệt bằng cột tên bảng Silver đích; phân vùng theo ngày cách ly; append-only |
| **Đầu ra** | quarantine.silver_rejects |

Mỗi dòng cách ly chứa: định danh SHA-256 tính từ bảng nguồn và bản gốc; bảng Bronze nguồn; hệ nguồn và file nguồn; khóa tự nhiên; **danh sách mọi mã luật vi phạm** (một dòng có thể vi phạm nhiều luật) cùng mô tả chi tiết; bản gốc dạng JSON (giữ cả trường NULL); trạng thái xử lý lại; metadata nạp của dòng; thời điểm cách ly.

**Quy tắc quan trọng:**

- **Ghi sau cùng**, chỉ khi Silver đã ghi và vượt kiểm tra. Lý do: dòng lỗi cũng làm tiến watermark của Silver (§7.2); nếu ghi Quarantine trước mà Silver thất bại thì lần chạy lại sẽ bỏ qua cả những dòng hợp lệ chưa vào Silver.
- Dòng lỗi được tính vào watermark nên **không bị đọc lại** ở lần chạy sau.
- **[Chưa triển khai]** Không có cơ chế xử lý lại. Trạng thái xử lý lại luôn là `PENDING`. Hệ quả quan trọng: dòng bán hàng bị cách ly vì khóa ngoại chưa tồn tại (dữ liệu danh mục đến muộn) sẽ không tự quay lại Silver.

### 5.4. Tầng Gold

| Khía cạnh | Thiết kế |
|---|---|
| **Mục đích** | Mô hình hình sao phục vụ phân tích (Gold Core): 1 fact, 4 dimension và 1 bảng tổng hợp khách hàng; thước đo và phân khúc tính sẵn |
| **Đầu vào** | Phiên bản hiện hành của Silver danh mục; silver.sales; toàn bộ lịch sử giá của silver.products; gold.fact_sales (cho agg_customer_segment) |
| **Lưu trữ** | Iceberg format v2, MERGE/UPDATE/DELETE ở chế độ **copy-on-write** (tối ưu cho phía đọc là Trino); fact phân vùng theo tháng ngày đặt hàng; dimension không phân vùng |
| **Đầu ra** | gold.dim_date, gold.dim_products, gold.dim_stores, gold.dim_customers, gold.fact_sales, gold.agg_customer_segment |

**Phương thức xử lý** — hai chế độ ghi, cả hai đều MERGE theo khóa chính và không ghi đè cả bảng:

| Chế độ | Áp dụng | Cách hoạt động |
|---|---|---|
| upsert | Dimension | Tính lại toàn bộ từ Silver, ép kiểu theo bảng đích, so sánh toàn dòng với bảng đích (trừ thời điểm nạp Gold, NULL so như bằng nhau); chỉ MERGE dòng mới hoặc khác. Không có thay đổi thì bảng ở trạng thái SKIPPED nhưng vẫn chạy đối soát |
| merge | Fact | Chỉ đọc phần Silver mới theo watermark (§7.2); MERGE theo khóa, chỉ cập nhật khi bản Silver mới hơn bản đang có; giữ nguyên giá đã chụp (§6.5) |

Bảng đích còn rỗng thì dữ liệu được append trực tiếp, không qua MERGE. Sau khi ghi là bước kiểm tra trùng khóa và đối soát với Silver; thất bại thì rollback (§8.3, §8.4).

**Quy tắc quan trọng:**

- Dimension ở Gold là **SCD1** (chỉ phiên bản hiện hành); lịch sử nằm ở Silver.
- Dimension giữ cả bản ghi đã xóa mềm để không làm gãy quan hệ từ fact; fact giữ cờ xóa mềm, các phép tổng hợp tự lọc khi cần.
- Mọi dimension chỉ đọc Silver nên chạy trước fact. Phân khúc khách hàng tính trên doanh thu của fact, nên được tách ra bảng `agg_customer_segment` chạy sau fact (thay vì đặt trong `dim_customers`).
- Ghi đè phân vùng (partition overwrite) không dùng ở Gold Core; chỉ dành cho data mart ở giai đoạn sau **[Chưa triển khai]**.

### 5.5. So sánh các tầng

| Tiêu chí | Bronze | Silver | Quarantine | Gold |
|---|---|---|---|---|
| Vai trò | Tiếp nhận có kiểu chuẩn | Làm sạch, chuẩn hóa, kiểm tra | Cách ly dòng lỗi | Mô hình phân tích |
| Chế độ ghi | Append (ghi đè theo nguồn ở lần đầu) | MERGE | Append | MERGE |
| Lịch sử | Mọi lần nạp | SCD2 (danh mục), SCD1 (giao dịch) | Mọi lần cách ly | SCD1 |
| Khóa | Natural key gốc | Surrogate key + natural key | Định danh hash của bản gốc | Kế thừa Silver + khóa ngày |
| Phân vùng | Ngày nạp | Tháng ngày đặt hàng (sales) | Ngày cách ly | Tháng ngày đặt hàng (fact) |
| Kiểm tra chất lượng | Chỉ log lỗi ép kiểu | Luật mức dòng + mức bảng | — | Trùng khóa + đối soát |
| Rollback tự động khi kiểm tra thất bại | Không áp dụng | Có | Không cần (ghi sau cùng) | Có |

---

## 6. Mô hình dữ liệu và quan hệ giữa các thực thể

### 6.1. Mô hình nguồn

Nguồn gồm một bảng giao dịch và ba bảng danh mục, quan hệ N–1 từ giao dịch sang danh mục, **không khai báo khóa ngoại**:

| Thực thể nguồn | Grain | Khóa logic | Ghi chú |
|---|---|---|---|
| SALES | Một dòng hàng trong một đơn | (order_number, line_item) | Không có giá; doanh thu tính từ giá sản phẩm |
| CUSTOMERS | Một khách hàng | customer_key | Chứa dữ liệu cá nhân |
| STORES | Một cửa hàng | store_key | store_key = 0 là cửa hàng ảo đại diện kênh Online |
| PRODUCTS | Một SKU | product_key | Phân cấp ngành hàng đã phẳng hóa; chỉ có giá hiện hành |

### 6.2. Chiến lược định danh qua các tầng

| Tầng | Khóa | Quy tắc |
|---|---|---|
| Bronze | Natural key gốc | Không sinh khóa mới |
| Silver | Surrogate key **xác định (deterministic)** | SHA-256 của (hệ nguồn, natural key). Dòng bán: SHA-256 của (hệ nguồn, số đơn, số dòng); đơn hàng: SHA-256 của (hệ nguồn, số đơn). Natural key được giữ dưới dạng mã (`*_code`). Riêng cửa hàng Online dùng **một khóa chung cho mọi nguồn** |
| Gold | Kế thừa Silver | Thêm khóa ngày dạng số YYYYMMDD |

Lý do chọn khóa băm xác định: cùng dữ liệu luôn cho cùng khóa nên nạp lại, chạy lại không sinh khóa mới; không cần bảng tra khóa hay sequence; Silver sales tra khóa ngoại bằng chính công thức sinh khóa của bảng danh mục.

**Hệ quả mô hình:** hệ nguồn là một thành phần của khóa, nên **hai nguồn được coi là hai tập thực thể riêng**. Cùng một mã khách hàng ở Oracle và ở CSV là hai khách hàng khác nhau; dòng bán từ CSV chỉ tham chiếu được danh mục từ CSV; phân khúc khách hàng tính riêng trong từng nguồn. Hệ thống không hợp nhất (conform) thực thể giữa hai nguồn, trừ cửa hàng Online.

### 6.3. Mô hình Silver

| Bảng | Loại | Grain | Khóa | Lịch sử | Quan hệ |
|---|---|---|---|---|---|
| silver.customers | Danh mục | Một phiên bản của một khách hàng | (customer_id, valid_from) | SCD2 | — |
| silver.stores | Danh mục | Một phiên bản của một cửa hàng | (store_id, valid_from) | SCD2 | — |
| silver.products | Danh mục | Một phiên bản của một SKU | (product_id, valid_from) | SCD2 | — |
| silver.sales | Giao dịch | Một dòng hàng | sales_line_id | SCD1 | N–1 tới phiên bản **hiện hành** của ba bảng danh mục, được kiểm tra bằng luật toàn vẹn tham chiếu (§8.2) |

### 6.4. Mô hình Gold (star schema)

```mermaid
erDiagram
    DIM_CUSTOMERS ||--o{ FACT_SALES : "customer_id"
    DIM_CUSTOMERS ||--|| AGG_CUSTOMER_SEGMENT : "customer_id"
    DIM_PRODUCTS ||--o{ FACT_SALES : "product_id"
    DIM_STORES ||--o{ FACT_SALES : "store_id"
    DIM_DATE ||--o{ FACT_SALES : "order_date_key"
    DIM_DATE |o--o{ FACT_SALES : "delivery_date_key"

    FACT_SALES {
        string sales_line_id PK
        string order_id "degenerate dimension"
        int order_date_key FK
        int delivery_date_key FK
        string customer_id FK
        string store_id FK
        string product_id FK
        string sales_channel
        string delivery_status
        int quantity
        decimal unit_price_usd "giá chụp"
        decimal unit_cost_usd "giá chụp"
        decimal gross_revenue_usd
        decimal total_cost_usd
        decimal gross_profit_usd
        boolean is_deleted
    }
    DIM_CUSTOMERS {
        string customer_id PK
        int customer_code
        string country
        int age
        string age_group
        boolean is_deleted
    }
    AGG_CUSTOMER_SEGMENT {
        string customer_id PK
        int total_orders
        decimal lifetime_revenue_usd
        date first_order_date
        date last_order_date
        string customer_segment
    }
    DIM_PRODUCTS {
        string product_id PK
        int product_code
        string category
        string subcategory
        decimal unit_price_usd
        string price_tier
        boolean is_deleted
    }
    DIM_STORES {
        string store_id PK
        int store_code
        string store_type
        boolean is_online
        string store_size_tier
        boolean is_default_open_date
        boolean is_deleted
    }
    DIM_DATE {
        int date_key PK
        date full_date
        string year_quarter
        string year_month
        boolean is_weekend
    }
```

| Bảng | Grain | Khóa chính | Nội dung chính |
|---|---|---|---|
| fact_sales | Một dòng hàng trong một đơn | sales_line_id | Khóa đơn hàng, khóa ngày đặt và ngày giao hiệu lực, khóa tới ba dimension, kênh bán, trạng thái giao, số lượng, giá bán và giá vốn đã chụp, doanh thu gộp, giá vốn, lợi nhuận gộp, số ngày giao, cờ xóa mềm, hệ nguồn |
| dim_customers | Một khách hàng | customer_id | Thông tin nhân khẩu học, tuổi và nhóm tuổi |
| agg_customer_segment | Một khách hàng (gồm khách chưa mua) | customer_id | Số đơn, doanh thu trọn đời, ngày mua đầu và gần nhất, phân khúc khách hàng; join 1-1 với dim_customers |
| dim_products | Một SKU | product_id | Thương hiệu, màu, giá hiện hành, lợi nhuận đơn vị, biên lợi nhuận, phân khúc giá, phân cấp ngành hàng; gồm cả SKU chưa bán |
| dim_stores | Một cửa hàng (gồm Online) | store_id | Loại cửa hàng, cờ Online, diện tích và hạng diện tích, ngày khai trương, tuổi cửa hàng, cờ ngày khai trương mặc định |
| dim_date | Một ngày | date_key | Năm, quý, tháng, tuần, ngày trong tuần, cờ cuối tuần, đầu tháng, cuối tháng |

`dim_date` là lịch liên tục từ ngày 1/1 của năm nhỏ nhất (giữa ngày đặt hàng và ngày khai trương cửa hàng) đến 31/12 của năm có ngày đặt hàng lớn nhất cộng thêm 2 năm, nên phủ cả ngày giao hàng. Quan hệ giữa fact và dimension không được cưỡng chế bằng ràng buộc; tính toàn vẹn dựa vào kiểm tra tham chiếu ở Silver và việc Gold kế thừa nguyên khóa từ Silver.

### 6.5. Quy tắc nghiệp vụ được hiện thực trong mô hình

| Mã | Quy tắc | Tầng |
|---|---|---|
| BR-03 | Kênh bán: cửa hàng mã 0 (hoặc quốc gia "Online") là ONLINE, còn lại IN_STORE; cửa hàng Online có diện tích 0 và tên "Online Store" | Silver |
| BR-04 | Ngày giao hiệu lực: IN_STORE lấy ngày đặt, ONLINE lấy ngày giao; trạng thái giao IN_STORE_PICKUP / DELIVERED / PENDING; số ngày giao tính từ ngày giao hiệu lực | Silver |
| BR-05 | Giá được chụp một lần khi dòng fact được nạp lần đầu; khi dòng thay đổi ở Silver, các cột khác được cập nhật nhưng giá giữ nguyên, thước đo tính lại bằng số lượng mới × giá đã chụp | Gold |
| — | Giá theo thời điểm: giá chụp lấy từ phiên bản sản phẩm có hiệu lực vào ngày đặt hàng (§7.4) | Gold |
| BR-06 | Giá bán phải lớn hơn 0 (luật chất lượng) | Silver |
| BR-09/10 | Hạng diện tích: ONLINE; SMALL < 500 m²; MEDIUM < 1.500 m²; LARGE từ 1.500 m² | Silver |
| BR-11 | Phân khúc giá: BUDGET < 50; MID_RANGE < 500; PREMIUM từ 500 USD | Silver |
| BR-12 | Phân khúc khách: REGISTERED_ONLY (chưa có đơn hợp lệ), VIP (top 10% doanh thu trọn đời trong số khách đã mua **cùng nguồn**, ưu tiên trước hai nhóm sau), ONE_TIME (1 đơn), REPEAT (từ 2 đơn); dòng bán đã xóa mềm không được tính | Gold (agg_customer_segment) |
| BR-13 | Tuổi tính theo ngày chạy Gold; nhóm tuổi <25, 25–34, 35–44, 45–54, 55–64, 65+, Unknown | Gold |
| BR-14 | Giới tính chuẩn hóa về Male / Female / Unknown | Silver |
| F04 | Bổ sung số 0 đầu mã bưu chính dạng số theo độ dài chuẩn quốc gia (Mỹ, Đức, Pháp, Ý: 5; Úc: 4) | Silver |
| F05 | Mã tỉnh trống của tỉnh Napoli được khôi phục thành "NA" | Silver |
| F07 | Tên thành phố chuẩn hóa chữ hoa đầu từ | Silver |
| F16 | Gắn cờ cửa hàng có ngày khai trương 01/01/2010 (nghi là giá trị mặc định) | Gold |
| — | Lợi nhuận đơn vị và biên lợi nhuận sản phẩm; tên cửa hàng ghép từ bang và quốc gia; chuỗi rỗng chuyển thành NULL | Silver |

---

## 7. Ingestion, Incremental Load, Watermark, Deduplication và SCD

### 7.1. Chiến lược Ingestion

- **Kéo theo lô, theo lịch.** Mỗi cặp (thực thể, nguồn) là một đơn vị nạp độc lập, chạy thành một task riêng, nên lỗi ở một nguồn không ngăn nguồn còn lại.
- **Ánh xạ khai báo.** Cột nguồn → cột Bronze, hằng số cho cột thiếu và tham số đọc được khai báo theo từng nguồn, có giá trị mặc định chung theo loại nguồn. Thêm hoặc bỏ cột không cần sửa logic nạp.
- **Oracle (JDBC):**
  - Chỉ SELECT các cột được ánh xạ (cộng cột watermark và cột chia luồng); điều kiện watermark được đẩy xuống Oracle.
  - Kéo dữ liệu theo khối 10.000 dòng mỗi lượt.
  - Bảng lớn được đọc song song: truy vấn trước giá trị nhỏ nhất và lớn nhất của cột chia luồng trên phần dữ liệu mới, rồi chia khoảng đó cho nhiều luồng (customers 4 luồng, sales 8 luồng, các bảng khác 1 luồng).
  - Phiên Oracle được đặt định dạng timestamp cố định để biên chia luồng gửi dạng chuỗi được hiểu đúng.
- **CSV (file):**
  - Quy ước tên file `YYYY-MM-DD.csv`; file sai quy ước bị bỏ qua kèm cảnh báo.
  - Đọc có dòng tiêu đề, mọi cột dạng chuỗi; ép kiểu ở bước chuẩn hóa schema. Dấu phân cách và encoding được khai báo.
  - Mỗi dòng được gắn tên file và ngày dữ liệu lấy từ tên file.

### 7.2. Incremental Load và Watermark

**Nguyên tắc:** watermark **được suy ra từ chính bảng đích** tại thời điểm chạy, tính riêng cho từng nguồn; hệ thống không có bảng lưu trạng thái watermark riêng.

| Chặng | Cột watermark | Cách tính mốc | Điều kiện dữ liệu mới | Lần đầu (chưa có mốc) |
|---|---|---|---|---|
| Oracle → Bronze | Thời điểm cập nhật của nguồn | MAX trên các dòng Bronze của nguồn Oracle | Lớn hơn mốc (so sánh nghiêm ngặt, thực hiện tại Oracle) | Đọc toàn bộ bảng, ghi đè phần dữ liệu Oracle |
| CSV → Bronze | Ngày trong tên file | MAX ngày file trên các dòng Bronze của nguồn CSV | Ngày file lớn hơn mốc | Đọc mọi file, ghi đè phần dữ liệu CSV |
| Bronze → Silver | Thời điểm nạp Bronze | MAX trên **Silver cộng các dòng Quarantine của đúng bảng đó**, theo từng nguồn | Lớn hơn mốc của nguồn tương ứng | Nguồn chưa có mốc: đọc toàn bộ dòng của nguồn đó |
| Silver → Gold (fact) | Thời điểm ghi Silver | MAX trên fact | Lớn hơn mốc | Đọc toàn bộ silver.sales |
| Silver → Gold (dimension) | Không dùng | Tính lại toàn bộ, chỉ ghi phần khác biệt | — | — |

```mermaid
sequenceDiagram
    participant AF as Airflow task
    participant J as Spark job
    participant T as Bảng đích (Iceberg)
    participant S as Nguồn / tầng trước
    AF->>J: chạy (bảng, nguồn, run_id, lần thử)
    J->>T: MAX(cột watermark) của nguồn này
    T-->>J: mốc cũ (trống = lần đầu)
    J->>S: đọc dữ liệu mới hơn mốc
    S-->>J: phần mới
    J->>T: commit dữ liệu — mốc mới nằm trong chính dữ liệu vừa ghi
    J->>T: ghi nhật ký (mốc trước, mốc sau, snapshot)
    J-->>AF: mã thoát: thành công / lỗi / không có dữ liệu mới
```

**Thuộc tính của thiết kế:**

- **Mốc và dữ liệu nằm trong cùng một commit.** Ghi thất bại thì mốc không tiến; ghi thành công nhưng tiến trình chết trước khi báo cáo thì lần chạy lại tự thấy dữ liệu đã có và không nạp trùng. Không có khả năng trạng thái watermark lệch với dữ liệu.
- **Mốc tách theo nguồn.** Hai nguồn có nhịp cập nhật khác nhau mà không ảnh hưởng nhau dù dùng chung bảng.
- **Tính cả Quarantine ở chặng Silver.** Dòng lỗi không bị đọc lại mỗi lần chạy.
- **Ngữ nghĩa khi thử lại.** Ở lần thử lại của task Bronze, job không báo "không có dữ liệu mới" dù không đọc được gì, để Silver vẫn được chạy cho phần dữ liệu lần thử trước có thể đã ghi.
- Mốc trước và sau mỗi lần nạp được ghi vào nhật ký chạy để kiểm toán.

**Giới hạn [Rủi ro]:**

- So sánh nghiêm ngặt trên thời điểm cập nhật: dòng Oracle được commit muộn với thời điểm cập nhật không lớn hơn mốc đã nạp sẽ bị bỏ sót. Độ đúng phụ thuộc vào việc nguồn luôn cập nhật cột này khi dòng thay đổi.
- Xóa cứng ở Oracle không được phát hiện; chỉ xóa mềm được phản ánh. Nguồn CSV không có cờ xóa mềm.
- File CSV đến muộn có ngày không lớn hơn mốc, hoặc file đã nạp được sửa lại, sẽ không được đọc lại.
- Dimension Gold được tính lại toàn bộ mỗi lần chạy dù Silver không đổi; không sai kết quả nhưng tốn thời gian.

### 7.3. Deduplication

| Vị trí | Cơ chế |
|---|---|
| Bronze | Không khử trùng lặp; giữ mọi phiên bản nhận được |
| Silver — trong lô | Theo khóa đại diện (cộng thời điểm hiệu lực với bảng SCD2), giữ dòng có thời điểm cập nhật nguồn mới nhất, rồi thời điểm nạp Bronze mới nhất (NULL xếp cuối); trùng hoàn toàn thì chọn theo thứ tự cố định của tên nguồn để kết quả luôn xác định |
| Silver — so với bảng đích, SCD1 | MERGE chỉ cập nhật khi bản đến có thời điểm cập nhật nguồn không cũ hơn bản đang có, chống ghi đè bởi dữ liệu cũ đến muộn |
| Silver — so với bảng đích, SCD2 | Phiên bản trùng nội dung với phiên bản liền trước bị gộp; chỉ dòng khác bảng đích mới được ghi (§7.4) |
| Gold — dimension | So sánh toàn dòng với bảng đích, chỉ ghi phần khác biệt |
| Gold — fact | MERGE theo khóa; chỉ cập nhật khi bản Silver mới hơn |

Sau mỗi lần ghi, kiểm tra trùng khóa (DQ-06) xác nhận lại kết quả (§8.3).

### 7.4. Slowly Changing Dimension

| Bảng | Loại | Lý do |
|---|---|---|
| silver.customers, silver.stores, silver.products | SCD2 | Cần lịch sử thuộc tính (đặc biệt là giá sản phẩm) để phân tích theo thời điểm |
| silver.sales | SCD1 | Dữ liệu giao dịch; chỉ giữ trạng thái mới nhất của dòng hàng |
| Dimension Gold | SCD1 | Phục vụ phân tích theo trạng thái hiện hành; lịch sử đã có ở Silver |

**Thiết kế SCD2 ở Silver** — lịch sử được duy trì tại chỗ (in-place) chỉ bằng ba cột `valid_from`, `valid_to`, `is_current`:

1. `valid_from` là thời điểm thay đổi tại nguồn; nếu nguồn không có thì lấy thời điểm nạp Bronze.
2. Lấy các phiên bản hiện có của những khóa xuất hiện trong lô, gộp với các phiên bản mới. Trùng (khóa, `valid_from`) thì bản nhận sau cùng thắng.
3. Sắp các phiên bản theo `valid_from`. Phiên bản mới có nội dung các **cột theo dõi** giống hệt phiên bản liền trước thì được gộp vào phiên bản trước; phiên bản trước nhận thời điểm cập nhật và thông tin nạp mới nhất để watermark vẫn tiến. Phiên bản đã có trong bảng luôn được giữ.
4. Tính lại `valid_to` bằng `valid_from` của phiên bản kế tiếp; phiên bản cuối là phiên bản hiện hành.
5. Chỉ MERGE các dòng mới hoặc thay đổi, khớp theo (khóa, `valid_from`).

Cột theo dõi gồm mọi thuộc tính nghiệp vụ của thực thể, **kể cả cờ xóa mềm**. Ví dụ dữ liệu đến muộn — ngày 15/03 mới nhận tin khách hàng đã chuyển đến Hải Phòng từ 20/02:

| Thành phố | valid_from | valid_to | is_current | Thao tác |
|---|---|---|---|---|
| Hà Nội | 01/01 | 20/02 | false | Sửa `valid_to` (trước là 10/03) |
| Hải Phòng | 20/02 | 10/03 | false | Thêm mới |
| Đà Nẵng | 10/03 | NULL | true | Không ghi lại |

Các tình huống được bộ kiểm thử tự động xác nhận: thay đổi đóng phiên bản cũ; dữ liệu đến muộn chèn vào giữa hoặc trước phiên bản đầu; dữ liệu đến muộn trùng nội dung phiên bản kế tiếp; xóa mềm và khôi phục; nội dung không đổi không tạo phiên bản; NULL chuyển thành giá trị được coi là thay đổi; nhiều phiên bản trong một lô; chạy lại không ghi gì; khóa khác không bị ảnh hưởng.

**Sử dụng lịch sử SCD2 ở Gold (point-in-time).** Fact lấy giá bán và giá vốn của phiên bản sản phẩm có hiệu lực vào **ngày đặt hàng**: mỗi phiên bản được quy về khoảng ngày [từ ngày, đến ngày). Giá đổi nhiều lần trong một ngày thì đơn của ngày đó lấy giá cuối ngày; đơn đặt trước phiên bản đầu tiên lấy giá của phiên bản đầu tiên. Phép nối dùng left join để dòng thiếu giá làm lệnh ghi thất bại ở ràng buộc NOT NULL thay vì bị loại âm thầm.

---

## 8. Data Quality và cơ chế xử lý dữ liệu không hợp lệ

### 8.1. Khung Data Quality

Hệ thống có một **danh mục mã luật tập trung**; mỗi mã có tên, phạm vi áp dụng (mức dòng hoặc mức bảng) và ý nghĩa. Luật dùng mã không có trong danh mục, hoặc dùng sai phạm vi, bị từ chối ngay khi khởi tạo.

| Mã | Tên | Phạm vi | Ý nghĩa | Đang dùng |
|---|---|---|---|---|
| DQ-01 | Completeness | Dòng | Cột bắt buộc không được trống | Có |
| DQ-02 | Range | Dòng | Giá trị số nằm trong khoảng hợp lệ | Có |
| DQ-03 | Consistency | Dòng | Các cột trong cùng dòng phải khớp nhau | Có |
| DQ-04 | Date Validity | Dòng | Ngày không ở tương lai | **Chưa có luật nào sử dụng** |
| DQ-05 | Referential Integrity | Dòng | Mã tham chiếu phải tồn tại ở bảng danh mục | Có |
| DQ-06 | Uniqueness | Bảng | Không trùng khóa | Có |
| DQ-07 | Current Version | Bảng | Mỗi khóa có đúng một phiên bản hiện hành | Có |
| DQ-08 | Reconciliation | Bảng | Không mất dòng; số liệu khớp giữa các tầng | Có |

Quy ước đánh giá luật mức dòng: điều kiện vi phạm cho kết quả TRUE thì dòng lỗi; FALSE hoặc NULL thì không lỗi. Giá trị trống được bắt riêng bởi DQ-01, nên các luật so sánh không tự kích hoạt khi gặp NULL.

### 8.2. Luật mức dòng ở Silver

| Thực thể | Luật |
|---|---|
| customers | DQ-01: mã khách hàng, họ tên |
| stores | DQ-01: mã cửa hàng, quốc gia, bang · DQ-02: cửa hàng IN_STORE có diện tích trống hoặc không dương |
| products | DQ-01: mã, tên, giá vốn, giá bán, mã và tên ngành hàng con, mã và tên ngành hàng · DQ-02: giá bán không dương; giá vốn âm · DQ-03: giá vốn lớn hơn giá bán |
| sales | DQ-01: số đơn, số dòng, ngày đặt, số lượng, mã khách hàng, mã cửa hàng, mã sản phẩm · DQ-02: số lượng không dương · DQ-05: khách hàng, cửa hàng hoặc sản phẩm không có **phiên bản hiện hành** trong Silver |

Với DQ-05, Silver sales tính khóa ứng viên bằng đúng công thức sinh khóa của bảng danh mục rồi đối chiếu với tập khóa hiện hành; khóa không tồn tại thì dòng bị cách ly. Bảng cửa hàng và sản phẩm nhỏ nên được broadcast khi đối chiếu.

### 8.3. Kiểm tra mức bảng sau khi ghi

| Tầng | Mã | Kiểm tra | Phạm vi | Mức độ |
|---|---|---|---|---|
| Silver | DQ-08 | Mỗi khóa vừa xử lý phải tồn tại trong Silver (không mất dòng) | Khóa trong lô | ERROR |
| Silver | DQ-06 | SCD1: không quá một dòng mỗi khóa · SCD2: không trùng (khóa, `valid_from`) | Khóa trong lô | ERROR |
| Silver | DQ-07 | SCD2: mỗi khóa có đúng một phiên bản hiện hành | Khóa trong lô | ERROR |
| Gold | DQ-06 | Khóa vừa ghi không bị trùng; lưu tối đa 20 khóa vi phạm làm mẫu | Khóa vừa ghi | ERROR |
| Gold | DQ-08 | Đối soát Gold với Silver nguồn **theo từng hệ nguồn**: dimension so số dòng với phiên bản hiện hành của Silver; fact so số dòng và tổng số lượng với toàn bộ silver.sales. Chạy cả khi lần đó không ghi gì, để phát hiện Gold lệch Silver | Toàn bảng | ERROR (dimension), **BLOCKER** (fact) |

`dim_date` không có đối soát vì không có bảng Silver tương ứng. Các kiểm tra Silver giới hạn trong phạm vi khóa của lô nên chi phí tỷ lệ với kích thước lô, đổi lại không phát hiện được vi phạm đã tồn tại ngoài lô.

### 8.4. Mức độ, trạng thái và cổng chất lượng

- **Trạng thái kiểm tra:** không có vi phạm → PASS; có vi phạm → FAIL nếu mức độ là ERROR hoặc BLOCKER, WARN nếu là INFO hoặc WARN. Mỗi kết quả lưu giá trị kỳ vọng, giá trị đo, độ lệch, số dòng/khóa kiểm tra, số vi phạm, mẫu khóa vi phạm và mô tả (§10.2).
- **Cổng chặn:** có kiểm tra FAIL thì job ném lỗi ngay sau bước kiểm tra → bảng được **rollback về snapshot trước khi chạy** (hoặc xóa trắng nếu trước đó bảng rỗng) → bảng được ghi nhận FAILED → job kết thúc với mã lỗi → task Airflow thất bại → các bước sau không chạy và tín hiệu Dataset không được phát.
- Kết quả kiểm tra luôn được lưu, kể cả khi FAIL, nên lượt chạy thất bại vẫn để lại bằng chứng.
- Hiện tại ERROR và BLOCKER có **cùng hành vi** (đều chặn); mức WARN và INFO đã được định nghĩa nhưng chưa có kiểm tra nào sử dụng.

### 8.5. Luồng xử lý dữ liệu không hợp lệ

```mermaid
flowchart TD
    A["Phần mới của Bronze<br/>+ bản gốc dạng JSON"] --> B["Biến đổi đặc thù thực thể"]
    B --> C{"Luật mức dòng<br/>DQ-01..DQ-05"}
    C -->|"hợp lệ"| D["Khử trùng lặp"]
    C -->|"vi phạm ≥ 1 luật"| R["Dòng lỗi giữ trong bộ nhớ<br/>mã lỗi + lý do + bản gốc"]
    D --> E["Ghi nhớ snapshot hiện tại"]
    E --> F["MERGE vào Silver"]
    F --> G{"Kiểm tra mức bảng<br/>DQ-06/07/08"}
    G -->|"PASS"| H["Append dòng lỗi vào Quarantine"]
    R -.-> H
    H --> I["Bảng SUCCESS<br/>lưu snapshot mới vào nhật ký"]
    G -->|"FAIL"| X["Rollback Silver về snapshot cũ<br/>không ghi Quarantine"]
    X --> Y["Bảng FAILED → task Airflow thất bại<br/>lần chạy lại làm lại từ đầu"]
```

### 8.6. Khoảng trống về chất lượng dữ liệu

- Lỗi ép kiểu ở Bronze chỉ được ghi log, không ghi vào bảng kết quả DQ và không cách ly (§5.1).
- Không có ngưỡng theo tỷ lệ lỗi: một lô có tỷ lệ dòng bị cách ly cao vẫn được chấp nhận, chỉ có cảnh báo trong log.
- Không có đối soát tự động giữa Bronze và hệ nguồn (control totals của Oracle).
- **[Chưa triển khai]** Thiết kế có DQ-09, kiểm tra ký tự lỗi mã hóa (U+FFFD) sau khi nạp lại, và cơ chế replay Quarantine; chưa có trong mã nguồn.

---

## 9. Điều phối quy trình, phụ thuộc giữa các công đoạn và xử lý lỗi

### 9.1. Topology pipeline

```mermaid
flowchart LR
    subgraph C["customers_pipeline · hằng ngày"]
        c1["Bronze Oracle"] --> c2["Bronze CSV"] --> c3["Silver customers"] --> c4g["Gold dim_customers"] --> c4["done"]
    end
    subgraph ST["stores_pipeline · hằng ngày"]
        s1["Bronze Oracle"] --> s2["Bronze CSV"] --> s3["Silver stores"] --> s4["Gold dim_stores"] --> s5["done"]
    end
    subgraph P["products_pipeline · hằng ngày"]
        p1["Bronze Oracle"] --> p2["Bronze CSV"] --> p3["Silver products"] --> p4["Gold dim_products"] --> p5["done"]
    end
    subgraph SA["sales_pipeline · kích hoạt bởi Dataset"]
        a1["Bronze Oracle"] --> a2["Bronze CSV"] --> a3["Silver sales"] --> a4["Gold dim_date"] --> a5["Gold fact_sales"] --> a6["Gold agg_customer_segment"] --> a7["done"]
    end
    c4 -.->|"lakehouse://customers"| SA
    s5 -.->|"lakehouse://stores"| SA
    p5 -.->|"lakehouse://products"| SA
    a7 -.->|"lakehouse://sales"| Z["Chưa có pipeline tiêu thụ"]
```

Ngoài bốn pipeline nghiệp vụ còn hai DAG chạy tay: một DAG kiểm thử email cảnh báo (mô phỏng thành công, thất bại, tiến trình bị kill) và một DAG kiểm tra kết nối Spark ↔ Iceberg/MinIO và Spark ↔ Oracle.

### 9.2. Nguyên tắc điều phối

- **Pipeline theo thực thể.** Mỗi thực thể chạy trọn chuỗi của mình. Lỗi ở một thực thể danh mục không chặn hai thực thể danh mục còn lại, nhưng chặn pipeline sales. Thiết kế này thay thế cách tổ chức trước đó gồm ba DAG theo tầng (Bronze, Silver, Gold).
- **Phụ thuộc chéo bằng dữ liệu.** Pipeline sales không chạy theo giờ mà chờ đủ ba tín hiệu Dataset của customers, stores, products, vì Silver sales tra khóa ngoại trên Silver danh mục (DQ-05). Tác vụ `done` phát tín hiệu cả khi không có dữ liệu mới, nhưng không phát nếu bước trước bị lỗi.
- **Đặt Gold theo phụ thuộc dữ liệu.** `dim_products`, `dim_stores` và `dim_customers` nằm trong pipeline của thực thể; `agg_customer_segment` nằm trong pipeline sales, sau fact, vì phân khúc khách hàng tính trên fact; `dim_date` chạy trước fact vì lịch phải phủ ngày đặt hàng.
- **Một task là một job Spark độc lập**, tham số hóa theo bảng và nguồn. Ngữ cảnh chạy (run_id, DAG, task, lần thử) được truyền vào job để ghi audit.

### 9.3. Quy tắc kích hoạt (trigger rule) theo thiết kế

| Task | Trigger rule | Ý định thiết kế |
|---|---|---|
| Bronze Oracle | Mặc định | Task đầu chuỗi |
| Bronze CSV | `all_done` | Chạy dù Bronze Oracle lỗi hoặc không có dữ liệu mới |
| Silver | `none_failed_min_one_success` | Chạy khi ít nhất một nguồn có dữ liệu mới và không nguồn nào lỗi |
| Gold | `none_failed` | Chạy cả khi Silver không có dữ liệu mới, vì bảng khác có thể đã đổi (ví dụ khách hàng đổi thông tin ảnh hưởng dim_customers) |
| done | `none_failed` | Phát tín hiệu hoàn thành cả khi không có dữ liệu mới; không phát nếu có lỗi |

### 9.4. Hợp đồng trạng thái giữa job và Airflow

| Mã thoát của job | Ý nghĩa | Trạng thái task |
|---|---|---|
| 0 | Không có bảng lỗi (với job Bronze: có ít nhất một bảng có dữ liệu mới, hoặc đang là lần thử lại) | SUCCESS |
| 1 | Ít nhất một bảng thất bại | FAILED (được retry) |
| 99 | Không bảng nào có dữ liệu mới (chỉ ở lần thử đầu, chỉ job Bronze) | SKIPPED |

### 9.5. Kiểm soát đồng thời, thời gian và thử lại

| Cơ chế | Giá trị | Mục đích |
|---|---|---|
| Pool `spark` | 1 slot cho mọi job Spark của mọi DAG | Tuần tự hóa tải lên worker 2 core / 2 GB; task chưa tới lượt chờ ở trạng thái scheduled |
| Số lượt chạy đồng thời mỗi DAG | 1 | Tránh hai lượt cùng ghi một bảng |
| Catchup | Tắt | Không tự chạy bù các ngày đã qua |
| Retry | 1 lần, cách 5 phút | Vượt lỗi tạm thời (ví dụ tải thư viện lần đầu) |
| Timeout task / lượt chạy DAG | 3 giờ / 4 giờ | Đủ cho lần nạp đầu khối lớn; chặn job treo |
| Email | Sau mỗi lượt chạy DAG: SUCCESS hoặc FAILED (tên DAG, run ID) | Thông báo cho người vận hành; mặc định gửi vào Mailpit, có thể chuyển sang Gmail SMTP bằng cấu hình |

### 9.6. Xử lý lỗi theo nhiều lớp

| Lớp | Cơ chế |
|---|---|
| Bảng (trong job) | Lỗi một bảng được ghi nhận và job tiếp tục các bảng khác; bảng phụ thuộc bảng lỗi bị bỏ qua; Silver/Gold rollback về snapshot trước khi chạy |
| Job | Mã thoát phản ánh kết quả (§9.4); nhật ký và kết quả DQ luôn được ghi ở cuối job |
| Task | Retry, timeout; ánh xạ "không có dữ liệu mới" thành SKIPPED |
| DAG | Trigger rule chặn bước sau khi bước trước lỗi; tín hiệu Dataset không phát khi có lỗi |
| Giữa các DAG | Pipeline sales chỉ chạy khi đủ ba tín hiệu danh mục |
| Con người | Email kết quả lượt chạy; tra cứu nhật ký và kết quả DQ qua SQL Lab (§10) |

### 9.7. [Rủi ro] Điểm cần kiểm chứng trong cấu hình điều phối

Airflow đánh giá trigger rule **chỉ dựa trên các task upstream trực tiếp**, và trạng thái một lượt chạy DAG được xác định theo các task lá. Vì hai task Bronze được nối tiếp nhau, task Silver chỉ có một upstream trực tiếp là Bronze CSV. Đối chiếu với ý định ở §9.3 cho thấy hai kịch bản lệch:

| Kịch bản | Diễn biến theo cấu hình hiện tại | Ảnh hưởng |
|---|---|---|
| A. Oracle có dữ liệu mới, CSV không có file mới | Bronze Oracle SUCCESS → Bronze CSV SKIPPED → Silver bị **SKIPPED**; Gold và `done` vẫn chạy và phát tín hiệu | Dữ liệu mới nằm lại ở Bronze cho tới lần Silver được chạy. Dữ liệu không mất vì watermark Silver tính từ Silver, nhưng bị trễ không xác định. Đây là tình huống thường gặp với bảng danh mục, vì hiện mỗi thực thể danh mục chỉ có một file CSV. Pipeline sales sau đó có thể chạy trên Silver danh mục chưa cập nhật, khiến dòng bán tham chiếu thực thể mới bị cách ly DQ-05 mà không được replay (§5.3) |
| B. Bronze Oracle thất bại sau retry, Bronze CSV thành công hoặc bỏ qua | Bronze CSV vẫn chạy (`all_done`); Silver, Gold, `done` không thấy lỗi của Bronze Oracle; tín hiệu Dataset vẫn phát | Trái với ý định "không nguồn nào lỗi". Vì task lá `done` thành công, lượt chạy có thể được đánh dấu thành công và gửi email SUCCESS dù một task đã FAILED |

Hướng xử lý được trình bày ở §12.6.

---

## 10. Audit, Logging, Monitoring và khả năng khôi phục

### 10.1. Nhật ký chạy

Bảng `audit.etl_run_log` có grain **một bảng đích × một lần chạy job** (mỗi lần thử của task là một lần chạy).

| Nhóm thông tin | Nội dung |
|---|---|
| Định danh | UUID lần chạy job, mã lượt chạy DAG (run_id), DAG, task, lần thử, tên job, application ID của Spark |
| Nguồn và đích | Hệ nguồn, đối tượng nguồn (bảng Oracle, thư mục CSV hoặc bảng Iceberg), bảng đích, chế độ nạp |
| Tiến độ | Mốc trước và sau, số file đọc (nguồn CSV), số dòng đọc, số dòng ghi, snapshot sinh ra |
| Kết quả | SUCCESS / SKIPPED / FAILED, thông điệp lỗi rút gọn (tối đa 2.000 ký tự) |
| Thời gian | Bắt đầu, kết thúc (UTC), thời lượng |

Cơ chế ghi: kết quả từng bảng được gom trong bộ nhớ và ghi **một lần ở cuối job** trong một commit, kể cả khi job lỗi. Lỗi khi ghi nhật ký chỉ được log và không làm job thất bại (best-effort), để không che lỗi chính của job.

### 10.2. Kết quả kiểm tra chất lượng

Bảng `audit.dq_check_results` có grain **một kiểm tra × một bảng × một lần chạy**, phân vùng theo ngày kiểm tra. Mỗi dòng gồm tầng, bảng, mã luật, tên kiểm tra, mức độ, trạng thái, tên chỉ số, giá trị kỳ vọng, giá trị đo, độ lệch, số dòng/khóa kiểm tra, số vi phạm, tối đa 20 khóa vi phạm dạng JSON và mô tả. Cơ chế ghi giống nhật ký chạy: một commit ở cuối job, best-effort.

### 10.3. Mô hình tương quan truy vết

```mermaid
flowchart LR
    RUN["Lượt chạy DAG<br/>run_id"] -->|"= batch_code"| LOG["audit.etl_run_log<br/>batch_id theo job"]
    RUN -->|"= batch_code"| DQ["audit.dq_check_results"]
    LOG <-->|"batch_id, batch_code"| DQ
    LOG -->|"snapshot_id"| SNAP["Snapshot Iceberg<br/>time travel / rollback"]
    LOG -->|"spark_app_id"| SUI["Spark UI"]
    RUN -->|"_batch_code của lần nạp"| ROWS["Dòng dữ liệu<br/>Bronze · Silver · Quarantine"]
    LOG -->|"_batch_id của lần nạp"| ROWS
```

Từ một dòng dữ liệu bất thường có thể lần ngược về lượt chạy đã nạp nó, từ lượt chạy tới snapshot đã tạo, rồi tới log task và Spark UI tương ứng.

### 10.4. Logging

- Log ứng dụng dùng định dạng thống nhất: thời điểm, mức log, thành phần, mã lượt chạy, nội dung. Log được in ra stdout của Spark driver; vì driver chạy trong tiến trình task, Airflow thu vào log của task (lưu trên máy chủ theo DAG / lượt chạy / task / lần thử).
- Stack trace đầy đủ nằm trong log task; bảng audit chỉ giữ thông điệp lỗi rút gọn.
- Log executor nằm trên spark-worker và được tự dọn sau 1 ngày.
- Chưa có hệ thống tập trung log.

### 10.5. Monitoring

| Nhu cầu giám sát | Công cụ hiện có | Trạng thái |
|---|---|---|
| Trạng thái và thời lượng DAG/task | Airflow UI (Grid, Gantt), Airflow CLI | [Đã triển khai] |
| Thông báo kết quả lượt chạy | Email SUCCESS/FAILED theo từng lượt chạy DAG | [Đã triển khai] |
| Tiến độ và tài nguyên Spark | Spark Master/Worker UI; UI của driver không mở ra máy chủ | [Đã triển khai] |
| Số liệu nạp, mốc, lỗi theo bảng | Truy vấn nhật ký chạy qua Trino / SQL Lab | [Đã triển khai], truy vấn thủ công |
| Chất lượng dữ liệu | Truy vấn kết quả DQ và Quarantine qua SQL Lab | [Đã triển khai], truy vấn thủ công |
| Cảnh báo theo điều kiện dữ liệu (ví dụ có dòng mới bị cách ly, có job FAILED) | Superset Alerts: Celery beat/worker + Redis + SMTP | Hạ tầng [Đã triển khai]; luật cảnh báo [Cấu hình thủ công] |
| Tài nguyên container | Lệnh Docker (stats, ps), UI các dịch vụ | Thủ công |
| Giám sát chính Airflow (scheduler dừng, máy chủ ngủ) | Không có | [Chưa triển khai] — callback email không chạy khi scheduler dừng |
| Metrics và dashboard vận hành | Không có | [Chưa triển khai] |

### 10.6. Khả năng khôi phục

| Cơ chế | Mô tả |
|---|---|
| Rollback tự động | Silver và Gold ghi nhớ snapshot trước khi ghi; ghi hoặc kiểm tra thất bại thì bảng trở về snapshot đó (bảng rỗng trước đó thì xóa trắng) |
| Time travel và rollback thủ công | Snapshot của mỗi lần ghi thành công nằm trong nhật ký chạy; có thể dùng thủ tục rollback của Iceberg qua Spark hoặc Trino. Lệnh DELETE cũng chỉ tạo snapshot mới nên đảo ngược được |
| Chạy lại idempotent | Watermark suy ra từ bảng đích; ghi bằng MERGE; lần nạp đầu ghi đè theo nguồn; SCD2 chạy lại không ghi gì |
| Nạp lại từ đầu | Xóa đồng bộ Bronze, Silver và Quarantine của thực thể rồi kích hoạt lại pipeline; không xóa audit. Phải xóa đồng bộ vì watermark Silver lấy từ Silver và Quarantine: nếu chỉ xóa Bronze, Silver vẫn giữ dữ liệu cũ |
| Quy tắc vận hành | Không xóa volume để "dọn dữ liệu", vì volume PostgreSQL chứa catalog của toàn bộ bảng |

**Hạn chế:**

- **[Chưa triển khai]** Không có bảo trì định kỳ cho bảng Iceberg (hết hạn snapshot, gộp file nhỏ, dọn file mồ côi). Snapshot và file tích lũy theo thời gian; time travel không giới hạn nhưng tốn dung lượng.
- **[Chưa triển khai]** Không có sao lưu volume và quy trình phục hồi thảm họa; catalog và dữ liệu cần được sao lưu nhất quán (§3.5).
- Không có giao dịch xuyên bảng: rollback chỉ áp dụng cho bảng vừa thất bại. Ví dụ fact đã ghi thành công thì vẫn giữ nguyên khi agg_customer_segment sau đó thất bại; hai bảng này độc lập nên trạng thái vẫn nhất quán.
- Nhật ký chỉ ghi ở cuối job: nếu tiến trình driver bị dừng đột ngột (bị kill, hết bộ nhớ) thì lần chạy đó có thể không để lại bản ghi audit.

---

## 11. Phân quyền và kiểm soát truy cập dữ liệu

### 11.1. Các lớp kiểm soát truy cập

```mermaid
flowchart LR
    U["Người dùng<br/>DE / Analyst"] --> SS["Superset<br/>đăng nhập + RBAC"]
    SS -->|"user cố định, không mật khẩu"| TR["Trino<br/>không xác thực"]
    TR --> REST["Iceberg REST<br/>không xác thực, mạng nội bộ"]
    TR --> ORA["Catalog Oracle<br/>user ứng dụng"]
    REST --> MI["MinIO<br/>root credential dùng chung"]
    ADM["Quản trị viên"] --> AFUI["Airflow UI<br/>tài khoản admin"]
    ADM --> MC["MinIO Console"]
    ANY["Bất kỳ ai truy cập được<br/>cổng của máy chủ"] -.->|"bỏ qua Superset"| TR
```

### 11.2. Hiện trạng theo thành phần

| Thành phần | Xác thực | Phân quyền | Trạng thái |
|---|---|---|---|
| Superset | Tài khoản nội bộ; admin được tạo khi khởi tạo | RBAC; vai trò mặc định tạo lúc khởi tạo | [Đã triển khai] |
| Superset — vai trò tùy chỉnh | — | Vai trò cho Data Engineer và Analyst, cấp quyền theo schema/bảng | [Cấu hình thủ công] — chỉ có ma trận đề xuất trong tài liệu, không có mã tạo vai trò |
| Superset → Trino | User cố định, không mật khẩu | — | [Cấu hình thủ công] (kết nối tạo qua giao diện) |
| Trino | **Không cấu hình xác thực** | **Không cấu hình access control**; cổng mở ra máy chủ | [Rủi ro] — truy cập trực tiếp Trino bỏ qua RBAC của Superset, đọc được mọi schema và cả hệ nguồn Oracle |
| Airflow | Tài khoản admin tạo khi khởi tạo | Vai trò mặc định của Airflow | [Đã triển khai] |
| MinIO | Root credential | Một credential dùng chung cho Spark, Trino và Iceberg REST | [Rủi ro] — không phân quyền theo dịch vụ |
| PostgreSQL | Mật khẩu | Database và user riêng cho Airflow, Superset, Iceberg catalog | [Đã triển khai] — metadata của từng dịch vụ được cô lập |
| Oracle | Mật khẩu | Một user ứng dụng (chủ schema nguồn) dùng chung cho Spark và Trino | [Rủi ro] — không có user chỉ-đọc riêng |
| Iceberg REST | Không | — | Chỉ dùng trong mạng nội bộ, nhưng cổng được mở ra máy chủ |
| Bí mật | Tệp môi trường ngoài Git; Fernet cho Airflow Connection | — | Tệp mẫu chứa mật khẩu mặc định cho lab, phải thay khi dùng ngoài lab |

### 11.3. Ma trận quyền đề xuất **[Cấu hình thủ công]**

Tài liệu hướng dẫn Superset của dự án đề xuất ma trận sau. Mã nguồn không chứa cấu hình này nên trạng thái thực tế cần kiểm tra trên giao diện Superset.

| Vai trò | bronze | audit / quarantine | silver.customers (PII) | gold | Quản lý người dùng/vai trò |
|---|---|---|---|---|---|
| Admin | Có | Có | Có | Có | Có |
| Data Engineer | Có | Có | Có | Có | Không |
| Analyst | Không | Không | Không | Có | Không |

### 11.4. Bảo vệ dữ liệu cá nhân

- Cột PII được nhận diện và ghi chú trong mô tả cột: họ tên, ngày sinh, mã bưu chính (profiling nguồn xếp cả thành phố vào nhóm nhạy cảm).
- **[Chưa triển khai]** Không có masking. Thiết kế có một view che PII cho dim_customers (che họ tên, ẩn ngày sinh, che mã bưu chính) nhưng chưa được tạo. Hiện bảo vệ PII hoàn toàn dựa vào phân quyền theo schema/bảng cấu hình thủ công trên Superset.
- `gold.dim_customers` vẫn chứa họ tên, ngày sinh và mã bưu chính. Theo ma trận đề xuất, Analyst được đọc toàn bộ schema gold, tức là đọc được các cột này, trái với ghi chú thiết kế "không cấp quyền PII cho Analyst".
- Bản gốc trong Quarantine (dạng JSON) cũng có thể chứa PII, nên schema quarantine cần được hạn chế như schema audit.

### 11.5. Mạng

Mọi dịch vụ nằm trên một mạng bridge; phần lớn cổng được mở ra máy chủ (Oracle, MinIO, PostgreSQL, Iceberg REST, Spark, Trino, Airflow, Superset). Chỉ giao diện Mailpit được giới hạn ở localhost. Không có TLS ở bất kỳ kết nối nào. Cấu hình này phù hợp môi trường lab trên một máy, không phù hợp môi trường dùng chung.

---

## 12. Mở rộng, bảo trì, hạn chế và hướng phát triển

### 12.1. Mở rộng chức năng

| Thay đổi | Cần làm | Không cần |
|---|---|---|
| Thêm thực thể mới vào Bronze | Khai báo ánh xạ nguồn → bảng; thêm DDL Bronze | Sửa logic nạp |
| Thêm nguồn Oracle hoặc CSV cho thực thể có sẵn | Thêm khai báo nguồn (tham số đọc kế thừa giá trị mặc định theo loại nguồn) | Sửa logic nạp; watermark tự tách theo nguồn |
| Thêm loại nguồn mới (API, message queue…) | Viết bộ đọc mới theo hợp đồng chung: nhận mốc cũ, trả về phần dữ liệu mới | Thay đổi các bước chuẩn hóa schema, ghi, audit |
| Thêm bảng Silver | Khai báo khóa, loại SCD, cột theo dõi, phụ thuộc; thêm DDL; viết phần biến đổi và luật mức dòng | Viết lại đọc gia tăng, khử trùng lặp, SCD, kiểm tra, rollback, audit |
| Thêm bảng Gold | Khai báo chế độ ghi, nguồn, đối soát; thêm DDL; viết phần build | Viết lại MERGE, kiểm tra, rollback, audit |
| Thêm pipeline | Ghép các khối task dùng chung theo tầng | Cấu hình lại retry, timeout, pool, email |
| Thêm mã luật chất lượng | Bổ sung vào danh mục mã luật | — |
| Đổi thuộc tính bảng | Sửa DDL; thuộc tính bảng tự đồng bộ ở lần chạy sau | — |
| Đổi cột của bảng đã tồn tại | **ALTER TABLE thủ công**; chưa có cơ chế schema migration | — |

### 12.2. Mở rộng hiệu năng

- **Hiện trạng:** một worker 2 core / 2 GB, pool 1 slot, mọi job chạy tuần tự. Mỗi lần khởi động một job Spark tốn khoảng 1 phút. Lần nạp đầu khoảng 10,5 triệu dòng sales ở Silver mất khoảng 33 phút.
- **Điểm mở rộng đã được tham số hóa:** số luồng đọc JDBC và kích thước khối theo bảng; số slot của pool; bộ nhớ executor; số worker, core và bộ nhớ của worker; giới hạn bộ nhớ Trino.
- **Lựa chọn thiết kế hỗ trợ hiệu năng:** fact và silver.sales phân vùng theo tháng ngày đặt hàng, Bronze theo ngày nạp; broadcast bảng nhỏ khi tra khóa ngoại và tra giá; kiểm tra chất lượng giới hạn trong khóa của lô; dimension chỉ ghi phần thay đổi; fact nạp gia tăng; copy-on-write ở Gold để tối ưu phía đọc.
- **Giới hạn:** dimension Gold được tính lại toàn bộ mỗi lần chạy; Trino với 900 MB/node không đủ cho truy vấn đếm phân biệt trên fact khoảng 10 triệu dòng (đây là lý do cần data mart tổng hợp); toàn bộ hệ thống là một node, không có high availability.

### 12.3. Bảo trì

- **Kiểm thử tự động:** bộ test chạy cục bộ không cần Docker (Spark local + Iceberg in-memory catalog, dùng chính DDL thật), bao phủ: ánh xạ cột và watermark Bronze theo nguồn; biến đổi và luật chất lượng Silver; các kịch bản SCD2 (§7.4); Gold (giá theo ngày đặt, giữ giá đã chụp khi cập nhật, upsert chỉ ghi thay đổi, rollback khi kiểm tra thất bại, đối soát BLOCKER khi Gold lệch Silver); ghi kết quả DQ. Kết nối trong container được kiểm tra bằng một DAG chạy tay.
- **Chưa có:** CI tự động chạy test; test cho cấu hình DAG (trigger rule, phụ thuộc Dataset).
- **Tách lớp rõ ràng:** khung xử lý chung theo tầng tách khỏi logic đặc thù của bảng, nên sửa một bước chung có hiệu lực cho mọi bảng; cấu trúc bảng (DDL) tách khỏi logic biến đổi.
- **Tái lập môi trường:** phiên bản image, gói Python và thư viện Java đều được ghim.

### 12.4. Tổng hợp hạn chế hiện tại

| # | Hạn chế | Mục |
|---|---|---|
| L1 | Trigger rule chỉ xét upstream trực tiếp: Silver có thể bị bỏ qua khi chỉ Oracle có dữ liệu mới; lỗi Bronze Oracle không chặn bước sau và tín hiệu Dataset | §9.7 |
| L2 | Không replay Quarantine; dòng bán bị cách ly do danh mục đến muộn không tự quay lại | §5.3 |
| L3 | Lỗi ép kiểu ở Bronze làm mất giá trị gốc, chỉ được ghi log | §5.1, §8.6 |
| L4 | Watermark so sánh nghiêm ngặt; không phát hiện xóa cứng; file CSV đến muộn hoặc sửa lại bị bỏ qua | §7.2 |
| L5 | Không ngưỡng tỷ lệ lỗi; DQ-04 chưa dùng; ERROR và BLOCKER cùng hành vi | §8.1, §8.4, §8.6 |
| L6 | Trino không xác thực và không access control; MinIO và Oracle dùng credential chung; không TLS | §11 |
| L7 | Không masking PII; Analyst đọc được cột PII nếu được cấp quyền toàn schema gold | §11.4 |
| L8 | Không bảo trì bảng Iceberg; không sao lưu và phục hồi thảm họa | §10.6 |
| L9 | Nhật ký audit chỉ ghi ở cuối job và theo kiểu best-effort | §10.1, §10.6 |
| L10 | Không giám sát chính Airflow; không metrics tập trung | §10.5 |
| L11 | Một node, pool 1 slot; dimension Gold tính lại toàn bộ; Trino thiếu bộ nhớ cho truy vấn lớn | §12.2 |
| L12 | Không hợp nhất thực thể giữa hai nguồn (theo thiết kế) | §6.2 |

### 12.5. Đối chiếu thiết kế và triển khai

| Hạng mục | Thiết kế (bảng tính thiết kế) | Triển khai thực tế |
|---|---|---|
| Bảng Bronze | 8 bảng, tách theo nguồn | 4 bảng, mỗi thực thể một bảng chung hai nguồn |
| Lưu watermark | Bảng trạng thái riêng trong audit, có cả watermark theo snapshot Iceberg | Không có bảng trạng thái; watermark suy ra từ bảng đích |
| Quarantine | MERGE, đếm số lần thử, trạng thái OPEN → RESOLVED / DEAD_LETTER, replay tự động tối đa 7 lần | Append-only, trạng thái luôn PENDING, không replay |
| Data mart Gold | 5 mart: doanh số theo tháng, khách hàng 360, hiệu suất sản phẩm, hiệu suất cửa hàng, cannibalization | Chưa triển khai (để cho giai đoạn 2) |
| View che PII | View che PII của dim_customers dùng cho Superset | Chưa triển khai |
| dim_date | Ghi đè | MERGE upsert như các dimension khác |
| Sắp xếp dữ liệu (sort order) | Khai báo cho fact và một số dimension | Không khai báo |
| Phân vùng nhật ký chạy | Theo ngày bắt đầu | Không phân vùng |
| Cổng chất lượng | DQ-09, kiểm tra ký tự lỗi mã hóa, cổng BLOCKER trước bước publish | DQ-01..08; BLOCKER có hành vi như ERROR |
| Báo cáo tự động | Pipeline xuất file CSV và gửi email báo cáo định kỳ | Chưa triển khai |
| Phân quyền Superset | Ma trận ba vai trò | Cấu hình thủ công, không có trong mã nguồn |

### 12.6. Hướng phát triển (đề xuất, chưa triển khai)

Sắp theo mức ảnh hưởng tới tính đúng của dữ liệu:

1. **Điều phối:** cho task Silver nhận cả hai task Bronze làm upstream trực tiếp (vẫn giữ thứ tự ghi tuần tự giữa hai nguồn), và bổ sung test cho cấu hình DAG để khóa hành vi mong muốn (L1).
2. **Replay Quarantine** cho các lỗi có thể tự hết, trước hết là DQ-05 do dữ liệu danh mục đến muộn, kèm giới hạn số lần thử và trạng thái kết thúc (L2).
3. **Chất lượng dữ liệu:** ghi lỗi ép kiểu ở Bronze vào bảng kết quả DQ và giữ giá trị gốc; ngưỡng tỷ lệ lỗi; áp dụng DQ-04; đối soát Bronze với hệ nguồn; phân biệt hành vi BLOCKER và ERROR (L3, L5).
4. **Watermark:** biên an toàn (lookback) cho cột thời điểm cập nhật kết hợp khử trùng lặp; xử lý file CSV đến muộn hoặc sửa lại (L4).
5. **Bảo mật:** xác thực và access control cho Trino (hoặc không mở cổng Trino ra ngoài); credential riêng, quyền tối thiểu cho MinIO và Oracle; view che PII; TLS khi dùng ngoài lab (L6, L7).
6. **Vận hành Iceberg:** lịch định kỳ hết hạn snapshot, gộp file nhỏ, dọn file mồ côi; sao lưu nhất quán catalog và object storage (L8).
7. **Giám sát:** giám sát sức khỏe scheduler từ bên ngoài; luật cảnh báo Superset quản lý dạng mã; metrics tập trung (L9, L10).
8. **Hiệu năng và giai đoạn 2 Gold:** bỏ qua bước tính lại dimension khi snapshot Silver không đổi; xây data mart tổng hợp cho truy vấn của Superset; tăng tài nguyên hoặc thêm worker cùng số slot pool (L11).
9. **CI** chạy bộ test tự động cho mỗi thay đổi.

### 12.7. Ghi chú về tài liệu vận hành hiện có

Một số tài liệu vận hành của dự án được viết ở giai đoạn trước và chưa phản ánh hiện trạng: nhật ký lỗi 27–29/11/2026 mô tả ba DAG theo tầng (nay đã thay bằng pipeline theo thực thể); hướng dẫn chạy hạ tầng còn ghi tệp cấu hình Spark/Trino chứa sẵn mật khẩu (nay đọc từ biến môi trường); hướng dẫn chung nhắc tới pool mặc định của Airflow (job nghiệp vụ hiện dùng pool `spark`). Khi có khác biệt, tài liệu kiến trúc này mô tả theo mã nguồn hiện tại.

---

## Phụ lục A — Danh mục bảng dữ liệu

| Bảng | Tầng | Grain | Khóa | Lịch sử | Phân vùng | Chế độ ghi |
|---|---|---|---|---|---|---|
| bronze.customers | Bronze | Một lần nạp của một khách hàng từ một nguồn | customer_key (không duy nhất) | Mọi lần nạp | Ngày nạp | Append |
| bronze.stores | Bronze | Một lần nạp của một cửa hàng | store_key (không duy nhất) | Mọi lần nạp | Ngày nạp | Append |
| bronze.products | Bronze | Một lần nạp của một SKU | product_key (không duy nhất) | Mọi lần nạp | Ngày nạp | Append |
| bronze.sales | Bronze | Một lần nạp của một dòng hàng | (order_number, line_item) (không duy nhất) | Mọi lần nạp | Ngày nạp | Append |
| silver.customers | Silver | Một phiên bản khách hàng | (customer_id, valid_from) | SCD2 | — | MERGE |
| silver.stores | Silver | Một phiên bản cửa hàng | (store_id, valid_from) | SCD2 | — | MERGE |
| silver.products | Silver | Một phiên bản SKU | (product_id, valid_from) | SCD2 | — | MERGE |
| silver.sales | Silver | Một dòng hàng | sales_line_id | SCD1 | Tháng ngày đặt | MERGE |
| quarantine.silver_rejects | Quarantine | Một dòng bị cách ly | Định danh hash bản gốc | Mọi lần cách ly | Ngày cách ly | Append |
| gold.dim_date | Gold | Một ngày | date_key | — | — | MERGE (upsert) |
| gold.dim_products | Gold | Một SKU | product_id | SCD1 | — | MERGE (upsert) |
| gold.dim_stores | Gold | Một cửa hàng | store_id | SCD1 | — | MERGE (upsert) |
| gold.dim_customers | Gold | Một khách hàng | customer_id | SCD1 | — | MERGE (upsert) |
| gold.fact_sales | Gold | Một dòng hàng | sales_line_id | SCD1, giữ giá đã chụp | Tháng ngày đặt | MERGE (gia tăng) |
| gold.agg_customer_segment | Gold | Một khách hàng | customer_id | Tính lại mỗi lần chạy | — | MERGE (upsert) |
| audit.etl_run_log | Audit | Một bảng đích × một lần chạy job | batch_id + bảng đích | Append | — | Append |
| audit.dq_check_results | Audit | Một kiểm tra × một bảng × một lần chạy | dq_check_id | Append | Ngày kiểm tra | Append |

Mọi bảng dùng Iceberg format v2 và được đăng ký trong cùng một REST Catalog: Spark truy cập qua catalog `lakehouse`, Trino qua catalog `iceberg`.

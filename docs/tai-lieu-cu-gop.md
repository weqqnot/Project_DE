# Tổng hợp tài liệu cũ (gom ngày 2026-12-10)

> File này gom **nguyên văn** mọi file `.md` trong `docs/` trước khi viết lại bộ tài liệu mới (`docs/01-...` đến `docs/11-...`).
> Mục đích: lưu lại để quyết định giữ / gộp / xoá. Link tương đối bên trong các phần có thể không còn đúng vì đã đổi chỗ.
> File gốc vẫn còn nguyên trong `docs/` cho tới khi có quyết định.

## Mục lục

| # | File gốc | Dòng | Sửa lần cuối |
|---|---|---|---|
| 1 | [`docs/architecture/technical-architecture.md`](#tl-1) | 1157 | Trang 2026-12-09 |
| 2 | [`docs/bao-cao-tai-khoan-phan-quyen.md`](#tl-2) | 53 | ngntrongnam24 2026-12-07 |
| 3 | [`docs/data-quality-dashboard-runbook.md`](#tl-3) | 97 | khoaii1604 2026-12-09 |
| 4 | [`docs/docker-compose-guide.md`](#tl-4) | 124 | Trang 2026-12-09 |
| 5 | [`docs/dung-may-moi.md`](#tl-5) | 584 | ngntrongnam24 2026-12-08 |
| 6 | [`docs/huong-dan-chay-ha-tang.md`](#tl-6) | 186 | Trang 2026-12-09 |
| 7 | [`docs/lenh-van-hanh-giam-sat.md`](#tl-7) | 231 | Trang 2026-12-09 |
| 8 | [`docs/luong-superset-chi-tiet.md`](#tl-8) | 238 | Trang 2026-12-05 |
| 9 | [`docs/ops-dashboard-guide.md`](#tl-9) | 195 | khoaii1604 2026-12-09 |
| 10 | [`docs/ops-dashboard-quickstart.md`](#tl-10) | 127 | khoaii1604 2026-12-09 |
| 11 | [`docs/platform/ban-do-ha-tang.md`](#tl-11) | 113 | ngntrongnam24 2026-12-08 |
| 12 | [`docs/platform/ban-giao/dataops-2026-12-08.md`](#tl-12) | 51 | ngntrongnam24 2026-12-08 |
| 13 | [`docs/platform/ban-giao/dataops-2026-12-09.md`](#tl-13) | 146 | ngntrongnam24 2026-12-08 |
| 14 | [`docs/platform/ban-giao/de-2026-12-08.md`](#tl-14) | 31 | ngntrongnam24 2026-12-08 |
| 15 | [`docs/platform/ban-giao/truong-nhom-2026-12-09.md`](#tl-15) | 67 | ngntrongnam24 2026-12-09 |
| 16 | [`docs/platform/bien-ban-dien-tap-khoi-phuc.md`](#tl-16) | 41 | ngntrongnam24 2026-12-06 |
| 17 | [`docs/platform/bien-ban-dien-tap-xu-ly-lai.md`](#tl-17) | 53 | (chưa commit) |
| 18 | [`docs/platform/bo-image-da-chot.md`](#tl-18) | 329 | ngntrongnam24 2026-12-08 |
| 19 | [`docs/platform/cau-hoi-van-dap.md`](#tl-19) | 113 | ngntrongnam24 2026-12-08 |
| 20 | [`docs/platform/danh-gia-va-lua-chon-image.md`](#tl-20) | 160 | ngntrongnam24 2026-12-06 |
| 21 | [`docs/platform/kien-thuc-data-platform.md`](#tl-21) | 643 | ngntrongnam24 2026-12-08 |
| 22 | [`docs/platform/nghiem-thu/01-hien-trang-va-baseline.md`](#tl-22) | 115 | ngntrongnam24 2026-12-08 |
| 23 | [`docs/platform/nghiem-thu/bao-cao-nghiem-thu-2026-12.md`](#tl-23) | 115 | ngntrongnam24 2026-12-08 |
| 24 | [`docs/platform/nghiem-thu/canh-bao-duoc-chap-nhan.md`](#tl-24) | 92 | Trang 2026-12-09 |
| 25 | [`docs/platform/pham-vi-va-ke-hoach-data-platform.md`](#tl-25) | 220 | ngntrongnam24 2026-12-07 |
| 26 | [`docs/platform/runbook-ha-tang.md`](#tl-26) | 123 | ngntrongnam24 2026-12-08 |
| 27 | [`docs/platform/runbook-xu-ly-lai.md`](#tl-27) | 239 | Trang 2026-12-09 |
| 28 | [`docs/platform/stack-thu.md`](#tl-28) | 68 | ngntrongnam24 2026-12-08 |
| 29 | [`docs/platform/van-hanh-platform.md`](#tl-29) | 287 | Trang 2026-12-09 |
| 30 | [`docs/review/danh-gia-ha-tang-2026-12.md`](#tl-30) | 136 | ngntrongnam24 2026-12-06 |
| 31 | [`docs/tong-hop-loi-va-cach-fix.md`](#tl-31) | 112 | Trang 2026-12-05 |
| 32 | [`docs/xac-thuc-trino.md`](#tl-32) | 255 | ngntrongnam24 2026-12-07 |

---

<a id="tl-1"></a>

# [1] `docs/architecture/technical-architecture.md`

_Sửa lần cuối: Trang 2026-12-09_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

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

<!-- HẾT `docs/architecture/technical-architecture.md` -->

---

<a id="tl-2"></a>

# [2] `docs/bao-cao-tai-khoan-phan-quyen.md`

_Sửa lần cuối: ngntrongnam24 2026-12-07_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Báo cáo tài khoản và phân quyền
Phạm vi: cấu hình tĩnh trong `docker-compose.yml`, `.env.example`, `infrastructure/` và tài liệu dự án.

> **Mật khẩu không được ghi vào tài liệu này.** Tài khoản lưu thông tin xác thực trong `.env`, kho bí mật của dịch vụ hoặc tệp mật khẩu Trino đã băm. Không thể đọc ngược các giá trị này từ cấu hình an toàn. Tệp `.env` có trong repo nhưng không được mở hoặc sao chép nội dung vào báo cáo.

## Tài khoản và quyền

| Dịch vụ | Tài khoản / cấu hình định danh | Địa chỉ truy cập | Quyền theo cấu hình | Thông tin mật khẩu |
|---|---|---|---|---|
| Airflow | `${AIRFLOW_ADMIN_USER}` (mẫu `.env.example` đặt tên là `admin`) | http://localhost:8083 | Tài khoản được tạo với role `Admin` | Lưu trong `.env` (`AIRFLOW_ADMIN_PASSWORD`); không ghi giá trị |
| Superset | `${SUPERSET_ADMIN_USER}` (mẫu `.env.example` đặt tên là `admin`) | http://localhost:8088 | Tài khoản quản trị Superset | Lưu trong `.env` (`SUPERSET_ADMIN_PASSWORD`); không ghi giá trị |
| Trino | `hocvien` | https://localhost:8082/ui/; CLI/API HTTPS trên cổng host `8082` | Người dùng thường: được đọc/ghi/xóa trên catalog `iceberg`, chỉ đọc `oracle` và `system` theo `rules.json` | Hash bcrypt trong `infrastructure/trino/.auth/files/password.db`; mật khẩu gốc không thể suy ra từ hash |
| Trino | `superset_service` | Nội bộ: `trino:8443`; dùng bởi kết nối SQL Lab của Superset | Chỉ đọc `iceberg`; không được truy cập `oracle`; chỉ đọc `system` | Hash bcrypt; mật khẩu cho kết nối được đặt thủ công trong cấu hình kết nối Superset. Không ghi giá trị |
| Trino | `airflow_service` | Nội bộ: `trino:8443`; được Airflow/proxy sử dụng | Chỉ đọc `iceberg`; không được truy cập `oracle`; chỉ đọc `system` | Hash bcrypt và biến `TRINO_AIRFLOW_PASSWORD` trong `.env`; không ghi giá trị |
| Oracle | `SYS` / `SYSTEM` (mật khẩu khởi tạo do image Oracle quản lý) | `localhost:1521` | Tài khoản quản trị database; cấu hình truyền `ORACLE_PASSWORD` cho image. Trạng thái và quyền runtime chưa được xác minh | Lưu trong `.env` (`ORACLE_PASSWORD`); không ghi giá trị |
| Oracle | `${ORACLE_APP_USER}` (mẫu `.env.example` đặt tên là `lakehouse`) | `localhost:1521` | Tài khoản ứng dụng được dùng bởi pipeline và catalog Trino để kết nối Oracle; quyền chi tiết trong Oracle runtime chưa được xác minh từ cấu hình tĩnh | Lưu trong `.env` (`ORACLE_APP_USER_PASSWORD`); không ghi giá trị |
| PostgreSQL | `${POSTGRES_USER}` (mẫu `.env.example` đặt tên là `postgres`) | `localhost:${POSTGRES_HOST_PORT:-5432}` | Tài khoản khởi tạo/superuser của PostgreSQL; dùng để tạo các database và role ứng dụng | Lưu trong `.env` (`POSTGRES_PASSWORD`); không ghi giá trị |
| PostgreSQL | `airflow` | Nội bộ: `postgres:5432` | Owner database `airflow` | Lưu trong `.env` (`AIRFLOW_DB_PASSWORD`); không ghi giá trị |
| PostgreSQL | `superset` | Nội bộ: `postgres:5432` | Owner database `superset` | Lưu trong `.env` (`SUPERSET_DB_PASSWORD`); không ghi giá trị |
| PostgreSQL | `iceberg` | Nội bộ: `postgres:5432` | Owner database `iceberg_catalog_lakehouse` | Lưu trong `.env` (`ICEBERG_CATALOG_DB_PASSWORD`); không ghi giá trị |
| MinIO | `${MINIO_ROOT_USER}` | Console: http://localhost:9001; API: http://localhost:9000 | Quản trị MinIO; chỉ nên dùng cho quản trị/khởi tạo | Lưu trong `.env` (`MINIO_ROOT_PASSWORD`); không ghi giá trị |
| MinIO | `${MINIO_APP_ACCESS_KEY}` | API: http://localhost:9000 | Policy `lakehouse-rw`: liệt kê bucket; đọc, ghi, xóa object và thao tác multipart trong bucket cấu hình. Không quản trị IAM hoặc tạo/xóa bucket | Secret trong `.env` (`MINIO_APP_SECRET_KEY`); không ghi giá trị |
| Valkey/Redis | Không có username riêng được cấu hình | Chỉ nội bộ Docker; không publish cổng host | Xác thực bằng mật khẩu dùng chung (`requirepass`) | Lưu trong `.env` (`REDIS_PASSWORD`); không ghi giá trị |

## Danh sách biến chứa thông tin xác thực

Các biến sau được khai báo/được tham chiếu trong cấu hình. Tên biến không phải là mật khẩu:

- Airflow: `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_DB_PASSWORD`, `TRINO_AIRFLOW_PASSWORD`, `AIRFLOW__WEBSERVER__SECRET_KEY`, `AIRFLOW__CORE__FERNET_KEY`.
- Superset: `SUPERSET_ADMIN_USER`, `SUPERSET_ADMIN_PASSWORD`, `SUPERSET_DB_PASSWORD`, `SUPERSET_SECRET_KEY`.
- Trino: tài khoản trong `password.db` (hash bcrypt); shared secret nội bộ trong `trino.env`.
- Oracle: `ORACLE_APP_USER`, `ORACLE_APP_USER_PASSWORD`, `ORACLE_PASSWORD`.
- PostgreSQL: `POSTGRES_USER`, `POSTGRES_PASSWORD`, `ICEBERG_CATALOG_DB_PASSWORD`.
- MinIO: `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `MINIO_APP_ACCESS_KEY`, `MINIO_APP_SECRET_KEY`.
- Valkey/Redis: `REDIS_PASSWORD`.

## Giới hạn của kết quả

- Đây là rà soát cấu hình và tài liệu, không phải danh sách người dùng đang hoạt động lấy trực tiếp từ database hoặc giao diện quản trị. Vì vậy chưa xác nhận tài khoản đã bị xóa/vô hiệu hóa, mật khẩu hiện tại có đăng nhập được hay quyền runtime có bị sửa thủ công không.
- `.env.example` chỉ cung cấp giá trị mẫu. Giá trị runtime do `.env` quyết định; tên user được khai báo bằng biến môi trường có thể khác tên mẫu.
- Quyền Oracle chi tiết và danh sách tài khoản người dùng trong Airflow/Superset cần kiểm tra trực tiếp trong dịch vụ để xác nhận trạng thái hiện tại.
- Cấu hình Trino ghi rõ nếu xóa `access-control.properties` thì Trino quay về `allow-all`; cần giữ file phân quyền này khi vận hành.

## Nguồn trong repo

- `docker-compose.yml`
- `.env.example`
- `infrastructure/trino/etc/rules.json`
- `infrastructure/trino/etc/access-control.properties`
- `infrastructure/trino/init-auth.sh`
- `infrastructure/postgres/init/01-init-databases.sh`
- `infrastructure/minio/init-minio.sh`
- `docs/xac-thuc-trino.md`

<!-- HẾT `docs/bao-cao-tai-khoan-phan-quyen.md` -->

---

<a id="tl-3"></a>

# [3] `docs/data-quality-dashboard-runbook.md`

_Sửa lần cuối: khoaii1604 2026-12-09_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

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

<!-- HẾT `docs/data-quality-dashboard-runbook.md` -->

---

<a id="tl-4"></a>

# [4] `docs/docker-compose-guide.md`

_Sửa lần cuối: Trang 2026-12-09_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Hướng dẫn cấu hình `docker-compose.yml`

File này giải thích ý nghĩa các trường (field) được dùng trong `docker-compose.yml` ở root project, và cách từng service trong hạ tầng lakehouse được khai báo.

> Muốn biết **mỗi service để làm gì, đáp ứng hạng mục nào của đề bài, bỏ đi thì sao**: đọc [`platform/ban-do-ha-tang.md`](platform/ban-do-ha-tang.md) trước. File này là phần chi tiết kỹ thuật.

## 1. Ý nghĩa các trường cấu hình chung

### 1.1. Các khối top-level

| Khối | Ý nghĩa |
|---|---|
| `networks` | Khai báo (các) mạng ảo mà container sẽ tham gia. Container cùng network gọi được nhau qua **tên service** (DNS nội bộ của Docker), ví dụ `http://minio:9000`. |
| `volumes` | Khai báo các **named volume** — vùng lưu trữ do Docker quản lý, tồn tại độc lập với vòng đời container. Dùng cho dữ liệu cần giữ lại khi container bị xoá/tạo lại (data của Oracle, MinIO, Postgres...). |
| `services` | Danh sách các container sẽ được tạo. Mỗi key con (`oracle-db`, `minio`, `postgres`, ...) là một service/container riêng. |

### 1.2. Các trường trong mỗi service

| Trường | Ý nghĩa |
|---|---|
| `image` | Image Docker sẽ dùng để tạo container, dạng `<repo>:<tag>`. Tag được ghi thẳng trong compose (ví dụ `gvenzl/oracle-xe:21-slim`) vì version còn bị ghim ở Dockerfile và `spark-defaults.conf` — nâng version phải sửa đồng bộ các chỗ đó. |
| `container_name` | Tên cố định đặt cho container (thay vì tên tự sinh của Docker), giúp dễ gọi `docker logs <tên>`, `docker exec <tên>`. |
| `restart` | Chính sách tự khởi động lại container. `unless-stopped`: tự restart khi container bị crash hoặc Docker daemon khởi động lại, **trừ khi** người dùng chủ động `docker stop`. Không đặt ở các service "init" (chạy 1 lần rồi tắt) vì không cần restart. |
| `command` | Override lệnh mặc định (`CMD`) của image. Dùng khi image là generic và cần chỉ định rõ nó chạy ở mode nào (ví dụ MinIO cần biết chạy `server /data`). |
| `entrypoint` | Override `ENTRYPOINT` của image — lệnh gốc sẽ thực thi khi container start. Dùng kết hợp với `command` khi cần chạy một script/chuỗi lệnh tuỳ biến (ví dụ các bước init của Airflow, Superset). |
| `environment` | Biến môi trường truyền vào trong container, dùng để cấu hình hành vi của ứng dụng (user/password, connection string, mode chạy...). Giá trị `${...}` được compose thay thế bằng giá trị tương ứng trong file `.env`. |
| `ports` | Mapping cổng dạng `"<cổng trên máy host>:<cổng trong container>"`. Chỉ cổng bên trái là có thể đổi tự do (sửa trực tiếp trong compose); cổng bên phải là cổng mà ứng dụng lắng nghe trong container, cố định theo image. |
| `volumes` | Mount dữ liệu vào container, hai dạng dùng trong file này: <br>• **Named volume**: `oracle_data:/opt/oracle/oradata` — Docker tự quản lý, không map ra thư mục cụ thể trên host. <br>• **Bind mount**: `./infrastructure/spark/conf:/opt/bitnami/spark/conf` — map trực tiếp thư mục trên host vào container, dùng để nạp file config/script mình tự viết. |
| `depends_on` | Khai báo thứ tự khởi động giữa các service. Có 2 dạng điều kiện (`condition`) dùng trong file này: <br>• `service_healthy`: chờ service phụ thuộc có healthcheck trả "healthy" rồi mới start (không chỉ chờ container "running"). <br>• `service_completed_successfully`: chờ service phụ thuộc (dạng job chạy-một-lần) **thoát với exit code 0** rồi mới start — dùng cho các bước init (`airflow-init`, `superset-init`). |
| `healthcheck` | Lệnh Docker tự chạy định kỳ bên trong container để xác định service đã "sẵn sàng" hay chưa (không chỉ là "process đang chạy"). Gồm: <br>• `test`: lệnh kiểm tra, exit code 0 = healthy. <br>• `interval`: khoảng cách giữa 2 lần check. <br>• `timeout`: thời gian tối đa chờ 1 lần check. <br>• `retries`: số lần fail liên tiếp tối đa trước khi coi là "unhealthy". <br>• `start_period`: thời gian "ân hạn" sau khi container start, fail trong giai đoạn này chưa tính vào `retries` (dành cho service khởi động chậm). |
| `networks` (trong service) | Service tham gia network nào trong số các network đã khai báo ở top-level. Tất cả service ở đây đều dùng chung `lakehouse_net` để có thể gọi nhau qua tên service. |
| `user` | Chỉ định UID:GID chạy process trong container, thay vì dùng user mặc định của image. Dùng cho Airflow (`50000:0`) để file ghi ra (`dags/`, `logs/`...) có quyền sở hữu khớp với user trên host, tránh lỗi permission. |
| `&anchor` / `*anchor` (YAML anchor/alias) | Cú pháp YAML thuần (không riêng của Compose): `&airflow-common-env` đặt tên cho một block, `*airflow-common-env` tái sử dụng lại chính block đó ở service khác — tránh phải lặp lại cùng một đoạn `environment` ở nhiều service (3 service Airflow, 2 service Superset). |

`.env` chỉ chứa **bí mật** (user/password/secret key) — các giá trị `${TÊN_BIẾN}` còn lại trong compose được Docker Compose đọc từ file này. Image tag, port, tên DB, bucket... ghi thẳng trong `docker-compose.yml`.

## 2. Các service trong hạ tầng

### 2.1. `oracle-db`
Database Oracle XE — đóng vai trò hệ nguồn OLTP mẫu để các pipeline ingest (Spark/Airflow) đọc dữ liệu đưa vào lakehouse.
- Image `gvenzl/oracle-xe:21-slim` dùng nguyên bản. Alert log có vài lỗi nội bộ của XE trong container (ORA-00800, ORA-00600 `OSDEP_INTERNAL`), không ảnh hưởng ingestion; xem `docs/platform/nghiem-thu/canh-bao-duoc-chap-nhan.md`.
- `stop_grace_period: 60s`: Docker Desktop mặc định chỉ chờ khoảng 3 s rồi kill, Oracle cần thời gian `shutdown immediate`.
- `healthcheck` dùng chính script `healthcheck.sh` có sẵn trong image `gvenzl/oracle-xe`.
- Bảng nguồn không tự tạo khi container khởi động: nạp 4 bảng mẫu theo [dung-may-moi.md](dung-may-moi.md) mục 7.1.
- Volume `oracle_data` giữ lại datafile của Oracle qua các lần restart container.

### 2.2. `minio`
Object storage tương thích S3, đóng vai trò **warehouse layer** vật lý cho Iceberg (nơi lưu data file + metadata file thực tế). Dùng image `bitnamilegacy/minio` (image gốc `minio/minio`/`minio/mc` trên Docker Hub đã bị MinIO Inc. khoá pull công khai).
- Không cần khai báo `command` — entrypoint của image Bitnami tự chạy MinIO server với cổng mặc định 9000 (API) và 9001 (console).
- Bucket `lakehouse` do `minio-init` tạo (`mc mb --ignore-existing`, theo `MINIO_APP_BUCKETS`), cùng lúc bật versioning, ILM và tạo user ứng dụng.
- `MINIO_BROWSER: "on"`: image Bitnami **mặc định tắt web console** (`MINIO_BROWSER=off`, khác hành vi image gốc) — không set biến này thì cổng 9001 vẫn mở nhưng trả về rỗng (empty reply), không có UI.
- `healthcheck` dùng `mc ready local` — `mc` có sẵn trong image Bitnami, hiểu alias đặc biệt `local` để tự kiểm tra chính MinIO đang chạy trong cùng container.
- Volume mount vào `/bitnami/minio/data` (đường dẫn data mặc định của image Bitnami, khác với image gốc dùng `/data`).

> Lưu ý lịch sử: thiết kế ban đầu có 1 service `mc` riêng chạy script `create-buckets.sh` để tạo bucket, dùng image `minio/minio` + `minio/mc` chính thức. Giữa năm 2025, MinIO Inc. khoá quyền pull công khai với cả 2 image này (Docker Hub, quay.io, và cả file binary tải trực tiếp đều bị chặn) — đã đổi sang `bitnamilegacy/minio` (image Bitnami lưu các version cũ, maintain bởi Broadcom) và bỏ hẳn service `mc` vì image mới tự tạo bucket được.

### 2.3. `postgres`
Database quan hệ dùng làm **metadata store chung** cho 3 thành phần: metadata DB của Airflow, metadata DB của Superset, và backend JDBC của Iceberg REST Catalog — mỗi thành phần có DB/user riêng (`airflow`, `superset`, `iceberg_catalog_lakehouse`; password lấy từ `.env`), tạo bởi script init trong `./infrastructure/postgres/init`.
- `healthcheck` dùng `pg_isready`, các service phụ thuộc Postgres đều chờ `service_healthy`.

### 2.4. `iceberg-rest`
Iceberg REST Catalog — service trung gian quản lý **metadata của table Iceberg** (schema, snapshot, partition...), được Spark và Trino cùng gọi tới để biết cấu trúc/đọc-viết table.
- Biến `CATALOG_*` được image đổi thành catalog property (`CATALOG_S3_PATH__STYLE__ACCESS` → `s3.path-style-access`). `CATALOG_CATALOG__IMPL=...JdbcCatalog`: lưu catalog trong Postgres thay vì trong bộ nhớ.
- `CATALOG_URI`: connection string tới DB `iceberg_catalog_lakehouse` trên Postgres (tạo bởi `infrastructure/postgres/init/01-init-databases.sh`).
- `CATALOG_WAREHOUSE`: đường dẫn S3 gốc (`s3://lakehouse/`) nơi data file thực tế được ghi — chính là bucket do `minio-init` tạo. Spark/Trino không cần khai báo lại warehouse vì location của table do server cấp.
- `CATALOG_IO__IMPL` + `CATALOG_S3_*` + khối `x-s3-env` (`AWS_*`): server tự ghi `metadata.json` lên MinIO nên cần cấu hình S3 riêng. Endpoint `/v1/config` của image trả về rỗng, tức không đẩy cấu hình S3 xuống client — Spark và Trino vẫn phải có `s3.endpoint`/`path-style-access` của mình.
- Phải chờ cả `postgres` (có DB để lưu catalog) và `minio` (bucket đã tồn tại) healthy.

### 2.5. `spark-master` / `spark-worker`
Cluster Spark ở mode tối giản (1 master + 1 worker), dùng để chạy job đọc/transform/viết dữ liệu vào table Iceberg qua REST catalog ở trên. Dùng image **chính thức** `apache/spark:3.5.5` (Apache Software Foundation publish, không bị khoá pull như Bitnami/MinIO), build thêm qua `infrastructure/spark/Dockerfile` thành image `lakehouse-spark:3.5.5`.
- Không dùng `SPARK_MODE` như Bitnami — image chính thức không có entrypoint tự detect master/worker, nên `command:` gọi thẳng `spark-class org.apache.spark.deploy.master.Master` (hoặc `...worker.Worker`) kèm flag `--host` (master) hay `--cores 2 --memory 2G` (worker), và địa chỉ master `spark://spark-master:7077` được truyền thẳng làm tham số cuối của `spark-worker`.
- `spark-defaults.conf` là cấu hình phía client, chỉ mount vào container Airflow (nơi chạy `spark-submit`, qua `SPARK_CONF_DIR`); master/worker không đọc nó nên không mount. Executor nhận conf từ driver.
- `spark-worker` có khối `x-s3-env`: executor là process con của worker nên kế thừa `AWS_*`, S3FileIO đọc credential/region từ đó. `spark-worker` mount thêm `./data` vì job bronze CSV đọc file local trên executor.
- **`infrastructure/spark/Dockerfile`**: image gốc `apache/spark:3.5.5` chạy Ubuntu 20.04 kèm Python 3.8 mặc định, trong khi driver Spark (chạy từ container Airflow, deploy-mode `client`) dùng Python 3.12 — PySpark bắt buộc driver/executor phải khớp **minor version** Python, nếu không sẽ lỗi `PYTHON_VERSION_MISMATCH`. Dockerfile này build thêm Python 3.12 từ source (tải trực tiếp từ python.org, không dùng PPA deadsnakes vì từng gặp PPA resolve nhầm gói không liên quan trên Ubuntu 20.04) và cài vào `/usr/local/bin/python3.12`.
- Chỉ build Python vào image là **chưa đủ** — phải khai báo thêm Spark conf `spark.pyspark.python=/usr/local/bin/python3.12` ở phía job submit (xem `tests/dags/*.py`, dùng tham số `conf` của `SparkSubmitOperator`) để driver chỉ định đúng executable này cho executor dùng. PySpark **không tự đọc** biến môi trường `PYSPARK_PYTHON`/`spark.executorEnv.PYSPARK_PYTHON` đặt sẵn trong image executor — giá trị thực sự được dùng đến từ Spark conf `spark.pyspark.python` do driver truyền xuống lúc submit job.

### 2.6. `trino`
Trino chạy câu SQL cho Superset và người dùng trực tiếp. Hai catalog của dự án là `iceberg` để đọc bảng qua `iceberg-rest` và `oracle` để kiểm tra nguồn Oracle.
- Cấu hình catalog, JVM và node được mount từ `./infrastructure/trino/etc` vào `/etc/trino`. Credential không ghi trong file: catalog đọc `${ENV:AWS_ACCESS_KEY_ID}`, `${ENV:ORACLE_APP_USER}`... từ `environment` của container.
- `env_file` nạp shared secret, còn mount `/run/trino-auth` cấp tệp mã băm mật khẩu và chứng chỉ. Docker công bố HTTPS ở `localhost:8082`, còn Superset gọi `trino:8443`. [Hướng dẫn xác thực Trino](xac-thuc-trino.md)
- `depends_on.iceberg-rest.condition: service_healthy`: chờ REST catalog trả `200` ở `/v1/config` rồi mới start.

### 2.7. `airflow-init` / `airflow-webserver` / `airflow-scheduler`
Ba container cùng dùng 1 image Airflow (build qua `infrastructure/airflow/Dockerfile` thành `lakehouse-airflow:2.9.3`) nhưng đóng 3 vai trò khác nhau trong một cụm Airflow chạy `LocalExecutor`:
- **`infrastructure/airflow/Dockerfile`**: image gốc `apache/airflow:2.9.3` không có JVM — cần JVM để `spark-submit`/PySpark chạy được từ bên trong container Airflow (dùng `SparkSubmitOperator` với `deploy_mode=client`, tức tiến trình driver Spark chạy ngay trong container Airflow chứ không phải trên `spark-master`). Dockerfile cài thêm `openjdk-17-jre-headless` và pin `apache-airflow-providers-apache-spark`, `pyspark` (khớp version `3.5.5` với `spark-master`/`spark-worker` — xem mục 2.5).
- **`airflow-init`**: job chạy một lần — `airflow db migrate` (tạo schema trong Postgres) rồi `airflow users create` (tạo user admin). Không có `restart`, không expose port, chỉ chạy xong rồi thoát.
- **`airflow-webserver`**: chạy UI quản trị Airflow, expose cổng `8083` ra ngoài; có `healthcheck` gọi endpoint `/health`.
- **`airflow-scheduler`**: tiến trình lập lịch, quét `dags/` và kích hoạt task — không cần expose port vì không có giao diện riêng.
- `AIRFLOW__CORE__EXECUTOR=LocalExecutor`: chạy task trực tiếp trên máy chạy scheduler (không cần Celery/Redis) — phù hợp quy mô dev/demo.
- `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD: python3 /opt/airflow/config/render_db_conn.py`: thay vì ghép thẳng connection string trong YAML (`...@${AIRFLOW_DB_PASSWORD}@postgres...`), dùng cơ chế `_CMD` của Airflow để gọi script Python tự `urllib.parse.quote_plus` user/password trước khi build URI. Lý do: nếu `AIRFLOW_DB_PASSWORD` chứa ký tự URL-reserved (`@`, `:`...), ghép thẳng trong YAML sẽ làm vỡ connection string (lỗi thật đã gặp: `could not translate host name "...@postgres"`). Script chỉ đọc `AIRFLOW_DB_PASSWORD` từ env; user và tên DB (`airflow`) là hằng số trong script. Đây là nơi Airflow lưu toàn bộ metadata (DAG run, task instance, connection, variable...).
- Khối `x-airflow-common` dùng chung cho cả ba service qua `<<: *airflow-common`, gồm kết nối metadata, biến môi trường và các thư mục được mount.
- Cả 3 cùng mount `dags/`, `logs/`, `plugins/`, `config/` từ `./infrastructure/airflow/` — DAG viết ra ở đây sẽ được cả scheduler và webserver thấy.
- Webserver và scheduler đều đợi `airflow-init` thoát mã `0`. Scheduler còn đợi Iceberg REST qua healthcheck để sẵn sàng khi gọi job Spark.
- `airflow-init` tạo pool `spark` 1 slot (`airflow pools set spark 1 ...`): mọi task Spark (`pool="spark"` trong `plugins/dag_common.py`) chạy lần lượt vì worker chỉ có 2 core / 2G.

### 2.8. `superset-init` / `superset`
Hai container cùng image Superset (build qua `infrastructure/superset/Dockerfile` thành `lakehouse-superset:3.1.0`), mô hình init-job + service tương tự Airflow:
- **`infrastructure/superset/Dockerfile`**: image gốc `apache/superset:3.1.0` **không có sẵn driver kết nối Trino** (chỉ có `PyHive`, một driver khác không tương thích) — nếu dùng thẳng image gốc, tạo database connection kiểu Trino trong Superset UI sẽ báo lỗi `Could not load database driver: TrinoEngineSpec`. Dockerfile cài thêm `trino` và `sqlalchemy-trino` (pin phiên bản) để đăng ký đúng dialect SQLAlchemy cho Trino, và thêm `exec` trước `gunicorn` để Superset tắt êm khi dừng stack.
- **`superset-init`**: chạy `superset db upgrade` (tạo/migrate schema metadata của Superset trong Postgres), `superset fab create-admin` (tạo user admin), `superset init` (tạo role/permission mặc định). Chạy xong thì thoát.
- **`superset`**: service chạy thật, expose UI qua cổng `8088`, chỉ start sau khi `superset-init` hoàn tất thành công.
- `DATABASE_*`: các biến mà image Superset dùng để tự sinh connection string tới Postgres (DB `superset`) cho metadata của chính Superset — khác với các connection mà người dùng sẽ khai báo trong UI để Superset query dữ liệu qua Trino.
- **Quan trọng**: `SUPERSET_DB_PASSWORD` (giá trị gán cho `DATABASE_PASSWORD`) **không được chứa ký tự URL-reserved** (`@ : / ? #`...). Khác với Airflow, lỗi này không vá được bằng cách custom `superset_config.py` — Alembic (công cụ migrate của Superset) tự ghép lại connection string ở bước `db upgrade` theo cách riêng, không đi qua config override của mình, nên vẫn vỡ URI dù đã override đúng ở file config. Giải pháp triệt để là chọn password không có ký tự đặc biệt cho riêng biến này.
- `superset_config.py`: mount `./infrastructure/superset` vào `/app/pythonpath` (đã nằm trong `PYTHONPATH` của image) nên Superset tự nạp file này, không cần biến `SUPERSET_CONFIG_PATH`. File chứa các override cấu hình nâng cao (secret key, feature flag...).
- Cả hai cùng dùng named volume `superset_home` để giữ lại các dữ liệu runtime Superset tự sinh ra (cache, asset...).

### 2.9. Mailpit và Superset Reports

- `mailpit` nhận SMTP nội bộ ở cổng `1025`. Máy Windows mở hộp thư thử tại `http://localhost:8025`.
- `redis` chuyển việc cho Celery. `superset-worker` đợi Superset, Redis và Mailpit. `superset-beat` đưa công việc vào hàng đợi theo lịch.
- Luồng SQL Lab truy vấn trực tiếp qua Trino, không cần Redis, worker hay beat. Mailpit còn nhận email DAG lỗi của Airflow.
- Ba service Redis, worker và beat chỉ phục vụ Superset Alerts & Reports. Script tạo alert của DataOps đã bị xoá ở merge `f161199`. Platform đang hỏi DataOps còn dùng không; nếu không sẽ gỡ cả ba ([bàn giao DataOps mục 8](platform/ban-giao/dataops-2026-12-09.md)).

## 3. Thứ tự khởi động tổng quát

```
postgres → airflow-init → airflow-webserver
postgres → airflow-init → airflow-scheduler ← iceberg-rest khỏe
postgres → superset-init → superset
postgres khỏe + minio khỏe → iceberg-rest khỏe → trino
spark-master → spark-worker
superset khỏe + redis khỏe + mailpit đã chạy → superset-worker → superset-beat
```

Compose dùng `depends_on` để khởi động các dịch vụ phụ thuộc theo thứ tự. Trạng thái Spark worker cần kiểm tra ở Spark Master UI. Với nhóm báo cáo, beat còn có phụ thuộc riêng vào healthcheck Redis.

<!-- HẾT `docs/docker-compose-guide.md` -->

---

<a id="tl-5"></a>

# [5] `docs/dung-may-moi.md`

_Sửa lần cuối: ngntrongnam24 2026-12-08_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Dựng hạ tầng Lakehouse trên máy mới (Windows) — làm theo từng bước

> Dành cho người **lần đầu** dựng hệ thống. Làm lần lượt từ bước 0 đến bước 12, **không bỏ bước**.
> Mỗi bước có 4 phần: **Để làm gì** · **Làm** · **Đúng khi thấy** · **Nếu lỗi**.
> Mọi lệnh chạy trong **PowerShell**, tại thư mục chứa `docker-compose.yml`, trừ khi bước đó ghi khác.

---

## Bước 0. Trước khi bắt đầu

**Sau khi làm xong, em có:**
- Một "nhà máy dữ liệu" mini gồm 19 chương trình chạy trong Docker.
- Dữ liệu mẫu đi qua 3 tầng: **Bronze** (thô) → **Silver** (sạch) → **Gold** (sẵn để báo cáo).
- Truy vấn được dữ liệu bằng SQL trên trình duyệt (Superset).

**Cần chuẩn bị:**

| Thứ cần | Tối thiểu |
|---|---|
| RAM máy | 12 GB (khuyến nghị 16 GB: máy 12 GB phải dùng swap khi chạy pipeline, log có cảnh báo swap; xem `docs/platform/van-hanh-platform.md` mục 2.2) |
| Ổ đĩa còn trống | 40 GB |
| Thời gian | Khoảng 1–2 giờ (lần đầu phải tải khoảng 18 GB image) |
| Mạng Internet | Có, để tải phần mềm và image |

**Lưu ý quan trọng:** mỗi máy chỉ chạy được **một** bộ hạ tầng này, vì tên container và cổng đã được cố định. Nếu máy đã từng chạy một bộ ở thư mục khác, vào thư mục đó và gỡ container của nó:

```powershell
docker compose down
```

Lệnh này **giữ nguyên dữ liệu**. Chỉ `docker compose stop` thì **chưa đủ**: container đã dừng vẫn giữ tên, nên bộ mới không tạo được container.

Muốn hiểu từng thành phần là gì, đọc `docs/platform/kien-thuc-data-platform.md`. Tài liệu này chỉ hướng dẫn **làm**.

---

## Bước 1. Cài phần mềm

**Để làm gì:** cài 3 công cụ mà các bước sau cần dùng.

**Làm:**
1. Cài **Git for Windows**: https://git-scm.com/install/windows
2. Cài **Docker Desktop**: https://docs.docker.com/desktop/setup/install/windows-install/
   - Khi cài, chọn **WSL 2** (không chọn Hyper-V).
   - Cài xong, mở Docker Desktop và đợi tới khi góc dưới hiện **Engine running**.
3. Cài **Python 3** (dùng để chạy script kiểm tra): https://www.python.org/downloads/
   - Khi cài, **tích ô "Add python.exe to PATH"**.
4. Mở **PowerShell mới**, rồi chạy từng lệnh:

```powershell
git --version
docker compose version
python --version
docker info --format '{{.OSType}}'
```

**Đúng khi thấy:** 3 dòng đầu in ra số phiên bản; dòng cuối in `linux`.

**Nếu lỗi:**
- `Cannot connect to the Docker daemon`: Docker Desktop chưa chạy. Mở nó, đợi **Engine running**, rồi chạy lại.
- `python` không được nhận ra: cài lại Python và tích ô **Add to PATH**, rồi mở PowerShell mới.

---

## Bước 2. Cấp RAM cho Docker

**Để làm gì:** mặc định Docker có thể lấy quá ít hoặc quá nhiều RAM. Bước này đặt một con số vừa đủ để hệ thống chạy ổn mà Windows không bị đơ.

**Làm:**
1. Chọn con số theo RAM máy em:

| RAM máy | Ghi `memory=` |
|---|---|
| 12 GB | `8GB` |
| 16 GB | `12GB` |
| Từ 20 GB trở lên | `12GB` |

   Quy tắc: lấy **RAM máy trừ 4 GB**, nhưng **không quá 12 GB**.

2. Mở file cấu hình bằng Notepad (Notepad sẽ hỏi tạo file mới, bấm **Yes**):

```powershell
notepad "$env:USERPROFILE\.wslconfig"
```

3. Dán nội dung sau, đổi `8GB` thành con số ở bảng trên, rồi **lưu file**:

```ini
[wsl2]
memory=8GB
swap=4GB
```

4. Tắt hẳn Docker và WSL, rồi bật lại (chỉ bấm Restart thì cấu hình **không** được áp dụng):

```powershell
docker desktop stop
wsl --shutdown
docker desktop start
```

5. Đợi khoảng 1 phút, rồi kiểm tra:

```powershell
docker info --format '{{.MemTotal}}'
```

**Đúng khi thấy:** một số gần bằng con số em đặt, tính bằng byte. Ví dụ đặt 8GB thì thấy khoảng `8300000000`.

**Nếu lỗi:** lệnh `docker desktop` không tồn tại (Docker Desktop bản cũ): tắt Docker Desktop bằng tay, chạy `wsl --shutdown`, rồi mở lại Docker Desktop.

---

## Bước 3. Lấy code về máy

**Để làm gì:** tải toàn bộ code của dự án về máy em.

**Làm:**

```powershell
New-Item -ItemType Directory -Path C:\repo -Force | Out-Null
Set-Location C:\repo
git clone --branch ngntrongnam https://github.com/weqqnot/Project_DE.git
Set-Location C:\repo\Project_DE
git log --oneline -1
```

**Đúng khi thấy:** dòng cuối in ra một mã commit (ví dụ `9b86b51 ...`). **Chép mã này lại** để báo nhóm em đã dựng bản nào.

**Nếu lỗi:**
- `already exists`: thư mục đã có bản clone cũ. Clone vào thư mục khác, hoặc dùng luôn bản cũ sau khi chạy `git pull`.
- Từ bước này về sau, **mọi lệnh đều chạy trong `C:\repo\Project_DE`**.

---

## Bước 4. Tạo file cấu hình `.env`

**Để làm gì:** file `.env` chứa mật khẩu và các cài đặt riêng của máy em. File này **không bao giờ được đưa lên git**; git đã được cấu hình để tự bỏ qua nó.

**Làm:**
1. Tạo `.env` từ file mẫu:

```powershell
Copy-Item .env.example .env
```

2. Sinh **Fernet key**. Đây là khoá để Airflow mã hoá mật khẩu nó lưu; thiếu khoá này thì hệ thống không chạy.

```powershell
python -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

   Lệnh in ra một chuỗi dài, ví dụ `kX3v...Q8=`. **Copy chuỗi đó.**

3. Mở `.env`:

```powershell
notepad .env
```

4. Tìm dòng `AIRFLOW__CORE__FERNET_KEY=`, dán chuỗi vừa copy vào **ngay sau dấu `=`**, rồi **lưu file**. Ví dụ:

```dotenv
AIRFLOW__CORE__FERNET_KEY=kX3v...Q8=
```

5. Các mật khẩu khác trong `.env` (`change...`) dùng được ngay cho máy thử nghiệm. Nếu muốn đổi, đổi **trước bước 6**: đổi sau khi đã chạy thì phải làm thêm các bước khác.

**Đúng khi thấy:** lệnh sau chạy xong mà **không in gì**:

```powershell
docker compose config --quiet
```

**Nếu lỗi:**
- `Thieu AIRFLOW__CORE__FERNET_KEY`: chưa dán key, hoặc chưa lưu file `.env`.
- Mật khẩu `SUPERSET_DB_PASSWORD` không được chứa các ký tự `@ : / ? #`.

---

## Bước 5. Tạo chứng chỉ và tài khoản Trino

**Để làm gì:** Trino là "cửa" để đọc dữ liệu bằng SQL. Cửa này có khoá:
- **Chứng chỉ** để kết nối được mã hoá (HTTPS).
- **Tài khoản và mật khẩu** để biết ai đang truy cập.

Bước này tạo 3 tài khoản:

| Tài khoản | Ai dùng |
|---|---|
| `hocvien` | Em, khi tự gõ SQL |
| `superset_service` | Superset (trang web truy vấn) |
| `airflow_service` | Airflow (gửi báo cáo hằng ngày) |

**Làm:**
1. Chạy cả khối sau. Lần đầu, Docker sẽ tải một image nhỏ.

```powershell
$trinoFolder = Join-Path (Get-Location).Path 'infrastructure\trino'
$authFolder = Join-Path $trinoFolder '.auth'
New-Item -ItemType Directory -Force $authFolder | Out-Null
$authMount = "type=bind,source=$authFolder,target=/work"
$scriptMount = "type=bind,source=$trinoFolder\init-auth.sh,target=/init-auth.sh,readonly"
docker run --rm -it --user 1000:1000 --mount $authMount --mount $scriptMount --entrypoint sh httpd:2.4.71 /init-auth.sh hocvien superset_service airflow_service
```

2. Lệnh sẽ hỏi mật khẩu **3 lần**, lần lượt cho `hocvien`, `superset_service`, `airflow_service`.
   - Mỗi lần hỏi `New password:` thì gõ mật khẩu, Enter, rồi gõ lại một lần nữa.
   - Ký tự gõ vào **sẽ không hiện ra**; đó là bình thường.
   - **Ghi 3 mật khẩu này ra giấy hoặc trình quản lý mật khẩu.** Mất thì phải làm lại bước này.
   - Mật khẩu của `airflow_service` **không được chứa** dấu `"` hoặc `\`.

3. Mở `.env` (`notepad .env`), rồi lưu file sau khi sửa 2 dòng:
   - `TRINO_AIRFLOW_PASSWORD=`: thay phần sau dấu `=` bằng **mật khẩu của `airflow_service`**.
   - `TRINO_SUPERSET_PASSWORD=`: thay bằng **mật khẩu của `superset_service`** (bước 8 dùng). File `.env` tạo từ bản mẫu cũ không có dòng này thì thêm vào cuối file.

**Đúng khi thấy:** dòng cuối in `Trino authentication files are ready.`

**Nếu lỗi:**
- Bị dừng giữa chừng: chạy lại cả khối. Tài khoản đã tạo được giữ nguyên, script chỉ hỏi những tài khoản còn thiếu.
- Muốn đặt lại mật khẩu: xem `docs/xac-thuc-trino.md` mục 7.

---

## Bước 6. Bật toàn bộ hạ tầng

**Để làm gì:** tải image, build các phần riêng của dự án, rồi bật cả 19 chương trình.

**Làm:**

```powershell
docker compose up -d --build
```

Lần đầu lệnh này mất **20–40 phút**, vì phải tải khoảng 18 GB. Những lần sau chỉ mất vài phút.

Chạy xong, đợi thêm **3–5 phút** để các chương trình khởi động hẳn, rồi xem trạng thái:

```powershell
docker compose ps -a --format "table {{.Service}}\t{{.Status}}"
```

**Đúng khi thấy:**

| Service | Trạng thái đúng |
|---|---|
| `minio-init`, `airflow-init`, `superset-init`, `airflow-log-cleanup` | `Exited (0)`. Đây là các chương trình chạy **một lần** để chuẩn bị, xong thì tự tắt |
| Tất cả service còn lại (15 service) | `Up ... (healthy)` |

Nếu vài service còn ghi `(health: starting)`, đợi thêm 2 phút rồi chạy lại lệnh.

**Nếu lỗi:**
- `ports are not available ... 5432`: máy em có sẵn PostgreSQL cài trên Windows đang dùng cổng 5432. Mở `.env`, đổi `POSTGRES_HOST_PORT=5432` thành `POSTGRES_HOST_PORT=5433`, lưu file, rồi chạy lại `docker compose up -d`.
- Cổng khác bị chiếm (`port is already allocated`): xem `docs/platform/runbook-ha-tang.md` mục 1.
- `dependency failed to start: container trino is unhealthy`: lần đầu Trino khởi động hơi chậm. Đợi 1 phút rồi chạy lại `docker compose up -d`.
- `The container name ... is already in use`: máy còn container của một bộ cũ. Xem lưu ý ở bước 0.
- Một service `Exited (1)` hoặc `unhealthy`: xem lỗi bằng `docker compose logs --tail 50 <tên service>`, rồi tra `docs/platform/runbook-ha-tang.md`.

---

## Bước 7. Kiểm tra hạ tầng bằng một lệnh

**Để làm gì:** một script chỉ đọc, tự kiểm tra 13 điểm quan trọng: service, MinIO, catalog, Spark, Trino, phân quyền, Superset, sao lưu, chứng chỉ, RAM, log và Oracle nguồn.

**Làm:**

```powershell
python infrastructure/scripts/platform_check.py
```

**Đúng khi thấy:** mỗi dòng bắt đầu bằng `[PASS]`, trừ các mục sau là **bình thường trên máy mới**:
- **Mục 3, 5, 8** báo `FAIL`, vì chưa có namespace và bảng Gold. Các bảng này chỉ xuất hiện sau khi chạy pipeline ở bước 10.
- **Mục 13** (`Oracle nguon`) báo `FAIL ... thieu bang nguon`, vì Oracle trên máy mới còn trống: dữ liệu Oracle thật chỉ nằm trên máy DE (xem lưu ý ở bước 9). Sau bước 9.1 mục này PASS.

Sau bước 10, chạy lại lệnh này: phải đạt **13/13 PASS**.

Sau khi hạ tầng khỏe mạnh, có thể làm theo [hướng dẫn dựng Ops Dashboard](ops-dashboard-quickstart.md) để tạo datasets/charts trên Superset và ghi snapshot Docker metrics vào PostgreSQL local.

**Nếu lỗi:** mục nào FAIL thì đọc phần ghi chú cuối dòng của mục đó, rồi tra `docs/platform/runbook-ha-tang.md`.

---

## Bước 8. Nối Superset với Trino

**Để làm gì:** Superset là trang web để gõ SQL. Bước này chỉ cho Superset biết cách vào Trino.

**Cách nhanh (một lệnh):** script tự làm các mục 1–7 bên dưới, dùng mật khẩu `TRINO_SUPERSET_PASSWORD` trong `.env` (bước 5). Chạy lại nhiều lần vẫn an toàn. Chạy xong thì làm tiếp mục 8 để kiểm tra.

```powershell
python infrastructure/scripts/dang_ky_trino_superset.py --env-file .env
```

**Làm bằng tay** (khi không dùng script):
1. Lấy nội dung chứng chỉ, rồi copy **toàn bộ** chữ được in ra, kể cả 2 dòng `BEGIN` và `END`:

```powershell
Get-Content -Raw infrastructure/trino/.auth/files/tls/ca.crt
```

2. Mở http://localhost:8088 và đăng nhập. Tên đăng nhập và mật khẩu là giá trị của `SUPERSET_ADMIN_USER` và `SUPERSET_ADMIN_PASSWORD` trong `.env`.
3. Vào **Settings** (góc phải trên) → **Database Connections** → **+ Database**.
4. Ở danh sách, chọn **Trino**. Nếu không thấy, chọn **Other**.
5. Điền:
   - **Display name:** `Trino - Iceberg`
   - **SQLAlchemy URI:** `trino://superset_service@trino:8443/iceberg`
6. Mở tab **Advanced**:
   - **Security → Root certificate:** dán chứng chỉ đã copy ở bước 8.1.
   - **Security → Secure extra:** dán đoạn sau, rồi thay `MAT_KHAU_SUPERSET_SERVICE` bằng mật khẩu của `superset_service` ở bước 5:

```json
{"auth_method": "basic", "auth_params": {"username": "superset_service", "password": "MAT_KHAU_SUPERSET_SERVICE"}}
```

   - **SQL Lab:** tích **Expose database in SQL Lab**.
7. Bấm **Connect** (hoặc **Finish**).
8. Vào **SQL → SQL Lab**, chọn database `Trino - Iceberg`, gõ câu sau rồi bấm **Run**:

```sql
SELECT current_user
```

**Đúng khi thấy:** kết quả là `superset_service`.

**Nếu lỗi:**
- `certificate verify failed`: chứng chỉ dán thiếu dòng `BEGIN` hoặc `END`. Copy lại.
- `Authentication failed`: sai mật khẩu `superset_service`.

---

## Bước 9. Chuẩn bị dữ liệu mẫu

**Để làm gì:** pipeline đọc dữ liệu từ **2 nguồn**:
- **Oracle**: một cơ sở dữ liệu.
- **File CSV**: nằm trong thư mục `data/`.

Máy mới chưa có dữ liệu nào, nên bước này tạo **1 dòng mẫu ở mỗi nguồn** cho 4 bảng: khách hàng, cửa hàng, sản phẩm, đơn hàng. Dữ liệu mẫu là dữ liệu giả.

> **Dữ liệu thật (nhóm chốt ngày 08/12/2026, phương án C):** bộ dữ liệu Oracle thật chỉ nằm trên máy của DE, không có trong repo, và `.gitignore` cũng bỏ qua CSV trong `data/`. Máy khác **không dựng lại được** đúng số liệu của báo cáo: demo dữ liệu thật chạy trên máy DE. Máy khác dùng một trong hai cách:
> - 1 dòng mẫu mỗi nguồn như bước này (kiểm hạ tầng chạy thông).
> - Bộ dữ liệu thử có sẵn kết quả kỳ vọng và các dòng lỗi DQ cố ý, chạy trên stack thử riêng: `infrastructure/scripts/stack_thu.ps1 chuan-bi` rồi `bat`; đối soát bằng `infrastructure/scripts/doi_soat_du_lieu_thu.py`.
>
> Oracle không nằm trong sao lưu tự động (`pg-backup` chỉ sao lưu Postgres). Cách DE tự sao lưu: `docs/platform/van-hanh-platform.md` mục 5.

### 9.1. Tạo 4 bảng Oracle mẫu

Copy **cả khối** (từ dòng `@'` đầu tiên tới dòng `'@ | docker ...` cuối cùng), dán vào PowerShell rồi Enter:

```powershell
@'
WHENEVER OSERROR EXIT FAILURE
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = XEPDB1;
ALTER SESSION SET CURRENT_SCHEMA = LAKEHOUSE;

DECLARE
    table_count NUMBER;
BEGIN
    SELECT COUNT(*) INTO table_count
    FROM all_tables
    WHERE owner = 'LAKEHOUSE'
      AND table_name IN ('CUSTOMERS', 'STORES', 'PRODUCTS', 'SALES');
    IF table_count > 0 THEN
        RAISE_APPLICATION_ERROR(-20001, 'Source tables already exist');
    END IF;
END;
/

CREATE TABLE customers (
    "customer_key" NUMBER(10) PRIMARY KEY, "gender" VARCHAR2(20), "name" VARCHAR2(100),
    "city" VARCHAR2(80), "state_code" VARCHAR2(8), "state" VARCHAR2(80),
    "zip_code" VARCHAR2(16), "country" VARCHAR2(80), "continent" VARCHAR2(80),
    "birthday" DATE, "is_deleted" NUMBER(1), "updated_at" TIMESTAMP(6)
);
CREATE TABLE stores (
    "store_key" NUMBER(10) PRIMARY KEY, "country" VARCHAR2(80), "state" VARCHAR2(80),
    "square_meters" NUMBER(10,2), "open_date" DATE, "is_deleted" NUMBER(1),
    "updated_at" TIMESTAMP(6)
);
CREATE TABLE products (
    "product_key" NUMBER(10) PRIMARY KEY, "product_name" VARCHAR2(100), "brand" VARCHAR2(80),
    "color" VARCHAR2(40), "unit_cost_usd" NUMBER(18,2), "unit_price_usd" NUMBER(18,2),
    "subcategory_key" NUMBER(10), "subcategory" VARCHAR2(80), "category_key" NUMBER(10),
    "category" VARCHAR2(80), "is_deleted" NUMBER(1), "updated_at" TIMESTAMP(6)
);
CREATE TABLE sales (
    "order_number" VARCHAR2(30), "line_item" NUMBER(10), "order_date" DATE,
    "delivery_date" DATE, "customer_key" NUMBER(10), "store_key" NUMBER(10),
    "product_key" NUMBER(10), "quantity" NUMBER(10), "is_deleted" NUMBER(1),
    "updated_at" TIMESTAMP(6), PRIMARY KEY ("order_number", "line_item")
);

INSERT INTO customers VALUES (1, 'Female', 'Demo Oracle', 'Austin', 'TX', 'Texas',
    '78701', 'United States', 'North America', DATE '1990-01-10', 0, TIMESTAMP '2026-01-02 09:00:00');
INSERT INTO stores VALUES (1, 'United States', 'Texas', 100, DATE '2015-01-01',
    0, TIMESTAMP '2026-01-02 09:00:00');
INSERT INTO products VALUES (1, 'Demo Mouse', 'Demo', 'Black', 10, 20, 11, 'Mouse',
    1, 'Computers', 0, TIMESTAMP '2026-01-02 09:00:00');
INSERT INTO sales VALUES ('1001', 1, DATE '2026-01-02', DATE '2026-01-02',
    1, 1, 1, 2, 0, TIMESTAMP '2026-01-02 09:00:00');
COMMIT;

SELECT 'CUSTOMERS' AS TABLE_NAME, COUNT(*) AS ROW_COUNT FROM customers
UNION ALL SELECT 'STORES', COUNT(*) FROM stores
UNION ALL SELECT 'PRODUCTS', COUNT(*) FROM products
UNION ALL SELECT 'SALES', COUNT(*) FROM sales;
EXIT SUCCESS
'@ | docker compose exec -T oracle-db sqlplus -L -s / as sysdba
```

**Đúng khi thấy:** bảng kết quả có 4 dòng, cột `ROW_COUNT` đều bằng `1`.

Nếu dòng đầu tiên báo `SP2-0734: unknown command beginning "WHENEVER ..."` thì **bỏ qua**: đó là ký tự ẩn PowerShell thêm vào đầu văn bản, không ảnh hưởng kết quả.

**Nếu lỗi:**
- `Source tables already exist`: Oracle đã có dữ liệu. Bỏ qua bước 9.1.
- Lỗi khác bắt đầu bằng `ORA-`: chép nguyên dòng lỗi gửi nhóm.

### 9.2. Tạo 4 file CSV mẫu

Copy cả khối, dán vào PowerShell:

```powershell
foreach ($folder in 'customers', 'stores', 'products', 'sales') {
    New-Item -ItemType Directory -Path "data/$folder" -Force | Out-Null
}

@'
customer_key,gender,name,city,state_code,state,zip_code,country,continent,birthday,is_deleted,updated_at
2,Male,Demo CSV,Austin,TX,Texas,78701,United States,North America,1992-04-09,false,2026-01-02 09:00:00
'@ | Set-Content -Path data/customers/2026-01-02.csv -Encoding Ascii

@'
store_key,country,state,square_meters,open_date,is_deleted,updated_at
2,United States,Texas,120.00,2016-01-01,false,2026-01-02 09:00:00
'@ | Set-Content -Path data/stores/2026-01-02.csv -Encoding Ascii

@'
product_key,product_name,brand,color,unit_cost_usd,unit_price_usd,subcategory_key,subcategory,category_key,category,is_deleted,updated_at
2,Demo Keyboard,Demo,White,15.00,30.00,12,Keyboard,1,Computers,false,2026-01-02 09:00:00
'@ | Set-Content -Path data/products/2026-01-02.csv -Encoding Ascii

@'
order_number,line_item,order_date,delivery_date,customer_key,store_key,product_key,quantity,is_deleted,updated_at
1002,1,2026-01-02,2026-01-02,2,2,2,1,false,2026-01-02 09:00:00
'@ | Set-Content -Path data/sales/2026-01-02.csv -Encoding Ascii

Get-ChildItem -Path data -Recurse -Filter *.csv | Select-Object -ExpandProperty FullName
```

**Đúng khi thấy:** 4 đường dẫn kết thúc bằng `2026-01-02.csv`.

Tên file **phải** có dạng `YYYY-MM-DD.csv` (năm-tháng-ngày). Pipeline dựa vào ngày trong tên file để biết file nào là file mới.

---

## Bước 10. Chạy pipeline Bronze → Silver → Gold

**Để làm gì:** cho Airflow (bộ điều khiển) chạy toàn bộ quy trình xử lý dữ liệu.

Mỗi quy trình trong Airflow gọi là một **DAG**. Pipeline chạy qua **1 DAG điều phối** gọi lần lượt **3 DAG con**:

```
full_pipeline_DAG:  bronze  >>  silver  >>  gold  >>  pipeline_completed
```

| DAG | Làm gì | Công tắc |
|---|---|---|
| `full_pipeline_DAG` | Điều phối: gọi `bronze`, đợi xong mới gọi `silver`, rồi `gold`. Tự chạy hằng ngày lúc 07:00 | **Bật** |
| `bronze` | Nạp Oracle + CSV vào Bronze (4 bảng) | **Bật** (chỉ chạy khi DAG điều phối gọi) |
| `silver` | Làm sạch, kiểm tra DQ, lưu lịch sử vào Silver | **Bật** (như trên) |
| `gold` | Tạo các bảng `dim_*`, `fact_sales`, `agg_customer_segment` | **Bật** (như trên) |
| `customers_pipeline`, `stores_pipeline`, `products_pipeline`, `sales_pipeline` | Cách chạy cũ theo từng bảng | **Tắt** — bật song song sẽ chạy chồng lên cùng các bảng |
| `alert_smoke_test` | Thử email (phụ lục A) | **Tắt**, chỉ bật khi thử |

**Làm:**
1. Mở http://localhost:8083 và đăng nhập. Tên và mật khẩu là `AIRFLOW_ADMIN_USER` và `AIRFLOW_ADMIN_PASSWORD` trong `.env`.
2. Bật công tắc (nút gạt bên trái tên DAG) cho **`bronze`, `silver`, `gold` trước**, rồi mới bật **`full_pipeline_DAG`**. Kiểm tra 5 DAG ở dòng "Tắt" trong bảng trên đều đang tắt.
   - Thiếu công tắc của DAG con thì DAG điều phối **chờ mãi** (DAG con nằm ở trạng thái `queued`).
3. Bấm vào **`full_pipeline_DAG`** → nút **▶ (Trigger DAG)** ở góc phải → để trống 2 ô ngày → **Trigger**.
   - Vừa bật công tắc thì Airflow có thể tự chạy một lượt; khi đó không cần bấm Trigger nữa.
4. Đợi khoảng **10–15 phút**. Các job Spark chạy **lần lượt từng cái một**, nên thấy ô màu xám hoặc chữ `scheduled` là bình thường. Xem chi tiết từng bảng bằng cách mở DAG `bronze`, `silver`, `gold`.
5. Đợi `full_pipeline_DAG` xanh (task `pipeline_completed` thành công).
6. Kiểm tra kết quả: vào **Superset → SQL Lab** (bước 8), chạy:

```sql
SELECT 'Bronze' AS tang, count(*) AS so_dong FROM iceberg.bronze.sales
UNION ALL SELECT 'Silver', count(*) FROM iceberg.silver.sales
UNION ALL SELECT 'Gold', count(*) FROM iceberg.gold.fact_sales
```

7. Chạy lại script kiểm tra: `python infrastructure/scripts/platform_check.py`

**Đúng khi thấy:**
- `full_pipeline_DAG` và 3 DAG `bronze`, `silver`, `gold` đều xanh.
- Bronze `2`, Silver `2`, Gold `2`: mỗi tầng có 1 đơn từ Oracle và 1 đơn từ CSV.
- Script kiểm tra đạt **13/13 PASS**.

**Nếu lỗi:**
- Một ô task màu đỏ: mở DAG con chứa task đó (`bronze`, `silver` hoặc `gold`), bấm vào ô đỏ → **Logs**, rồi đọc dòng lỗi đầu tiên.
- Lỗi có `ORA-00942`: chưa làm bước 9.1. Lỗi không tìm thấy CSV: kiểm tra bước 9.2.
- `full_pipeline_DAG` đứng mãi ở `run_bronze` / `run_silver` / `run_gold`: DAG con tương ứng đang **tắt công tắc**. Bật lên là chạy tiếp.

---

## Bước 11. Chạy lại để chắc chắn dữ liệu không bị nhân đôi

**Để làm gì:** pipeline tốt thì chạy lại bao nhiêu lần, dữ liệu cũng **không bị nhân đôi**.

**Làm:**
1. Bấm **▶ Trigger DAG** lại cho `full_pipeline_DAG` (để trống 2 ô ngày).
2. Đợi `full_pipeline_DAG` xanh (giống bước 10).
3. Chạy lại câu SQL ở bước 10.6.

**Đúng khi thấy:** số dòng **giữ nguyên** như lần trước: Bronze `2`, Silver `2`, Gold `2`. Trong DAG `bronze`, các task hiện màu hồng (**skipped**), nghĩa là "không có dữ liệu mới nên không làm gì". Đó là kết quả đúng.

> 2 ô ngày trong form Trigger dùng để **xử lý lại một khoảng ngày đã nạp** (khi nguồn sửa dữ liệu). Xem `docs/lenh-van-hanh-giam-sat.md` mục 5.

---

## Bước 12. Tắt, bật lại và xử lý lỗi thường gặp

**Tắt khi nghỉ** (dữ liệu được giữ nguyên):

```powershell
docker compose stop
```

**Bật lại khi làm tiếp:** mở Docker Desktop, rồi chạy:

```powershell
Set-Location C:\repo\Project_DE
docker compose up -d
```

> ⚠️ **Không bao giờ** chạy `docker compose down -v` nếu chưa hiểu rõ: lệnh này **xoá sạch dữ liệu** (Oracle, MinIO, Postgres).

**Lỗi thường gặp:**

| Hiện tượng | Cách xử lý |
|---|---|
| Máy rất chậm, container tự khởi động lại | Thiếu RAM. Xem lại bước 2. Khi chạy pipeline có thể tạm tắt Superset: `docker compose stop superset superset-worker superset-beat` |
| `port is already allocated` | Cổng bị chương trình khác chiếm. Xem `docs/platform/runbook-ha-tang.md` mục 1 |
| Trino báo `Authentication failed` | Sai mật khẩu. Xem lại bước 5 |
| Superset không thấy `Trino - Iceberg` trong SQL Lab | Chưa tích **Expose database in SQL Lab** ở bước 8.6 |
| Đĩa đầy | `docker builder prune` (xoá cache build, an toàn) |
| Lỗi khác | Chạy `python infrastructure/scripts/platform_check.py`, rồi tra `docs/platform/runbook-ha-tang.md` |

---

## Phụ lục A. Thử email thông báo của Airflow (khi cần demo)

Hệ thống có sẵn **Mailpit**, một hộp thư giả: mọi email đều hiện tại http://localhost:8025, không gửi ra Internet.

1. Trong Airflow, bật DAG `alert_smoke_test`, rồi bấm **Trigger DAG**. Ô `mode` cho chọn `success`, `failed` hoặc `killed`.
2. Mở http://localhost:8025. Sẽ thấy thư `[Airflow][SUCCESS] alert_smoke_test` hoặc `[Airflow][FAILED] ...`.
3. Thử xong thì **tắt lại** công tắc `alert_smoke_test`.

Muốn gửi email thật qua Gmail thì cần tài khoản demo do nhóm cấp:
1. Trong `.env`, bỏ dấu `#` ở 6 dòng `AIRFLOW_ALERT_SMTP_...` và điền địa chỉ gửi.
2. Chạy `docker compose up -d airflow-scheduler airflow-webserver`.
3. Trong Airflow, vào **Admin → Connections**, tạo connection `airflow_alerts_gmail`:
   - Loại **SMTP**, host `smtp.gmail.com`, cổng `587`.
   - Login là địa chỉ gửi; Password là **App Password** của Gmail.

## Phụ lục B. Báo cáo định kỳ của Superset

Superset gửi được báo cáo theo lịch nhờ 3 container `redis`, `superset-worker`, `superset-beat`; cả 3 đã được bật ở bước 6. Lịch báo cáo do nhóm tạo trong Superset (**Settings → Alerts & reports**). Thư đến Mailpit (http://localhost:8025).

## Phụ lục C. Các trang web của hệ thống

| Trang | Địa chỉ | Đăng nhập bằng |
|---|---|---|
| Airflow (điều khiển pipeline) | http://localhost:8083 | `AIRFLOW_ADMIN_*` trong `.env` |
| Superset (gõ SQL) | http://localhost:8088 | `SUPERSET_ADMIN_*` trong `.env` |
| MinIO (kho file) | http://localhost:9001 | `MINIO_ROOT_*` trong `.env` |
| Spark (xem máy xử lý) | http://localhost:8080 | Không cần |
| Trino (xem truy vấn) | https://localhost:8082 | Tài khoản Trino ở bước 5 |
| Mailpit (hộp thư giả) | http://localhost:8025 | Không cần |

## Tài liệu liên quan
- Hiểu kiến trúc và từng công nghệ: `docs/platform/kien-thuc-data-platform.md`
- Xử lý sự cố hạ tầng: `docs/platform/runbook-ha-tang.md`
- Vận hành hằng ngày (sao lưu, RAM, dọn dữ liệu): `docs/platform/van-hanh-platform.md`
- Chi tiết bảo mật Trino, đổi mật khẩu: `docs/xac-thuc-trino.md`

<!-- HẾT `docs/dung-may-moi.md` -->

---

<a id="tl-6"></a>

# [6] `docs/huong-dan-chay-ha-tang.md`

_Sửa lần cuối: Trang 2026-12-09_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Hướng dẫn chạy hạ tầng lakehouse

## 1. Yêu cầu trước khi chạy

- Máy đã cài **Docker Desktop** (Windows, có bật WSL2 backend) và **Docker Compose** (đi kèm sẵn trong Docker Desktop, không cần cài riêng).
- RAM trống tối thiểu khoảng **8GB** (Oracle XE + Spark + Trino + Airflow + Superset cùng chạy khá nặng).
- Đã mở Docker Desktop và Docker đang chạy (icon Docker ở system tray không bị đỏ/lỗi).

Kiểm tra Docker đã sẵn sàng:

```bash
docker --version
docker compose version
```

Nếu 2 lệnh trên chạy ra số version, tức là đã dùng được.

## 2. Các file cấu hình trong `infrastructure/`

Toàn bộ file cấu hình cần thiết đã có đủ trong `infrastructure/`:

| File | Dùng cho service nào | Vai trò |
|---|---|---|
| `infrastructure/postgres/init/01-init-databases.sh` | `postgres` | Tạo 3 database (`airflow`, `superset`, `iceberg_catalog_lakehouse`) và user tương ứng. |
| `infrastructure/airflow/config/render_db_conn.py` | `airflow-init`, `airflow-webserver`, `airflow-scheduler` | Tự build connection string tới Postgres có URL-encode user/password (xem lưu ý bên dưới). |
| `infrastructure/trino/etc/node.properties` | `trino` | Cấu hình node Trino. |
| `infrastructure/trino/etc/jvm.config` | `trino` | Cấu hình JVM cho Trino. |
| `infrastructure/trino/etc/config.properties` | `trino` | Cấu hình coordinator/port của Trino. |
| `infrastructure/trino/etc/catalog/iceberg.properties` | `trino` | Catalog Iceberg — nối tới `iceberg-rest` + MinIO. |
| `infrastructure/trino/etc/catalog/oracle.properties` | `trino` | Catalog Oracle — cho phép Trino query thẳng Oracle XE. |
| `infrastructure/spark/conf/spark-defaults.conf` | `airflow-*` (driver `spark-submit`) | Khai báo package Iceberg/S3 và thông tin catalog cho Spark. Credential MinIO lấy từ env `AWS_*`, không ghi trong file. |
| `infrastructure/spark/Dockerfile` | `spark-master`, `spark-worker` | Build thêm Python 3.12 (từ source) vào image `apache/spark:3.5.5` — khớp version với driver Airflow, tránh lỗi `PYTHON_VERSION_MISMATCH`. |
| `infrastructure/airflow/Dockerfile` | `airflow-init`, `airflow-webserver`, `airflow-scheduler` | Build thêm JDK 17 + pin version `pyspark`/`apache-airflow-providers-apache-spark` vào image `apache/airflow:2.9.3`, cần để `spark-submit` chạy được từ container Airflow. |
| `infrastructure/superset/superset_config.py` | `superset-init`, `superset` | File config Superset, mount vào `/app/pythonpath` nên được tự nạp. |
| `infrastructure/superset/Dockerfile` | `superset-init`, `superset` | Build thêm driver `trino`/`sqlalchemy-trino` vào image `apache/superset:3.1.0` (image gốc không có sẵn). |

> Lưu ý: các file catalog của Trino và `spark-defaults.conf` có **hardcode sẵn** user/password (hiện khớp với `minioadmin`/`lakehouse` + password tương ứng trong `.env`). Nếu bạn đổi user/password trong `.env`, phải sửa thủ công lại đúng các file này (các file properties này không tự đọc `.env`).

> **Lưu ý quan trọng về password chứa ký tự đặc biệt**: `AIRFLOW_DB_PASSWORD` và `SUPERSET_DB_PASSWORD` bị nhúng vào một connection string dạng `user:password@host` ở bên trong Airflow/Superset. Nếu password chứa ký tự URL-reserved (`@ : / ? # ...`), connection string sẽ bị parse sai và service lỗi kết nối DB (lỗi thật đã gặp khi dùng password `aA@123456`):
> - **Airflow**: đã xử lý bằng script `render_db_conn.py` tự URL-encode password — password `AIRFLOW_DB_PASSWORD` chứa `@` vẫn dùng được bình thường.
> - **Superset**: không xử lý được bằng config override (Superset/Alembic tự ghép lại connection string ở nhiều điểm nội bộ) — `SUPERSET_DB_PASSWORD` **bắt buộc không được chứa** các ký tự URL-reserved.
> - Các password khác (`MINIO_ROOT_PASSWORD`, `POSTGRES_PASSWORD`, `ORACLE_APP_USER_PASSWORD`, `ICEBERG_CATALOG_DB_PASSWORD`, `*_ADMIN_PASSWORD`) không bị giới hạn này vì không bị nhúng vào URI — dùng ký tự gì cũng được.

> Lưu ý về MinIO: image `minio/minio`/`minio/mc` chính thức trên Docker Hub đã bị MinIO Inc. khoá pull công khai (giữa 2025). Service `minio` trong `docker-compose.yml` hiện dùng `bitnamilegacy/minio` — bucket `lakehouse` do service `minio-init` tạo (dùng `mc` có sẵn trong image). Image này cũng mặc định **tắt web console** (`MINIO_BROWSER=off`) nên đã set thêm `MINIO_BROWSER: "on"` trong `docker-compose.yml` để console port 9001 hoạt động.

> Lưu ý về Spark: ban đầu cũng dùng `bitnamilegacy/spark:3.5.5-debian-12-r6` cùng lý do trên, nhưng đã đổi sang image **chính thức** `apache/spark:3.5.5` (Apache Software Foundation publish, không bị giới hạn pull) — build thêm qua `infrastructure/spark/Dockerfile` thành `lakehouse-spark:3.5.5` để cài Python 3.12 (image gốc chỉ có Python 3.8, trong khi driver Spark chạy từ container Airflow dùng Python 3.12 — PySpark bắt buộc khớp minor version, nếu không sẽ lỗi `PYTHON_VERSION_MISMATCH`). Chi tiết xem [docker-compose-guide.md mục 2.5](docker-compose-guide.md#25-spark-master--spark-worker).

> Lưu ý về Superset: image gốc `apache/superset:3.1.0` không có driver kết nối Trino — đã build thêm qua `infrastructure/superset/Dockerfile` (cài `trino` + `sqlalchemy-trino`) thành `lakehouse-superset:3.1.0`. Nếu tạo database connection Trino trong Superset UI mà báo lỗi `Could not load database driver: TrinoEngineSpec`, kiểm tra lại service `superset`/`superset-init` có đang chạy đúng image `lakehouse-superset:3.1.0` không (`docker compose ps`).

## 3. Các bước chạy hạ tầng

### Bước 1 — Vào đúng thư mục project

```bash
cd "d:\Learning\Học\DE\slide TPBank\project-de"
```

### Bước 2 — Kiểm tra file `.env`

File `.env` ở root chỉ chứa user/password/secret key. Dùng được ngay với giá trị mặc định để test. Image version, port, tên DB ghi thẳng trong `docker-compose.yml` — muốn đổi thì sửa ở đó.

### Bước 3 — Khởi động toàn bộ hạ tầng

Tạo chứng chỉ và tài khoản Trino theo [bước chuẩn bị xác thực](xac-thuc-trino.md#3-chuẩn-bị-mật-khẩu-và-chứng-chỉ) trước khi chạy Compose lần đầu trên máy này.

```bash
docker compose up -d
```

- `-d`: chạy ngầm (detached), không chiếm terminal.
- Lần đầu chạy sẽ **tải image** (Oracle, Spark, Trino, Airflow, Superset... khá nặng) — có thể mất 10–20 phút tuỳ mạng.
- Docker Compose tự chạy theo đúng thứ tự phụ thuộc (`postgres` → `airflow-init`/`superset-init` → các service còn lại), không cần chạy tay từng service.

### Bước 4 — Theo dõi quá trình khởi động

Xem trạng thái tất cả container:

```bash
docker compose ps
```

Cột `STATUS` cần đạt `running` (hoặc `healthy` với service có healthcheck). Các container dạng "init" (`airflow-init`, `superset-init`) chạy xong sẽ tự **Exited (0)** — đây là bình thường, không phải lỗi.

Xem log của một service cụ thể (khi cần debug):

```bash
docker compose logs -f <tên-service>
```

Ví dụ: `docker compose logs -f airflow-webserver`

Nhấn `Ctrl + C` để thoát xem log (không làm container tắt).

### Bước 5 — Chờ các service "init" chạy xong

Thứ tự khởi động thực tế:

1. `postgres` chạy và healthy.
2. `minio` chạy, tự tạo bucket `lakehouse` lúc khởi động, rồi healthy.
3. `iceberg-rest` start (cần cả `postgres` và `minio` healthy).
4. `airflow-init` migrate database + tạo user admin → tắt → `airflow-webserver`, `airflow-scheduler` mới start.
5. `superset-init` migrate database + tạo user admin → tắt → `superset` mới start.
6. `spark-master`, `spark-worker`, `trino` start độc lập, không phụ thuộc nhiều.

Toàn bộ quá trình này tự động, chỉ cần đợi khoảng 1–3 phút sau khi gõ lệnh `up -d`.

## 4. Truy cập các service

| Service | URL | Tài khoản mặc định |
|---|---|---|
| MinIO Console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| MinIO API (S3 endpoint) | http://localhost:9000 | — |
| Spark Master UI | http://localhost:8080 | — |
| Spark Worker UI | http://localhost:8081 | — |
| Trino UI | https://localhost:8082 | Đăng nhập bằng tài khoản Trino đã tạo. [Cách nhập CA lab và kiểm tra đăng nhập](xac-thuc-trino.md#5-kiểm-tra-trino-bằng-cli-và-trình-duyệt) |
| Airflow Webserver | http://localhost:8083 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| Superset | http://localhost:8088 | `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` |
| Iceberg REST Catalog | http://localhost:8181 | — (gọi qua API, không có UI) |
| PostgreSQL | `localhost:5432` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| Oracle XE | `localhost:1521` | `ORACLE_APP_USER` / `ORACLE_APP_USER_PASSWORD` (hoặc `system` / `ORACLE_PASSWORD`) |

> Giá trị thật của tất cả tên biến trên lấy trong file `.env` — vì đây là password do bạn tự đặt (không phải giá trị cố định như `admin`/`admin`). Port ghi thẳng trong `docker-compose.yml`.

## 5. Dừng / xoá hạ tầng

Dừng toàn bộ container (giữ lại dữ liệu):

```bash
docker compose stop
```

Chạy lại sau khi đã dừng:

```bash
docker compose start
```

Dừng và **xoá container** (giữ lại volume, tức giữ data):

```bash
docker compose down
```

Dừng và **xoá cả volume** (mất toàn bộ data: database, bucket MinIO...) — chỉ dùng khi muốn làm lại từ đầu:

```bash
docker compose down -v
```

## 6. Một số lỗi thường gặp

| Hiện tượng | Nguyên nhân thường gặp | Cách xử lý |
|---|---|---|
| `airflow-init`/`superset-init` ở trạng thái `Exited (1)` | Service phụ thuộc (`postgres`) chưa healthy, hoặc nội dung file script ở mục 2 bị sửa sai | Xem log: `docker compose logs <tên-service>` để biết lỗi cụ thể |
| `minio` không lên healthy, log báo lỗi pull image | Image `bitnamilegacy/minio` bị đổi tag/không còn tồn tại | Kiểm tra lại tag image `minio` trong `docker-compose.yml` |
| `airflow-webserver` khởi động nhưng không healthy | `airflow-init` chưa chạy xong hoặc chạy lỗi | `docker compose logs airflow-init` để xem lỗi migrate DB |
| Trino container tắt ngay sau khi start | Nội dung `node.properties`/`jvm.config`/`config.properties` bị sửa sai cú pháp | Xem log `docker compose logs trino`, so lại với nội dung gốc trong mục 2 |
| Port bị trùng, container không start được | Port đó đã có chương trình khác trên máy dùng (ví dụ cổng 5432 đã có Postgres local khác chạy) | Đổi cổng bên trái của mapping `ports` trong `docker-compose.yml`, chạy lại `docker compose up -d` |
| Máy chậm/treo khi chạy `up -d` | Không đủ RAM cho toàn bộ service cùng lúc | Tăng RAM cấp cho Docker Desktop (Settings → Resources), hoặc tắt bớt service không cần test (dùng `docker compose up -d <tên-service>` để chạy từng phần) |
| `airflow-init`/`superset-init` lỗi `could not translate host name "...@postgres"` | `AIRFLOW_DB_PASSWORD`/`SUPERSET_DB_PASSWORD` chứa ký tự URL-reserved (`@`...) làm vỡ connection string | Với Airflow: đã tự xử lý qua `render_db_conn.py`, kiểm tra lại script này còn nguyên vẹn. Với Superset: đổi `SUPERSET_DB_PASSWORD` sang không chứa ký tự đặc biệt, rồi `docker compose down -v` + `up -d` lại (phải xoá volume vì role Postgres cũ đã tạo với password cũ) |
| `superset-init` lỗi `relation "tables" does not exist` dù đã đổi password | Database `superset` còn ở trạng thái dở từ lần chạy lỗi trước (alembic đánh dấu đã migrate nhưng bảng chưa tạo đủ) | `docker compose down -v` để xoá sạch volume Postgres rồi `up -d` lại từ đầu |
| MinIO console (`:9001`) trả "Empty reply from server" | Image Bitnami mặc định `MINIO_BROWSER=off` | Đã set `MINIO_BROWSER: "on"` trong `docker-compose.yml`, kiểm tra biến này còn tồn tại trong service `minio` |
| Job Spark fail với `pyspark.errors.exceptions.base.PySparkRuntimeError: [PYTHON_VERSION_MISMATCH]` | Python của driver (container Airflow) và executor (`spark-worker`) lệch minor version | Đảm bảo `spark-worker`/`spark-master` đang chạy image `lakehouse-spark:3.5.5` (có Python 3.12, build từ `infrastructure/spark/Dockerfile`) **và** job/DAG có set `spark.pyspark.python=/usr/local/bin/python3.12` trong `conf` — chỉ build Python vào image không đủ, phải khai báo đúng conf key này (không phải `spark.executorEnv.PYSPARK_PYTHON`, key đó không có tác dụng) |
| Superset báo `Could not load database driver: TrinoEngineSpec` khi tạo kết nối Trino | Service `superset`/`superset-init` đang chạy image gốc `apache/superset` thay vì `lakehouse-superset:3.1.0` | `docker compose build superset-init superset && docker compose up -d --force-recreate superset-init superset` |
| Sửa `Dockerfile` (`spark`/`airflow`/`superset`) nhưng `docker compose up -d` không áp dụng thay đổi | Compose chỉ tự build khi image chưa tồn tại, không tự rebuild khi Dockerfile đổi nhưng tag image giữ nguyên | Chạy `docker compose build <tên-service>` rồi `docker compose up -d --force-recreate <tên-service>` |

## 7. Chạy riêng một phần (không cần bật toàn bộ)

Nếu chỉ cần test một nhóm service, có thể chỉ định tên:

```bash
docker compose up -d postgres minio
```

Compose sẽ tự bật kèm các service mà nhóm này phụ thuộc.

## 8. Chuyển dữ liệu từ bucket `warehouse`

Bản triển khai mới dùng bucket `lakehouse` và database catalog `iceberg_catalog_lakehouse`. Stack dùng volume mới sẽ tạo cả hai khi khởi động. Stack dùng lại volume PostgreSQL cũ cần tạo database catalog mới với chủ sở hữu `iceberg` trước khi đổi luồng chính, vì script init chỉ chạy trên volume trống.

1. Ghi lại cấu hình hiện hành, sao lưu catalog cũ và lưu kết quả đối soát theo nguồn trên Trino.
2. Chuẩn bị bucket và database catalog mới. Chạy Spark và Trino thử với Iceberg REST riêng trỏ vào `s3://lakehouse/` để kiểm tra đích trước khi chuyển.
3. Nạp lại Oracle và CSV. So sánh số dòng, khóa duy nhất, trường bắt buộc, quarantine và tổng doanh thu. Dùng `$files` của bảng Gold để kiểm tra đường dẫn vật lý, sau đó chạy lại cùng đầu vào để kiểm tra ghi trùng.
4. Khi đối soát đạt, đợi các job ghi hoàn tất rồi áp dụng cấu hình mới cho MinIO, Iceberg REST, Spark và Trino chính. Xác minh lại qua Trino và Superset SQL Lab. Giữ volume, bucket và database catalog cũ để có thể quay lại.

Metadata và snapshot của các bảng cũ vẫn tham chiếu `s3://warehouse/`. Lượt nạp mới tạo lịch sử snapshot và audit riêng. Nếu cần quay lại, tạm dừng DAG, chờ các job ghi kết thúc và khôi phục đồng bộ cấu hình Compose, Spark và Trino đã sao lưu. Kiểm tra lại bucket từ `$files` trên Trino trước khi bật lịch. Đối soát mọi batch đã ghi ở đích mới trong thời gian vận hành trước khi tiếp tục với catalog cũ.

<!-- HẾT `docs/huong-dan-chay-ha-tang.md` -->

---

<a id="tl-7"></a>

# [7] `docs/lenh-van-hanh-giam-sat.md`

_Sửa lần cuối: Trang 2026-12-09_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Lệnh vận hành & giám sát lakehouse

Tổng hợp lệnh để theo dõi tài nguyên, thời gian chạy job, tìm nguyên nhân job chết/nghẽn và xoá dữ liệu để nạp lại từ đầu.

> Chạy ở thư mục gốc project. Nếu dùng **Git Bash**, chạy `export MSYS_NO_PATHCONV=1` trước (để `/opt/...` không bị đổi thành `D:/Git/opt/...`). PowerShell không cần.

---

## 1. Theo dõi RAM / CPU từng service

```bash
# Live, tự cập nhật (Ctrl+C để thoát): CPU %, RAM dùng / giới hạn, % RAM
docker stats

# Chụp 1 lần, gọn
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"

# RAM thật còn trống và swap của WSL/Docker
# (MemAvailable < 500MB mới đáng lo; swap đầy nhưng MemAvailable còn nhiều vẫn ổn)
docker exec postgres sh -c "grep -E 'MemTotal|MemAvailable|SwapTotal|SwapFree' /proc/meminfo"

# Trạng thái + health các service
docker compose ps

# Dung lượng đĩa Docker (image, container, volume, build cache)
docker system df
docker system df -v          # chi tiết từng volume

# Hai chỗ hay phình
docker exec spark-worker du -sh /opt/spark/work          # jar + log mỗi executor (tự dọn sau 1 ngày)
docker exec airflow-scheduler du -sh /tmp
```

**Giao diện web:**

| UI | URL | Xem gì |
|---|---|---|
| Spark Master | http://localhost:8080 | App đang chạy / đã xong, core & RAM được cấp, thời gian chạy |
| Spark Worker | http://localhost:8081 | Executor trên worker, log stdout/stderr |
| Airflow | http://localhost:8083 | DAG, task, log |
| MinIO Console | http://localhost:9001 | File Iceberg trong bucket `lakehouse` |

Giới hạn RAM/CPU của Docker (WSL2) đặt trong `C:\Users\<user>\.wslconfig` (mặc định 50% RAM máy, swap 2 GB). Sửa xong phải Quit Docker Desktop → `wsl --shutdown` → mở lại.

---

## 2. Xem thời gian chạy các job

**Airflow UI** (http://localhost:8083) → chọn DAG → tab **Grid** (thời lượng từng task) / **Gantt** (task chạy nối tiếp hay chồng nhau).

**CLI Airflow:**
```bash
# Các run của 1 DAG: trạng thái, giờ bắt đầu / kết thúc
docker exec airflow-scheduler airflow dags list-runs -d sales_pipeline -o table

# Từng task trong 1 run (lấy run_id từ lệnh trên)
docker exec airflow-scheduler airflow tasks states-for-dag-run sales_pipeline "<run_id>" -o table
```

**Bảng audit** — mỗi bảng mỗi lần chạy 1 dòng, có số dòng đọc/ghi và thời lượng (cần Trino đang chạy):
```bash
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "
SELECT job_name, target_table, status, rows_read, rows_written,
       round(duration_sec/60.0,1) AS phut, started_at, error_message
FROM iceberg.audit.etl_run_log
ORDER BY started_at DESC LIMIT 20"
```
Cột có sẵn: `batch_id, batch_code, dag_id, task_id, try_number, job_name, spark_app_id, source_system, source_object, target_table, load_mode, watermark_from, watermark_to, source_file_count, rows_read, rows_written, snapshot_id, status, error_message, started_at, ended_at, duration_sec`.

**Tiến độ job Spark đang chạy** (driver UI cổng 4040 không mở ra host → gọi từ trong container):
```bash
docker exec airflow-scheduler sh -c 'A=$(curl -s localhost:4040/api/v1/applications | python3 -c "import sys,json;print(json.load(sys.stdin)[0][\"id\"])"); curl -s "localhost:4040/api/v1/applications/$A/stages?status=active" | python3 -c "import sys,json;[print(\"stage\",s[\"stageId\"],s[\"numCompleteTasks\"],\"/\",s[\"numTasks\"]) for s in json.load(sys.stdin)]"'
```

---

## 3. Biết job bị chết hay nghẽn ở đâu

### Bước 1 — Airflow báo trạng thái gì?
`failed` / `up_for_retry` / `upstream_failed` → dùng lệnh `states-for-dag-run` ở trên hoặc xem màu ô trên Grid.

### Bước 2 — Đọc log task (có sẵn trên máy, không cần bật Docker)
```bash
# Đường dẫn: infrastructure/airflow/logs/dag_id=<dag>/run_id=<run>/task_id=<task>/attempt=<n>.log
grep -E "ERROR|Exception|Marking task as|exited with code|Lost executor|failed [0-9]+ times" \
  "infrastructure/airflow/logs/dag_id=sales_pipeline/run_id=<run_id>/task_id=silver_sales/attempt=1.log"
```

### Bước 3 — Executor Spark chết vì sao (mã thoát)
```bash
docker logs spark-worker 2>&1 | grep "finished with state"
```

| Mã thoát | Ý nghĩa | Xử lý |
|---|---|---|
| `KILLED exitStatus 143` / `0` | **Bình thường** — app xong, driver tắt executor | — |
| `EXITED ... code 52` | **Executor hết heap (OOM)** | Tăng `spark.executor.memory` (`spark-defaults.conf`); nếu cần tăng worker `--memory` và RAM WSL |
| `EXITED ... code 134` | **JVM crash** (lỗi cũ do Iceberg vectorized reader) | Đọc `hs_err_pid*.log`; kiểm tra còn `spark.sql.iceberg.vectorization.enabled=false` |
| `EXITED ... code 137` | Process bị kill vì máy hết RAM | Giảm service đang bật / tăng RAM WSL |

```bash
# Chi tiết lỗi 1 executor (app_id lấy ở lệnh trên, số cuối là thứ tự executor)
docker exec spark-worker sh -c "grep -A8 'OutOfMemoryError\|Exception' /opt/spark/work/<app_id>/0/stderr | head -30"
docker exec spark-worker sh -c "ls /opt/spark/work/<app_id>/*/hs_err*.log"    # nếu crash 134
```
Container đã dừng vẫn lấy được file: `docker cp spark-worker:/opt/spark/work/<app_id>/0/stderr ./stderr.txt`.

### Bước 4 — Nhận biết job bị nghẽn (không chết nhưng không chạy tiếp)
- Chạy lệnh xem stage (mục 2) vài lần, cách 1–2 phút: **số task xong không tăng** → nghẽn.
- Xem RAM (mục 1): `MemAvailable` rất thấp + swap đầy → mọi thứ chạy cực chậm. Tắt bớt service không cần (Superset, Trino, Oracle khi không chạy bronze).
- Airflow kill task vì "zombie" (task không gửi được heartbeat):
  ```bash
  docker logs airflow-scheduler 2>&1 | grep -iE "zombie|externally set|SIGTERM" | tail
  ```
- Task vượt `execution_timeout` (3h, `DAG_ARGS` trong `plugins/dag_common.py`) → fail với `AirflowTaskTimeout` trong log.

### Dừng một task đang chạy
Airflow UI → ô task → **Mark Failed** (Airflow gửi SIGTERM, spark-submit bị kill). Nếu run kế tiếp đang chờ sẽ tự chạy ngay → muốn chặn thì **pause DAG** trước:
```bash
docker exec airflow-scheduler airflow dags pause sales_pipeline
docker exec airflow-scheduler airflow dags unpause sales_pipeline
```

---

## 4. Xoá dữ liệu để nạp lại từ đầu

> Có sự cố cần lùi **một lô** đã nạp sai, dựng lại **một bảng**, xử lý dòng quarantine hoặc phản ứng email cảnh báo: xem [platform/runbook-xu-ly-lai.md](platform/runbook-xu-ly-lai.md).

### Cách 1 — Qua Trino (đơn giản, từng bảng; cần Trino đang chạy)
```bash
# Mỗi entity có 1 bảng Bronze chung cho 2 nguồn; chỉ xoá 1 nguồn thì lọc theo _source_system
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "DELETE FROM iceberg.bronze.sales WHERE _source_system = 'csv'"
```

### Cách 2 — Script Spark xoá cả loạt (cách đã dùng ngày 29/11)
In số dòng trước/sau và snapshot id để rollback. Tạo file `truncate_lakehouse.py`:
```python
from pyspark.sql import SparkSession

TABLES = [
    *[f"lakehouse.bronze.{e}" for e in ("customers", "products", "stores", "sales")],
    *[f"lakehouse.silver.{e}" for e in ("customers", "products", "stores", "sales")],
    "lakehouse.quarantine.silver_rejects",
]
spark = SparkSession.builder.appName("truncate_lakehouse").getOrCreate()
for t in TABLES:
    snap = spark.sql(f"SELECT snapshot_id FROM {t}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()
    before = spark.table(t).count()
    spark.sql(f"DELETE FROM {t}")
    print(f"{t}: {before} -> {spark.table(t).count()} rows, snapshot truoc khi xoa: {snap[0][0] if snap else None}")
spark.stop()
```
Chạy (cần `postgres`, `minio`, `iceberg-rest`, `airflow-scheduler` đang chạy):
```bash
docker cp truncate_lakehouse.py airflow-scheduler:/tmp/truncate_lakehouse.py
docker exec airflow-scheduler spark-submit --master "local[2]" /tmp/truncate_lakehouse.py
```
Chỉ xoá một phần: sửa list `TABLES`, hoặc dùng Cách 1 với `WHERE _source_system = '...'` để xoá riêng 1 nguồn.

### Sau khi xoá — chạy lại pipeline
Bật `oracle-db` nếu đã xoá dữ liệu nguồn Oracle, rồi:
```bash
# Chạy 3 bảng master; sales_pipeline tự chạy khi cả 3 xong (Dataset)
for dag in customers_pipeline stores_pipeline products_pipeline; do docker exec airflow-scheduler airflow dags trigger $dag; done
```
Bảng trống → watermark rỗng → ingestor tự nạp toàn bộ (ghi đè). Chỉ xoá 1 bảng thì trigger DAG của bảng đó (`<bảng>_pipeline`). Nạp lại khối lớn (vd ~10M dòng sales) nên tắt Superset/Trino để dành RAM.

### ⚠️ Lưu ý khi xoá
- **Xoá bronze thì xoá luôn silver + quarantine**: watermark silver (`_ingested_at`) lấy từ chính bảng silver; chỉ xoá bronze thì silver MERGE dữ liệu mới đè lên cũ, dòng không còn trong nguồn mới vẫn nằm lại silver.
- **Không xoá `audit.etl_run_log`** (lịch sử chạy).
- `DELETE FROM` chỉ tạo snapshot mới → **khôi phục được**:
  ```bash
  # Tìm snapshot trước lần xoá
  docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "SELECT snapshot_id, committed_at, operation FROM iceberg.bronze.\"sales\$snapshots\" ORDER BY committed_at DESC"
  # Trino
  docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "CALL iceberg.system.rollback_to_snapshot('bronze', 'sales', <snapshot_id>)"
  # hoặc Spark SQL
  # CALL lakehouse.system.rollback_to_snapshot('bronze.sales', <snapshot_id>)
  ```
- **Không dùng `docker compose down -v` để "xoá dữ liệu"** — xoá luôn volume Postgres = mất metadata Airflow, Superset và Iceberg catalog. Dừng stack thì dùng `docker compose stop`.

---

## 5. Chạy bù & xử lý lại một khoảng ngày (backfill)

Pipeline đọc theo **mốc (watermark) lấy từ chính bảng đích**, không theo `logical_date` của Airflow. Vì vậy:

| Nhu cầu | Cách làm |
|---|---|
| Lỡ vài ngày không chạy | Chạy `full_pipeline_DAG` **1 lần, không config** (hoặc đợi lịch 07:00). Job tự đọc hết phần chưa nạp |
| Xử lý lại khoảng ngày **đã nạp** (nguồn sửa dữ liệu, sửa bug logic) | Trigger `full_pipeline_DAG` **kèm config** `from_date` / `to_date` (bên dưới) |

**Không dùng `airflow dags backfill`**: mỗi ngày backfill chỉ đọc "phần mới", không xử lý lại đúng ngày đó.

### Cách kích hoạt xử lý lại

**Giao diện Airflow** (http://localhost:8083): `full_pipeline_DAG` → ▶ → **Trigger DAG w/ config** → điền **Xử lý lại từ ngày** / **đến ngày** → **Trigger**.

**Dòng lệnh** (PowerShell 5.1 phải viết `\"` trong JSON, nếu không dấu `"` bị mất khi chuyển cho docker):
```powershell
docker compose exec airflow-scheduler airflow dags trigger full_pipeline_DAG --conf '{\"from_date\":\"2026-12-05\",\"to_date\":\"2026-12-07\"}'
```

Chỉ muốn nạp lại Bronze: trigger DAG `bronze` với cùng config; Silver/Gold nhận dữ liệu ở lượt chạy sau.

### Điều gì xảy ra
1. **Bronze** (`bronze_ingestor.py --from-date ... --to-date ...`): bỏ qua mốc, đọc lại khoảng ngày
   - Oracle: `updated_at >= from_date AND updated_at < to_date + 1 ngày`
   - CSV: các file `data/<bảng>/YYYY-MM-DD.csv` có ngày trong khoảng
   - **Ghi thêm** vào Bronze (dòng trùng phân biệt bằng `_batch_code`), audit ghi `load_mode = 'reload'`
2. **Silver / Gold** không cần làm gì: mốc của 2 tầng này là thời điểm nạp (`_ingested_at`, `_silver_updated_at`) nên tự nhận các dòng vừa nạp lại rồi MERGE theo khoá. Bản cũ hơn không đè bản mới hơn; tracked columns không đổi thì SCD2 không sinh version mới.
3. **Quarantine** ghi thêm lần nữa các dòng lỗi của khoảng đó (append-only) → đếm số dòng lỗi theo `batch_code`.

### Điều kiện
- 4 DAG `full_pipeline_DAG`, `bronze`, `silver`, `gold` đang **unpause** (DAG con bị pause → lượt chạy treo ở *queued*).
- `to_date` **không vượt ngày đã nạp gần nhất** (vượt → task bronze Failed). Lý do: nạp khoảng nằm sau mốc làm mốc nhảy qua các ngày ở giữa → các ngày đó bị bỏ sót mãi. Xem mốc hiện tại:
  ```sql
  SELECT _source_system, max(updated_at) AS moc_oracle, max(_file_date) AS moc_csv
  FROM iceberg.bronze.sales GROUP BY 1;
  ```
- Mỗi lượt 1 khoảng liền nhau; `max_active_runs=1` nên lượt sau xếp hàng chờ lượt trước.

### Kiểm tra kết quả
```sql
SELECT target_table, source_system, status, watermark_from, watermark_to, rows_read, rows_written, started_at
FROM iceberg.audit.etl_run_log
WHERE load_mode = 'reload'
ORDER BY started_at DESC;
```
`watermark_from` / `watermark_to` = khoảng ngày đã xử lý lại; `rows_read` = số dòng của khoảng đó. Các task silver/gold cùng `batch_code` (run id) phải `SUCCESS`.

<!-- HẾT `docs/lenh-van-hanh-giam-sat.md` -->

---

<a id="tl-8"></a>

# [8] `docs/luong-superset-chi-tiet.md`

_Sửa lần cuối: Trang 2026-12-05_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Tài liệu chi tiết từng luồng hoạt động — Superset (Không dùng Dashboard)

Tài liệu này mô tả chi tiết **4 luồng hoạt động độc lập** của bài toán khai thác **Apache Superset** trong dự án Lakehouse (`project-de`) theo hướng **Data Platform & DataOps** (không xây dựng Dashboard):

1. **Luồng 1 — SQL Lab:** Truy vấn trực tiếp dữ liệu Iceberg qua Trino, lưu truy vấn (`Saved Queries`) và lịch sử chạy (`Query History`).
2. **Luồng 2 — RBAC:** Kiểm soát truy cập theo vai trò (`Admin`, `DE_Custom`, `Analyst_Custom`), bảo vệ dữ liệu PII và dữ liệu vận hành.
3. **Luồng 3 — Superset Native Alert:** Tự động kiểm tra điều kiện lỗi dữ liệu định kỳ bằng SQL (Celery Beat + Redis + Celery Worker) và gửi email cảnh báo qua SMTP (Mailpit).
4. **Luồng 4 — Automated Report (SQL Lab + Airflow):** Lập lịch chạy SQL bằng Airflow, xuất file CSV/Excel và gửi email báo cáo tự động (không cần tạo Chart hay Dashboard). *Hướng mở rộng, chưa triển khai.*

---

## "Luồng" (Flow) là gì?

Trong hệ thống Data Platform chạy bằng Docker Compose, **một luồng** là hành trình từng bước của yêu cầu và dữ liệu đi qua các container trong mạng nội bộ `lakehouse_net` — bắt đầu từ lúc **người dùng thao tác** (hoặc **bộ lập lịch kích hoạt**) cho đến khi **trả về kết quả** (bảng dữ liệu, thông báo chặn quyền, hoặc email cảnh báo/báo cáo).

Hiểu rõ từng luồng giúp nhóm:
- Biết chính xác **container nào cần bật** để tính năng đó chạy được.
- Biết **lỗi nằm ở khâu nào** khi debug (Superset, Trino, Iceberg, Redis hay SMTP).
- Trình bày mạch lạc từng kịch bản khi demo bảo vệ dự án.

---

## LUỒNG 1: SQL Lab — Truy vấn & Lưu SQL trên Lakehouse

### Mục tiêu
Chứng minh Superset đóng vai trò **cổng truy vấn dữ liệu tập trung (SQL Workbench)** đọc trực tiếp các bảng Iceberg thông qua Trino mà không cần mở terminal hay tạo Dashboard.

### Sơ đồ luồng

```mermaid
sequenceDiagram
    actor User as Người dùng (DE / Analyst)
    participant Web as Superset Web (:8088)
    participant PG as Postgres (Superset Metadata)
    participant Trino as Trino Coordinator (HTTPS :8443)
    participant Iceberg as Iceberg REST + MinIO

    User->>Web: 1. Mở SQL Lab, viết/chọn Saved Query & bấm Run
    Web->>PG: 2. Lưu trạng thái query (RUNNING) vào Query History
    Web->>Trino: 3. Gửi SQL qua HTTPS với tài khoản superset_service
    Trino->>Iceberg: 4. Lấy metadata bảng từ Iceberg REST & đọc file Parquet trên MinIO
    Iceberg-->>Trino: 5. Trả dữ liệu đã lọc/tổng hợp
    Trino-->>Web: 6. Trả tập kết quả (rows)
    Web->>PG: 7. Cập nhật Query History (SUCCESS, thời gian chạy, số dòng)
    Web-->>User: 8. Hiển thị bảng kết quả & cho phép Save Query / Export CSV
```

### Diễn giải từng bước
1. **Kết nối nguồn dữ liệu:** Admin khai báo URI `trino://superset_service@trino:8443/iceberg`, nhập CA và thông tin xác thực rồi bật *Expose in SQL Lab*. [Cách nối Superset với Trino](xac-thuc-trino.md#6-nối-superset-sql-lab-với-trino)
2. **Gửi truy vấn:** Người dùng mở `SQL → SQL Lab`, chọn database `Trino - Iceberg`, chọn schema (`audit`, `quarantine`, `silver`, `gold`) rồi bấm **Run**.
3. **Ghi vết chạy:** Superset ghi nhận 1 bản ghi mới vào Postgres (metadata DB của Superset) để theo dõi tiến độ.
4. **Thực thi truy vấn:** Superset gửi câu SQL đến Trino qua `https://trino:8443`. Trino lập kế hoạch và thực thi truy vấn.
5. **Đọc Lakehouse:** Trino hỏi **Iceberg REST Catalog** để biết danh sách file Parquet mới nhất (snapshot hiện tại), sau đó đọc file từ **MinIO** và thực hiện `WHERE / GROUP BY / JOIN`.
6. **Trả kết quả & Lưu trữ:** Trino trả kết quả về Superset Web hiển thị dạng bảng. Người dùng bấm **Save** để lưu vào **Saved Queries** cho lần sau dùng lại.

### Các câu SQL mẫu dùng cho dự án
- **`OPS_Monitor_ETL_Runs`** (xem log chạy các job Spark):
  ```sql
  SELECT dag_id, job_name, target_table, status, rows_read, rows_written, duration_sec, started_at
  FROM iceberg.audit.etl_run_log
  ORDER BY started_at DESC
  LIMIT 20;
  ```
- **`DQ_Quarantine_Summary`** (xem tổng hợp bản ghi lỗi Data Quality):
  ```sql
  SELECT table_rejects, _source_system, _error_code, COUNT(*) AS rejected_rows
  FROM iceberg.quarantine.silver_rejects
  GROUP BY table_rejects, _source_system, _error_code
  ORDER BY rejected_rows DESC;
  ```
- **`BIZ_Sales_By_Channel`** (khai thác dữ liệu kinh doanh tầng Silver/Gold):
  ```sql
  SELECT DATE_TRUNC('month', order_date) AS order_month, sales_channel,
         COUNT(DISTINCT order_id) AS total_orders, SUM(quantity) AS total_units
  FROM iceberg.silver.sales
  WHERE is_deleted = false
  GROUP BY 1, 2
  ORDER BY 1 DESC, 2;
  ```

### Service Docker tham gia
- `superset`, `postgres`, `trino`, `iceberg-rest`, `minio` *(đều đã có sẵn trong `docker-compose.yml`)*.

---

## LUỒNG 2: RBAC — Phân quyền truy cập người dùng & Bảo vệ dữ liệu PII

### Mục tiêu
Chứng minh hệ thống kiểm soát được **ai được xem dữ liệu nào**, ngăn người dùng phân tích (`Analyst`) truy cập dữ liệu thô (`bronze`), dữ liệu kỹ thuật (`audit`, `quarantine`) và đặc biệt là dữ liệu nhạy cảm **PII** (`silver.customers` chứa họ tên, ngày sinh).

### Sơ đồ luồng

```mermaid
flowchart LR
    U["Người dùng đăng nhập\n(admin / de_user / analyst_user)"] --> W["Superset Web\n(SQL Lab / Menu)"]
    W --> FAB{"Cổng bảo mật RBAC\n(Flask-AppBuilder)\nKiểm tra Role & Permission"}

    FAB -- "Có quyền\n(schema_access / datasource_access)" --> T["Trino (HTTPS :8443)"]
    T --> I["Iceberg Tables\n(Đọc dữ liệu & trả kết quả)"]

    FAB -- "Không có quyền\n(VD: Analyst đọc audit/PII\nhoặc vào quản lý User/Role)" --> B["CHẶN NGAY (403 Forbidden)\nAccess Denied\nKhông gửi query xuống Trino"]
```

### Diễn giải từng bước
1. **Thiết lập trước (Admin thực hiện):**
   - Vào `Settings → Security → List Roles` tạo 2 Role tùy chỉnh: `DE_Custom` và `Analyst_Custom`.
   - Vào `Settings → Security → List Users` tạo 2 tài khoản `de_user` (gán `DE_Custom`) và `analyst_user` (gán `Analyst_Custom`).
2. **Xác thực & Nạp quyền:** Khi user đăng nhập, lớp bảo mật **FAB (Flask-AppBuilder)** của Superset nạp toàn bộ danh sách quyền (`permissions`) gắn với Role của user đó từ bảng metadata trong Postgres.
3. **Kiểm tra quyền trước khi chạy SQL:**
   - **Nếu user mở menu quản trị (`Security / Database Connections`):** FAB ẩn menu hoặc trả về lỗi `403 Access Denied` nếu không phải `Admin`.
   - **Nếu user chạy SQL trong SQL Lab:** Superset phân tích câu SQL để biết câu lệnh đang chạm tới **Database / Schema / Table** nào, rồi đối chiếu với quyền của Role:
     - **Nhánh hợp lệ (ALLOW):** Ví dụ `analyst_user` query `iceberg.gold.*`, hoặc `de_user` query `iceberg.audit.etl_run_log` → Superset cho phép gửi câu SQL xuống Trino.
     - **Nhánh bị chặn (DENY):** Ví dụ `analyst_user` query `iceberg.silver.customers` (PII) hoặc `iceberg.quarantine.silver_rejects` → **bị chặn ngay tại Superset**, Trino hoàn toàn không nhận được truy vấn, màn hình báo `Access Denied`.

### Bảng phân quyền đề xuất cho dự án

| Tài khoản | Role | `bronze` | `audit` / `quarantine` | `silver.customers` (PII) | `gold` | Quản lý User/Role |
|---|---|---|---|---|---|---|
| `admin` | `Admin` | ✅ | ✅ | ✅ | ✅ | ✅ |
| `de_user` | `DE_Custom` | ✅ | ✅ | ✅ | ✅ | ❌ |
| `analyst_user` | `Analyst_Custom` | ❌ | ❌ | ❌ | ✅ | ❌ |

> **Lưu ý kỹ thuật khi cấu hình Role:** Role mặc định `sql_lab` chỉ mở giao diện SQL Lab, **không tự cấp quyền đọc Database/Schema**. Cần gán rõ quyền `schema access on [Trino - Iceberg].[gold]` (hoặc `datasource access` theo từng bảng cụ thể) cho `Analyst_Custom`.

### Service Docker tham gia
- `superset`, `postgres`, `trino`, `iceberg-rest`, `minio` *(không cần thêm container mới)*.

---

## LUỒNG 3: Superset Native Alert — Cảnh báo tự động lỗi dữ liệu (Không cần Dashboard)

### Mục tiêu
Tận dụng cơ chế **Alerts** có sẵn của Superset để tự động quét bảng `iceberg.quarantine.silver_rejects` (hoặc `iceberg.audit.etl_run_log`) theo lịch định kỳ. Hễ phát hiện bản ghi vi phạm Data Quality hoặc job Spark bị `FAILED` thì tự động gửi email cảnh báo kèm dữ liệu CSV về hộp thư nhóm vận hành — **không cần dựng Dashboard**.

### Sơ đồ luồng

```mermaid
sequenceDiagram
    participant Beat as superset-beat (Lịch cron)
    participant Redis as Redis (:6379)
    participant Worker as superset-worker (Celery)
    participant PG as Postgres (Metadata)
    participant Trino as Trino + Iceberg
    participant Mail as Mailpit SMTP (:1025 / UI :8025)

    Beat->>Redis: 1. Đến lịch (VD: mỗi 2 phút), đẩy task "reports.scheduler"
    Redis->>Worker: 2. Worker nhận task từ hàng đợi
    Worker->>PG: 3. Đọc danh sách Alert đang bật (Alert_DQ_Quarantine_Detected)
    Worker->>Trino: 4. Chạy SQL Condition: SELECT COUNT(*) FROM iceberg.quarantine.silver_rejects
    Trino-->>Worker: 5. Trả kết quả đếm (reject_count)

    alt reject_count == 0 (Không lỗi)
        Worker->>PG: 6a. Ghi Execution Log = "Not Triggered" (Không gửi mail)
    else reject_count > 0 (Có bản ghi lỗi DQ)
        Worker->>Trino: 6b. Lấy dữ liệu bảng lỗi từ 1 Chart Table độc lập (dạng CSV/Text)
        Trino-->>Worker: Trả nội dung CSV
        Worker->>Mail: 7. Gửi Email cảnh báo kèm CSV qua SMTP (mailpit:1025)
        Worker->>PG: 8. Ghi Execution Log = "Success (Triggered)"
        Note over Mail: Mở http://localhost:8025 xem email cảnh báo live
    end
```

### Diễn giải từng bước
1. **Lập lịch (`superset-beat`):** Container `superset-beat` chạy ngầm như chiếc đồng hồ hẹn giờ. Mỗi phút nó kiểm tra xem có Alert nào đến giờ chạy theo cron (ví dụ `*/2 * * * *` khi demo) rồi gửi yêu cầu vào `redis`.
2. **Xếp hàng (`redis`):** Đóng vai trò trạm trung chuyển (Message Broker) giữ các job chờ chạy để không làm nặng container web chính `superset`.
3. **Thực thi điều kiện (`superset-worker`):** Container `superset-worker` lấy job từ Redis, đọc cấu hình Alert trong Postgres và gửi câu **SQL Condition** xuống **Trino**:
   ```sql
   SELECT COUNT(*) AS reject_count
   FROM iceberg.quarantine.silver_rejects
   WHERE _quarantined_at >= CURRENT_TIMESTAMP - INTERVAL '1' DAY;
   ```
4. **Đánh giá ngưỡng:**
   - Nếu `reject_count = 0`: Không thỏa điều kiện `> 0` → Worker kết thúc im lặng, tránh gửi email rác.
   - Nếu `reject_count > 0`: Điều kiện kích hoạt (**Triggered**).
5. **Tạo nội dung đính kèm (không cần Dashboard):**
   - Trong Superset, Alert native yêu cầu chọn một đối tượng hiển thị nội dung (Chart hoặc Dashboard).
   - Ta chỉ tạo **1 Chart dạng Table độc lập** (không cần đưa vào Dashboard nào) và chọn định dạng gửi là **CSV hoặc Text**.
   - **Lợi ích:** Chọn CSV/Text giúp **không cần cài trình duyệt Chromium/Playwright** để chụp ảnh màn hình PNG/PDF (giảm rất nhiều dung lượng image và lỗi khi dựng Docker).
6. **Gửi Email (`mailpit`):** Worker gửi mail qua giao thức SMTP tới `mailpit:1025`. Khi demo, chỉ cần mở trình duyệt vào `http://localhost:8025` là thấy email cảnh báo nhảy vào ngay lập tức.

### Service Docker tham gia (đã có trong `docker-compose.yml`)
- `redis` (image `redis:7.4.12-alpine`)
- `superset-worker` (dùng chung image `lakehouse-superset:3.1.0`, chạy `celery worker`)
- `superset-beat` (dùng chung image `lakehouse-superset:3.1.0`, chạy `celery beat`)
- `mailpit` (image `axllent/mailpit`, port SMTP `1025`, Web UI `8025`)
- `"ALERT_REPORTS": True`, `CeleryConfig` và `SMTP_*` đã cấu hình trong `infrastructure/superset/superset_config.py`.

---

## LUỒNG 4: Automated Report — Báo cáo định kỳ bằng Airflow + SQL (Không cần Chart & Dashboard)

> **Trạng thái: hướng mở rộng, chưa triển khai.** Repo chưa có `daily_report_dag.py`; mục này mô tả cách làm nếu nhóm cần báo cáo tự động.

### Mục tiêu
Nếu yêu cầu đặt ra là **hoàn toàn không tạo cả Chart lẫn Dashboard** trên Superset, ta kết hợp **Superset SQL Lab** (nơi chuẩn hóa và lưu câu SQL nghiệp vụ) với **Airflow** (nơi lập lịch chạy SQL, xuất file `.csv`/`.xlsx` và gửi email báo cáo).

### Sơ đồ luồng

```mermaid
sequenceDiagram
    participant Sched as Airflow Scheduler (:8083)
    participant Py as Task PythonOperator (daily_report_dag)
    participant Trino as Trino (HTTPS :8443)
    participant Gold as Iceberg Gold / Audit
    participant Mail as Mailpit SMTP (:1025 / UI :8025)

    Note over Py: Sử dụng đúng câu SQL đã kiểm chứng & lưu trong Superset SQL Lab
    Sched->>Py: 1. Đến lịch ngày (hoặc bấm Trigger DAG khi demo)
    Py->>Trino: 2. Kết nối Trino bằng thư viện Python (trino) & chạy SQL
    Trino->>Gold: 3. Đọc bảng tầng Gold (doanh thu) & Audit (trạng thái ETL)
    Gold-->>Trino: Trả dữ liệu tổng hợp
    Trino-->>Py: 4. Nhận kết quả dạng danh sách / DataFrame
    Py->>Py: 5. Xuất file báo cáo daily_sales_report_YYYY-MM-DD.csv
    Py->>Mail: 6. Gửi Email đính kèm file CSV qua SMTP (mailpit:1025)
    Note over Mail: Mở http://localhost:8025 tải file CSV kiểm chứng
```

### Diễn giải từng bước
1. **Chuẩn hóa SQL trên Superset:** Team viết và kiểm tra câu SQL tổng hợp (tầng Gold / Audit) ngay trên **Superset SQL Lab**, sau đó lưu lại dưới dạng Saved Query (đóng vai trò "nguồn SQL chuẩn").
2. **Lập lịch trên Airflow:** DAG `infrastructure/airflow/dags/daily_report_dag.py` chạy sau `sales_pipeline` qua Dataset `lakehouse://gold` (task `done` cuối `sales_pipeline` phát ra), hoặc Trigger thủ công.
3. **Truy vấn dữ liệu qua Trino:** Khi triển khai luồng báo cáo này, cấu hình client của task Airflow dùng `https://trino:8443`, CA lab và tài khoản dịch vụ được cấp cho báo cáo. Task chạy SQL trên tầng Gold/Audit. [Trino Python client · Basic authentication và chứng chỉ](https://github.com/trinodb/trino-python-client#authentication-mechanisms)
4. **Xuất file báo cáo:** Python ghi kết quả ra file `.csv` (hoặc `.xlsx` bằng `pandas` / `csv` chuẩn của Python).
5. **Gửi Email đính kèm:** Dùng thư viện `smtplib` (có sẵn trong Python) gửi email đính kèm file CSV vào `mailpit:1025`.
6. **Nghiệm thu:** Trên Airflow Webserver (`:8083`) thấy task xanh (`success`), mở Mailpit (`:8025`) thấy email báo cáo có file đính kèm mở ra đúng số liệu tầng Gold.

### Service Docker tham gia
- `airflow-webserver`, `airflow-scheduler`, `trino`, `iceberg-rest`, `minio` *(đã có sẵn)* + `mailpit` *(dùng chung với Luồng 3)*.

---

## Bảng tổng hợp nhanh 4 luồng (Tiện đưa vào Slide thuyết trình)

| STT | Tên luồng | Không cần Dashboard? | Không cần Chart? | Luồng đi chính | Kết quả chứng minh khi demo |
|---|---|---|---|---|---|
| **1** | **SQL Lab** | ✅ Có | ✅ Có | Browser → Superset → Trino → Iceberg | Chạy 3 Saved Queries (`audit`, `quarantine`, `gold`), xem Query History |
| **2** | **RBAC** | ✅ Có | ✅ Có | Browser → Superset FAB Gate → (Chặn 403 / Cho qua Trino) | `analyst_user` bị chặn đọc PII (`silver.customers`) & `audit`, chỉ đọc được `gold` |
| **3** | **Alert Native** | ✅ Có | ⚠️ Dùng 1 Table Chart độc lập (CSV/Text) | Beat → Redis → Worker → Trino → Mailpit | Bảng Quarantine có dòng lỗi → tự gửi email cảnh báo vào Mailpit (`:8025`) |
| **4** | **Auto Report** *(chưa triển khai)* | ✅ Có | ✅ Có | Airflow DAG → Trino → Xuất CSV → Mailpit | Trigger DAG → nhận email kèm file `.csv` báo cáo trong Mailpit (`:8025`) |

<!-- HẾT `docs/luong-superset-chi-tiet.md` -->

---

<a id="tl-9"></a>

# [9] `docs/ops-dashboard-guide.md`

_Sửa lần cuối: khoaii1604 2026-12-09_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Ghi chú thiết kế Ops Dashboard trên Superset

> Để dựng dashboard đang được tạo từ code trên máy thành viên, dùng [hướng dẫn dựng Ops Dashboard](ops-dashboard-quickstart.md). Tài liệu này là phần tham khảo nếu muốn tự thiết kế thêm dataset/chart bằng giao diện.

## 1. Dữ liệu hiện có và những điểm còn thiếu

### Có thể làm ngay với kết nối `airflow_db`

- DAG Runs: trạng thái, loại lần chạy, thời điểm bắt đầu/kết thúc và thời lượng từ `public.dag_run`.
- Task Instances: trạng thái, thời lượng, số lần thử từ `public.task_instance`.
- DAG được đăng ký, bật/tắt và tạm dừng: từ `public.dag`.

Các bảng này là metadata nội bộ của Airflow, không phải bảng log văn bản. Cấp cho Superset quyền `SELECT` tối thiểu; không cấp quyền ghi hoặc quyền quản trị Airflow.

### Docker metrics trong dashboard hiện tại

`monitoring/collect_docker.py` đọc Docker Engine API và ghi snapshot vào `airflow.ops.docker_container_metrics`. Script tự tạo schema/bảng nếu chưa có, nhưng hiện chỉ thu thập một lần mỗi khi được gọi; chưa có lịch chạy collector tự động.

Schema `ops` nằm trong PostgreSQL volume local của từng máy. Thành viên khác không nhận được rows từ Git; họ chạy collector trên máy mình để ghi snapshot từ các container local của họ. Chi tiết các bước xem [hướng dẫn dựng Ops Dashboard](ops-dashboard-quickstart.md).

Các bước SQL thủ công bên dưới là lựa chọn thay thế để tự tạo dataset/chart; không cần làm chúng nếu dùng các script dashboard trong repo.

## 2. Phác thảo dashboard và quy tắc width

Superset dùng lưới **12 cột** cho mỗi hàng. `width` là đơn vị lưới, không phải pixel. Tổng width các chart cùng hàng không được vượt 12.

| Bố cục một hàng | Tổng | Dùng khi |
|---|---:|---|
| 4 chart × 3 | 12 | KPI nhỏ, 4 chỉ số cùng mức ưu tiên |
| 3 chart × 4 | 12 | KPI có nhãn dài hơn |
| 2 chart × 6 | 12 | Biểu đồ hoặc bảng cần đọc chi tiết |
| 1 chart × 12 | 12 | Bảng chi tiết dài hoặc biểu đồ xu hướng chính |

Đừng kéo chart bằng mắt đến gần hết chiều ngang rồi xếp chart khác vào cùng hàng. Khi chỉnh dashboard, dùng kích thước/đường biên của chart và kiểm tra tổng width mỗi hàng. Nếu một hàng bị tràn hoặc chart bị ép quá hẹp, đổi thành hai hàng; đừng giảm font hay nhồi thêm chart.

### Thứ tự các hàng đề xuất

1. **KPI vận hành:** 4 thẻ, mỗi thẻ width 3 — tổng DAG đang hoạt động, DAG paused, DAG run failed trong khoảng thời gian chọn, task đang chạy.
2. **Tổng quan pipeline:** trạng thái DAG Runs (width 4) + xu hướng DAG Runs theo thời gian (width 8).
3. **DAG gần đây:** bảng DAG Run gần nhất, width 12.
4. **Task:** task theo trạng thái (width 4) + thời lượng Task theo thời gian (width 8).
5. **Hạ tầng:** bảng trạng thái dịch vụ (width 6) + CPU/RAM container theo thời gian (width 6). Chỉ thêm hàng này khi đã có nguồn metrics tương ứng.
6. **Chi tiết điều tra:** bảng task failed và lỗi gần đây, width 12.

Nên làm dashboard này thành một trang overview, sau đó thêm một dashboard chi tiết Pipeline nếu bảng bắt đầu quá dài. Tránh đặt tất cả storage, Spark, Trino, DQ và incident chart lên trang đầu; chỉ thêm khi đã có nguồn dữ liệu đáng tin cậy.

## 3. Tạo Virtual Dataset cho Airflow

### Bước 1 — Kiểm tra quyền và tên bảng

Trong **SQL → SQL Lab**, chọn database `airflow_db` và chạy:

```sql
-- Xác nhận tài khoản Superset đọc được các bảng metadata Airflow.
SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'public'
  AND table_name IN ('dag', 'dag_run', 'task_instance')
ORDER BY table_name;
```

Nếu thiếu bảng hoặc gặp lỗi quyền, nhờ quản trị PostgreSQL cấp quyền `SELECT` cho đúng user Superset. Không đổi dữ liệu trong các bảng metadata này.

### Bước 2 — Dataset danh sách DAG

Chọn **SQL Lab → Save → Save dataset**, đặt tên `airflow_dags`. Dataset này dùng để đếm DAG active, paused và inactive. Trong Airflow, `active/paused` là trạng thái DAG definition; `running/failed` là trạng thái DAG Run, không gộp chung một biểu đồ trạng thái.

```sql
-- Một dòng tương ứng một DAG đã được ghi nhận trong metadata DB.
SELECT
    dag_id,
    is_active,
    is_paused,
    CASE
        WHEN NOT is_active THEN 'inactive'
        WHEN is_paused THEN 'paused'
        ELSE 'active'
    END AS dag_status
FROM public.dag;
```

Tạo KPI từ dataset này:

- Tổng DAG: `COUNT(dag_id)`.
- Active: lọc `dag_status = 'active'`, metric `COUNT(dag_id)`.
- Paused: lọc `dag_status = 'paused'`, metric `COUNT(dag_id)`.
- Nếu cần hiển thị DAG inactive, tạo thêm KPI hoặc bảng riêng; đừng gộp inactive vào paused.

### Bước 3 — Dataset DAG Runs

Lưu câu SQL sau thành dataset `airflow_dag_runs`. Câu truy vấn giữ một dòng cho mỗi run để Superset tự nhóm theo thời gian, trạng thái hoặc DAG ID.

```sql
-- Một dòng tương ứng một lần chạy DAG.
-- duration_seconds là NULL khi run chưa kết thúc, để không đánh đồng
-- run đang chạy với run hoàn thành có thời lượng bằng 0.
SELECT
    dag_id,
    run_id,
    run_type,
    state AS run_status,
    execution_date,
    start_date,
    end_date,
    CASE
        WHEN start_date IS NOT NULL AND end_date IS NOT NULL
        THEN EXTRACT(EPOCH FROM (end_date - start_date))
        ELSE NULL
    END AS duration_seconds
FROM public.dag_run;
```

Tạo chart:

- **DAG Runs theo trạng thái:** chart Pie/Donut hoặc Bar; dimension `run_status`, metric `COUNT(run_id)`.
- **Xu hướng thành công/thất bại:** Time-series Bar; time column `execution_date`, metric `COUNT(run_id)`, group by `run_status`; lọc các trạng thái cần theo dõi.
- **Bảng DAG Run gần nhất:** Table; các cột `dag_id`, `run_id`, `run_status`, `run_type`, `execution_date`, `start_date`, `end_date`, `duration_seconds`; sort `start_date` giảm dần.
- **DAG failed gần đây:** duplicate chart bảng run, thêm filter `run_status = failed`.
- **Thời lượng DAG:** Big Number/Time-series dựa trên `duration_seconds`; loại bỏ giá trị NULL và chọn khoảng ngày qua native time filter.

`COUNT(run_id)` là số **lượt chạy**, không phải số DAG khác nhau. Đặt tên KPI là “DAG Runs” nếu đang đếm lượt chạy; chỉ dùng “Số DAG” khi đếm `dag_id` duy nhất.

### Bước 4 — Dataset Task Instances

Lưu câu SQL thành dataset `airflow_task_instances`.

```sql
-- Một dòng tương ứng một Task Instance trong một DAG Run.
-- Thời lượng chỉ có giá trị khi task đã có cả thời điểm bắt đầu và kết thúc.
SELECT
    dag_id,
    task_id,
    run_id,
    state AS task_status,
    start_date,
    end_date,
    CASE
        WHEN start_date IS NOT NULL AND end_date IS NOT NULL
        THEN EXTRACT(EPOCH FROM (end_date - start_date))
        ELSE NULL
    END AS duration_seconds,
    try_number,
    max_tries,
    GREATEST(COALESCE(try_number, 1) - 1, 0) AS retry_count
FROM public.task_instance;
```

Tạo chart:

- **Task theo trạng thái:** Bar; dimension `task_status`, metric `COUNT(task_id)`. Dùng native filter theo khoảng thời gian/DAG nếu cần.
- **Task đang chạy:** Big Number; filter `task_status = running`, metric `COUNT(task_id)`.
- **Task failed gần đây:** Table; filter `task_status = failed`, sort `start_date` giảm dần.
- **Thời gian thực thi:** Time-series Line/Bar; time column `start_date`, metric `AVG(duration_seconds)`; bỏ task chưa có `end_date`.
- **Task detail:** Table width 12; gồm `dag_id`, `task_id`, `run_id`, `task_status`, thời điểm, `duration_seconds`, `try_number`, `max_tries`, `retry_count`.

`retry_count` ở đây là ước lượng từ `try_number - 1`; nó không cho biết chính xác từng attempt thất bại. Không dùng số Task failed thay cho số lần retry. Thông báo lỗi đầy đủ thường nằm trong log Task, không nằm trong các cột cơ bản của `task_instance`; cung cấp link/mở log Airflow để điều tra thay vì bịa cột `error_message`.

### Bước 5 — Tạo chart và native filters

Với mỗi dataset vừa lưu:

1. Vào **Charts → + Chart**, chọn dataset và chart phù hợp ở trên.
2. Trong tab **Data**, chọn metric, dimension và cột thời gian đúng tên. Đặt tên chart dễ phân biệt `DAG Run` với `DAG`.
3. Chọn **Save**, lưu chart vào workspace hiện tại.
4. Mở dashboard, bật **Edit dashboard → Add charts** để thêm chart.
5. Bật **Edit filters → Add/Edit filters** và thêm filter thời gian cùng `dag_id`. Chỉ áp dụng filter cho chart dùng dataset có cột tương ứng.
6. Lưu dashboard, đổi sang chế độ xem, chọn một DAG và một khoảng thời gian để kiểm tra các chart có lọc đồng bộ.

Tên menu có thể hơi khác tùy phiên bản Superset. Nếu chart không hiện dữ liệu, mở chart riêng và chạy lại truy vấn trước khi chỉnh bố cục.

## 4. Service health không phải Docker health

Dashboard hiện tại đọc health/resource metrics từ Docker Engine qua `monitoring/collect_docker.py`; repo không dùng `ops.service_health` làm nguồn cho các chart Docker. Nếu sau này cần đo endpoint HTTP/TCP riêng, hãy thiết kế collector và bảng tương ứng riêng, không dùng dữ liệu đó thay cho Docker Healthcheck.

## 5. Bổ sung CPU/RAM/disk và trạng thái Docker

Collector hiện tại lưu `collected_at`, tên/image container, trạng thái Docker, health status, CPU, RAM và writable-layer size. Dataset `mon_docker_containers` trong `monitoring/superset_datasets.py` chọn snapshot mới nhất cho mỗi container từ `ops.docker_container_metrics`; điểm điều phối setup nằm ở `monitoring/superset_dashboard_setup.py`.

Để có snapshot mới, chạy collector trước khi refresh dashboard. `docker stats` không tự lưu lịch sử; nếu muốn chart lịch sử theo thời gian hoặc cập nhật tự động, cần triển khai thêm lịch chạy collector. `disk_size_mb` là dung lượng writable layer, không phải tổng dung lượng host hay Docker volumes. Container không khai báo healthcheck được hiển thị `UNKNOWN`.

## 6. Kiểm tra số liệu trước khi bàn giao

Đối chiếu cùng một khoảng thời gian giữa Superset và Airflow UI:

1. Lọc đúng DAG ID và khoảng thời gian.
2. So sánh một vài `run_id`, `state`, `start_date`, `end_date` với trang DAG Runs trong Airflow.
3. So sánh Task Instance theo `dag_id`, `task_id`, `run_id` với trang task trong Airflow.
4. Đảm bảo run/task đang chạy có duration NULL thay vì duration giả bằng 0.
5. Kiểm tra timestamp/timezone; chọn timezone dashboard phù hợp với Asia/Ho_Chi_Minh.
6. Nếu dùng `ops`, xác nhận `MAX(collected_at)` đang tăng và collector không báo lỗi.
7. Xác nhận chart đếm lượt chạy không bị trình bày thành số DAG duy nhất.

## 7. Thứ tự triển khai đề xuất

Với dashboard đã có trong repo, dùng [hướng dẫn dựng Ops Dashboard](ops-dashboard-quickstart.md): bật stack, cài dependency, chạy collector một lần, rồi chạy `monitoring/draw_dashboard.py`. Chỉ dùng các bước SQL thủ công phía trên nếu muốn tạo một dashboard khác hoặc thay đổi dataset/chart riêng.

<!-- HẾT `docs/ops-dashboard-guide.md` -->

---

<a id="tl-10"></a>

# [10] `docs/ops-dashboard-quickstart.md`

_Sửa lần cuối: khoaii1604 2026-12-09_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Dựng Ops Dashboard trên máy thành viên

Hướng dẫn này tái tạo dashboard **“Giám sát vận hành Lakehouse”** từ code sau khi clone/pull repo. Dashboard và dữ liệu được tạo trong các dịch vụ local của từng máy; không cần import database dump từ máy khác.

## Dashboard lấy dữ liệu từ đâu?

- Pipeline Airflow đọc trực tiếp các bảng metadata trong PostgreSQL database `airflow`, schema `public`.
- Trạng thái và tài nguyên Docker được thu thập từ Docker Engine API, rồi ghi thành snapshot vào `airflow.ops.docker_container_metrics`.
- `monitoring/draw_dashboard.py` tạo/cập nhật database connection, virtual datasets, charts và layout dashboard trong Superset.
- `monitoring/collect_docker.py` hiện chạy **một lần mỗi lần gọi**, chưa có collector chạy định kỳ. Tải lại dashboard chỉ truy vấn lại dữ liệu đã có; muốn Docker metrics mới thì chạy collector trước.
- Database volume của mỗi thành viên là riêng. Collector ghi trạng thái container trên máy đang chạy nó, không lấy snapshot của người khác.

## 1. Chuẩn bị môi trường

Nếu đây là máy mới, làm trước các bước dựng máy trong [dung-may-moi.md](./dung-may-moi.md), đặc biệt là tạo `.env`, cấu hình Fernet key và chứng chỉ Trino.

Mở PowerShell ở thư mục gốc repo. Đảm bảo `.env` có `COMPOSE_PROJECT_NAME=lakehouse` như [.env.example](../.env.example). Nếu đổi tên Compose project, xem phần [Lỗi không tìm thấy container](#lỗi-không-tìm-thấy-container-docker).

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose config --quiet
```

Giữ `.env` riêng trên máy và không commit/chia sẻ mật khẩu trong đó.

## 2. Khởi động Airflow, PostgreSQL và Superset

Docker Desktop phải đang chạy. Từ thư mục gốc repo:

```powershell
docker compose up -d --build oracle-db spark-worker trino airflow-scheduler airflow-webserver superset mailpit
docker compose ps -a
```

Compose tự khởi động PostgreSQL, các bước init và những service phụ thuộc. Đợi Airflow Scheduler và Superset khỏe mạnh trước khi đi tiếp:

- Airflow: <http://localhost:8083>
- Superset: <http://localhost:8088>
- Tài khoản Superset: các biến `SUPERSET_ADMIN_USER` và `SUPERSET_ADMIN_PASSWORD` trong `.env`.

Nếu Airflow database chưa có DAG runs, các chart pipeline có thể chưa có lịch sử để hiển thị. Docker metrics có thể thu thập riêng, không cần trigger một pipeline chỉ để dựng dashboard.

## 3. Cài Python dependency cho các script

`collect_docker.py` cần Docker SDK. Có thể dùng virtual environment để không cài package vào Python toàn máy:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

## 4. Thu thập Docker snapshot

Chạy từ thư mục gốc repo khi Docker Desktop và Compose services đang hoạt động:

```powershell
.\.venv\Scripts\python.exe monitoring\collect_docker.py
```

Collector tự tạo schema `ops` và bảng `ops.docker_container_metrics` nếu chưa có, sau đó chèn một snapshot cho các service container thuộc Compose project. Khi thành công, lệnh in số container đã lưu.

Kiểm tra snapshot mới nhất trong database Airflow:

```powershell
docker compose exec -T postgres psql -U airflow -d airflow -c "SELECT COUNT(*) AS rows, MAX(collected_at) AS latest_snapshot FROM ops.docker_container_metrics;"
```

`rows` phải lớn hơn 0 và `latest_snapshot` phải gần thời điểm vừa chạy collector.

## 5. Tạo dashboard trong Superset

Chạy script sau từ thư mục gốc repo:

```powershell
.\.venv\Scripts\python.exe monitoring\draw_dashboard.py
```

Script đăng nhập Superset bằng thông tin trong `.env`, tạo/cập nhật connection `airflow_db`, datasets, charts và layout dashboard. Khi hoàn tất, mở URL dashboard được in ở cuối output. Dashboard có tên **“Giám sát vận hành Lakehouse”**.

`draw_dashboard.py` gọi phần tạo dataset/chart ở `monitoring/superset_dashboard_setup.py`; không cần tự tạo từng chart trong giao diện Superset. Có thể chạy dashboard Ops và DQ từ một điểm setup chung:

```powershell
python -X utf8 -m monitoring.superset_dashboard_setup ops
python -X utf8 -m monitoring.superset_dashboard_setup dq
python -X utf8 -m monitoring.superset_dashboard_setup all
```

`ops` là mặc định nếu không truyền đối số. Cấu hình riêng vẫn tách theo chức năng: dataset ở `superset_datasets.py`, chart Ops ở `superset_charts.py`, SQL DQ ở `monitoring/sql/dq_dashboard/` và chart DQ ở `dq_dashboard_charts.py`.

## 6. Cập nhật dữ liệu khi sử dụng

1. Airflow charts đọc metadata hiện có từ PostgreSQL mỗi khi Superset chạy lại truy vấn.
2. Docker charts hiển thị snapshot cuối cùng đã ghi. Để cập nhật Docker metrics: chạy lại `collect_docker.py`, sau đó refresh trang hoặc chart trong Superset.
3. Nếu chỉ refresh Superset mà không chạy collector, Docker metrics vẫn là snapshot cũ. Hiện tại repo chưa cấu hình auto-refresh dashboard hoặc collector theo lịch.

## Xử lý lỗi thường gặp

### Superset báo thiếu `ops.docker_container_metrics`

Chạy `collect_docker.py` trước khi chạy `draw_dashboard.py`, rồi kiểm tra collector có báo số container đã lưu không.

### Collector không tìm thấy container Docker

Kiểm tra `docker compose ps` và giá trị Compose project:

```powershell
docker compose config --services
Select-String '^COMPOSE_PROJECT_NAME=' .env
```

Collector mặc định lọc label `lakehouse`. Nếu `.env` dùng tên project khác, đặt biến môi trường cho lần chạy đó, ví dụ:

```powershell
$env:DOCKER_COMPOSE_PROJECT = "ten_project_cua_ban"
.\.venv\Scripts\python.exe monitoring\collect_docker.py
```

### Script không đăng nhập được Superset

Kiểm tra Superset đã healthy tại <http://localhost:8088> và `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` trong `.env` đúng với tài khoản local.

## Dữ liệu có được chia sẻ qua Git không?

Không. Git chỉ chứa code tạo dashboard và cấu trúc bảng; dữ liệu nằm trong volume PostgreSQL local. Mỗi thành viên chạy collector sẽ có metrics của Docker trên máy mình. Muốn cả nhóm xem chung dữ liệu, cần một PostgreSQL/collector tập trung và cấu hình các máy gửi dữ liệu về đó; không chia sẻ volume hoặc commit database dump vào repo.

Khi dừng stack, dùng `docker compose stop` để giữ database và dashboard đã tạo. Tránh `docker compose down -v` nếu không muốn xóa volume dữ liệu local.

<!-- HẾT `docs/ops-dashboard-quickstart.md` -->

---

<a id="tl-11"></a>

# [11] `docs/platform/ban-do-ha-tang.md`

_Sửa lần cuối: ngntrongnam24 2026-12-08_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Bản đồ hạ tầng: mỗi thành phần để làm gì

> Tài liệu chính để trình bày và bảo vệ phần Data Platform. Đọc file này trước. Chi tiết nằm ở 3 tài liệu:
> - **Kiến trúc:** [`docs/architecture/technical-architecture.md`](../architecture/technical-architecture.md)
> - **Dựng và kiểm tra trên máy mới:** [`docs/dung-may-moi.md`](../dung-may-moi.md)
> - **Vận hành:** [`van-hanh-platform.md`](van-hanh-platform.md). **Xử lý lỗi** theo 4 nhóm lỗi ở trang 12 của đề bài: [`runbook-ha-tang.md`](runbook-ha-tang.md)
>
> Ý nghĩa từng trường trong compose: [`docs/docker-compose-guide.md`](../docker-compose-guide.md).

## 1. Ba lớp

```mermaid
flowchart LR
    subgraph Lõi["Lõi theo đề bài"]
        Nguon[Oracle + CSV] --> Spark
        Airflow -->|gửi job| Spark
        Spark -->|Bronze / Silver / Gold| Iceberg[Iceberg REST]
        Iceberg -->|file| MinIO
        Iceberg -->|metadata| Postgres
        Trino -->|đọc bảng| Iceberg
    end
    subgraph MoRong["Công cụ mở rộng của nhóm"]
        SQLLab[Superset SQL Lab] -->|SQL qua HTTPS| Trino
    end
    subgraph VanHanh["Vận hành"]
        Init[minio-init, airflow-init, superset-init]
        Backup[pg-backup]
        LogClean[airflow-log-cleanup]
        Mail[Mailpit]
    end
```

- **Lõi:** những gì đề bài bắt buộc. Thiếu một thành phần là không chạy được pipeline.
- **Mở rộng:** Superset, công cụ đề bài giao cho nhóm 5. Nhóm dùng SQL Lab, không làm dashboard.
- **Vận hành:** không chứa dữ liệu nghiệp vụ. Chúng giúp dựng lại được, sao lưu được, và có cảnh báo.

## 2. Đáp ứng 10 hạng mục checkpoint của đề bài

| # | Hạng mục | Đáp ứng bằng | Cách chứng minh khi demo |
|---|---|---|---|
| 1 | Container hoạt động | 19 service, đều có healthcheck và giới hạn RAM | `python infrastructure/scripts/platform_check.py` mục 1 |
| 2 | MinIO có bucket `lakehouse` | `minio` + `minio-init` (tạo bucket, bật versioning, user riêng cho ứng dụng) | Mục 2; MinIO Console `localhost:9001` |
| 3 | Bronze, Silver, Gold | Namespace `bronze`, `silver`, `gold`, kèm `quarantine` và `audit` | Mục 3; `SHOW SCHEMAS FROM iceberg` |
| 4 | Bảng Iceberg | `iceberg-rest`, catalog lưu trong Postgres | Mục 3, 5 |
| 5 | Spark chạy pipeline | `spark-master` + `spark-worker`; Airflow gửi job | Airflow UI `localhost:8083`; mục 4 |
| 6 | Trino truy vấn Iceberg | `trino` (HTTPS, có mật khẩu) | Mục 5, 8; SQL Lab `localhost:8088` |
| 7 | Kiểm tra null, duplicate, completeness | Code DE (`BaseSilver.rules`), kết quả ở `audit.dq_check_results` và `quarantine` | Truy vấn bảng audit |
| 8 | Chạy lại không nhân đôi | MERGE theo khoá + watermark (DE); Platform đã kiểm chạy lại 2 lần | `docs/dung-may-moi.md` bước 11 |
| 9 | Log, hướng dẫn xử lý lỗi | Log Airflow, `docker compose logs`, email lỗi qua Mailpit, sao lưu hằng ngày | `runbook-ha-tang.md`; `van-hanh-platform.md` mục 5 (sao lưu) |
| 10 | Tài liệu kiến trúc, triển khai, công cụ mở rộng | 3 tài liệu ở đầu trang + `docs/luong-superset-chi-tiet.md` | Mở file |

## 3. Từng service: vì sao có, bỏ đi thì sao

Cột RAM là giới hạn `mem_limit`, không phải mức dùng thật.

| Service | Lớp | Vì sao cần | Bỏ đi thì | RAM |
|---|---|---|---|---|
| `oracle-db` | Lõi | Nguồn dữ liệu theo đề bài. Image dẫn xuất từ `gvenzl/oracle-xe` | Không có nguồn Oracle | 2,5 GB |
| `minio` | Lõi | Lưu file dữ liệu (S3) | Không có chỗ lưu bảng | 1 GB |
| `postgres` | Lõi | Một Postgres, 3 database riêng (user riêng): catalog Iceberg, Airflow, Superset | Mất catalog, Airflow, Superset | 1 GB |
| `iceberg-rest` | Lõi | Danh mục bảng Iceberg chung cho Spark và Trino | Spark và Trino không thấy cùng bảng | 640 MB |
| `spark-master`, `spark-worker` | Lõi | Chạy ETL; worker 2 core, 2 GB | Không có ETL | 0,5 + 3,5 GB |
| `trino` | Lõi | SQL trên Iceberg; đọc Oracle để đối chiếu | Không truy vấn được | 1,5 GB |
| `airflow-webserver`, `airflow-scheduler` | Lõi | Lập lịch và chạy DAG. Scheduler chứa Spark driver nên được 3 GB | Phải chạy job bằng tay | 1,5 + 3 GB |
| `superset` | Mở rộng | SQL Lab cho người dùng. Superset nối Trino bằng tài khoản `superset_service` chỉ được đọc | Mất công cụ mở rộng | 1,5 GB |
| `redis`, `superset-worker`, `superset-beat` | Mở rộng | Hàng đợi Celery cho Superset Alerts & Reports của DataOps | **Đang chờ DataOps xác nhận còn dùng hay không** ([bàn giao mục 8](ban-giao/dataops-2026-12-09.md)). Nếu không dùng thì gỡ: còn 16 service, bớt khoảng 1,75 GB | 0,25 + 1 + 0,5 GB |
| `minio-init`, `airflow-init`, `superset-init` | Vận hành | Chạy một lần rồi thoát: tạo bucket, user, schema DB, tài khoản admin | Phải làm tay mỗi lần dựng máy | chỉ lúc khởi động |
| `pg-backup` | Vận hành | Sao lưu 3 database Postgres hằng ngày, giữ 14 ngày | Mất catalog thì mất mọi bảng | 256 MB |
| `airflow-log-cleanup` | Vận hành | Xoá log Airflow cũ hơn 30 ngày (chạy khi gọi) | Đĩa phình dần | 64 MB |
| `mailpit` | Vận hành | Hộp thư thử: nhận email DAG lỗi, không gửi ra ngoài | Không thấy cảnh báo | 128 MB |

## 4. Những câu mentor dễ hỏi

| Câu hỏi | Trả lời ngắn |
|---|---|
| Sao Trino phải HTTPS và mật khẩu? | Trino chỉ cho bật đăng nhập bằng mật khẩu khi chạy HTTPS. Không có đăng nhập thì ai vào SQL Lab cũng có toàn quyền, kể cả đọc dữ liệu cá nhân ở Oracle. Tài khoản dịch vụ chỉ được đọc `iceberg` (`infrastructure/trino/etc/rules.json`). |
| Sao phải tự build image Oracle? | Image gốc thiếu quyền setuid cho `oradism`, nên Oracle báo lỗi ORA-00800 mỗi lần khởi động. Dockerfile chỉ thêm 2 lệnh để sửa đúng chỗ đó. |
| Sao Spark chỉ chạy một job một lúc? | Worker chỉ có 2 core và 2 GB. Pool `spark` 1 slot cho job xếp hàng thay vì tranh RAM rồi bị kill. |
| Spark gọi catalog là `lakehouse`, Trino gọi là `iceberg`? | Cùng một danh mục Iceberg REST và cùng bucket. Chỉ là tên đặt trong cấu hình mỗi engine. |
| Vì sao chọn RAM 12 GB? | Theo máy yếu nhất của nhóm. Chi tiết ở `van-hanh-platform.md` mục 2. |
| Sao Airflow dùng LocalExecutor? | Chạy trên một máy, không cần Celery. |
| Sao không có Grafana, Ranger, OpenMetadata? | Đề bài cấm trùng công cụ mở rộng giữa các nhóm; những công cụ đó thuộc nhóm khác. Nhóm 5 dùng Superset. |
| Sao MinIO dùng image `bitnamilegacy`? | MinIO Inc. đã khoá pull công khai image chính thức (2025). |
| Dữ liệu Oracle thật ở đâu? | Chỉ trên máy DE (nhóm chốt phương án C, 08/12). Máy khác dùng bộ dữ liệu thử. Sao lưu Oracle bằng Data Pump: `van-hanh-platform.md` mục 5. |
| Sao trong catalog có `legacy_20261206`, `legacy_20261206b`? | Bảng cũ được đổi tên, không xoá, ngày 06/12: lần đầu khi đổi mô hình dữ liệu, lần sau trước khi thử máy 12 GB. Giữ để còn đối chiếu. Xem `van-hanh-platform.md` mục 6. |
| Sao dừng stack phải chờ lâu? | Docker Desktop chỉ chờ khoảng 3 s rồi kill. `stop_grace_period` cho Oracle 60 s, các service khác 30 s, để tắt sạch, không hỏng dữ liệu. |

## 5. Công cụ kiểm tra: hai mức

**Mức 1, dùng khi demo.** Một lệnh kiểm 13 điểm, in PASS/FAIL:
```powershell
python infrastructure/scripts/platform_check.py
```

**Mức 2, nâng cao.** Platform dùng để nghiệm thu "0 lỗi, 0 cảnh báo". Không bắt buộc theo đề bài; chỉ trình bày khi được hỏi.

| Công cụ | Việc |
|---|---|
| `quet_log.py` + `canh_bao_chap_nhan.txt` | Quét log mọi service. Dòng nào không có trong danh sách cảnh báo đã giải thích thì báo KHÔNG ĐẠT |
| `platform_check_ephemeral.py` | Cố ý gây lỗi (tắt service, sai mật khẩu…) để chứng minh mục kiểm tra phát hiện được |
| `stack_thu.ps1` + `docker-compose.test.yml` | Dựng một stack thử riêng (volume, cổng, mật khẩu riêng) để thử mà không đụng stack chính |
| `doi_soat_du_lieu_thu.py`, `infrastructure/testdata/` | Sinh dữ liệu thử có kết quả biết trước, rồi đối chiếu từng tầng |

Kết quả nghiệm thu: `nghiem-thu/bao-cao-nghiem-thu-2026-12.md`.

## 6. Đề xuất dọn (chưa làm)

| Thứ | Thuộc | Đề xuất |
|---|---|---|
| `redis`, `superset-worker`, `superset-beat` | Platform, chờ DataOps | Gỡ nếu DataOps không dùng Alerts & Reports |
| `legacy_20261206`, `legacy_20261206b` | Platform | Xoá sau khi nhóm chắc chắn không cần đối chiếu (là xoá dữ liệu, cần duyệt) |
| `ports.txt`, `db_design_oracle.ipynb` ở thư mục gốc | Platform | **Đã xoá 10/12.** Danh sách cổng xem `danh-sach-cong.txt` |
| `dashboard.md`, `oracle_lakehouse_table_structures_2.xlsx` ở thư mục gốc | DataOps / DE | **Đã xoá 10/12.** Thiết kế bảng xem `docs/design/oracle_lakehouse_table_structures.xlsx` (đủ các sheet của bản cũ) |

<!-- HẾT `docs/platform/ban-do-ha-tang.md` -->

---

<a id="tl-12"></a>

# [12] `docs/platform/ban-giao/dataops-2026-12-08.md`

_Sửa lần cuối: ngntrongnam24 2026-12-08_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Bàn giao cho DataOps (Platform, 08/12/2026)

> **Trạng thái 09/12/2026:** commit `9ce0ce8` của DataOps chưa giải quyết mục 1 và 2 và còn thêm lỗi mới. Xem [bản 2](dataops-2026-12-09.md).

Platform **không sửa** code của DataOps (`infrastructure/airflow/dags/`, `infrastructure/airflow/plugins/`, `tests/`). Mỗi mục dưới đây có: file, vấn đề, bằng chứng, đề xuất, cách kiểm. Bằng chứng lấy từ stack thử dựng mới (`lakehouse_test`) và stack chính, đã che bí mật.

## 1. `gold_dag.py` không build `gold.dim_customers` (đã báo miệng, ghi lại để đối chiếu)

- **File:** `infrastructure/airflow/dags/gold_dag.py`
- **Vấn đề:** docstring ghi `fact_sales >> gold_dim_customers >> done`, nhưng code chỉ có `[dim_products, dim_stores, dim_date] >> fact_sales >> done`; không có `gold_task("dim_customers")`.
- **Bằng chứng:**
  - Stack thử dựng mới: `TABLE_NOT_FOUND: Table 'iceberg.gold.dim_customers' does not exist`. Đối soát khớp 39/42; cả 3 mục lệch đều do thiếu bảng này.
  - Stack chính: bảng vẫn còn (1.009.846 dòng) nhưng là **dữ liệu cũ**, không còn task nào cập nhật nó. Phân khúc khách hàng BR-12 tính từ `fact_sales` sẽ lệch dần.
- **Đề xuất:** thêm `dim_customers = gold_task("dim_customers")` và nối `fact_sales >> dim_customers >> done`, đúng như docstring.
- **Cách kiểm:** trên stack thử, chạy `python infrastructure/scripts/doi_soat_du_lieu_thu.py --project lakehouse_test`, kết quả phải khớp 42/42; chạy `platform_check.py`, mục 5 phải PASS.

## 2. Cảnh báo `IngestOperator.execute cannot be called outside TaskInstance!` ở mọi task bronze

- **File:** `infrastructure/airflow/plugins/ingest_operator.py`
- **Vấn đề:** Airflow 2.9.3 bọc mọi hàm `execute` bằng `ExecutorSafeguard` (`airflow/models/baseoperator.py`, quanh dòng 377–402). TaskInstance gọi `execute` kèm một "sentinel". `IngestOperator.execute` nhận sentinel đó, rồi gọi `super().execute(context)`. Hàm `execute` của `SparkSubmitOperator` cũng được bọc, nhưng lần gọi này không có sentinel, nên Airflow in WARN. Nếu một ngày `allow_nested_operators=False` thì task sẽ **lỗi luôn**.
- **Bằng chứng:** 8/8 task bronze trong lượt chạy 08/12 đều có dòng `{baseoperator.py:400} WARNING - IngestOperator.execute cannot be called outside TaskInstance!`. `quet_log.py` xếp dòng này vào mã `DO-01` (loại bàn giao, vẫn KHÔNG ĐẠT).
- **Đề xuất:** gọi thẳng hàm gốc chưa bọc của lớp cha, không thay đổi hành vi:
  ```python
  def execute(self, context):
      try:
          # Gọi hàm gốc của SparkSubmitOperator (không qua lớp bọc ExecutorSafeguard lần 2)
          SparkSubmitOperator.execute.__wrapped__(self, context)
      except AirflowException as error:
          ...
  ```
  Hoặc kiểm tra changelog của bản Airflow định nâng cấp xem cơ chế này đã được sửa chưa.
- **Cách kiểm:**
  - Chạy DAG `bronze` trên stack thử.
  - `python infrastructure/scripts/quet_log.py --project lakehouse_test --since <mốc>` không còn `DO-01`.
  - Task không có dữ liệu mới vẫn ra trạng thái Skipped (mã thoát 99).

## 3. (Ưu tiên thấp) Silver và gold vẫn chạy job Spark khi không có dữ liệu mới

- **File:** `infrastructure/airflow/dags/silver_dag.py`, `gold_dag.py`
- **Thực tế đã đo** (stack thử, 08/12, lượt chạy lại cùng dữ liệu `nghiem_thu_lan1_20261208`):
  - 8/8 task bronze Skipped; 5 task silver và 5 task gold vẫn `success`.
  - **Không bảng dữ liệu nào có snapshot mới** (bronze, silver, quarantine, gold đều 0 snapshot mới sau 07:24:15 UTC). Số dòng không đổi. Gold dùng watermark `_silver_updated_at` nên không ghi lại dữ liệu; chỉ ghi `audit.etl_run_log` và `audit.dq_check_results`.
  - Chi phí còn lại là khởi động khoảng 10 job Spark, tức khoảng 11 phút trên tổng 20 phút của lượt chạy lại.
- **Đề xuất (không bắt buộc):** bỏ qua task silver/gold khi bronze không có dữ liệu mới. Ví dụ `ShortCircuitOperator`, hoặc cho silver thoát với mã 99 giống bronze.
- **Cách kiểm:** chạy lại cùng dữ liệu; task silver/gold ra Skipped; số snapshot không đổi (giống kết quả trên).

## 4. Thông báo: Platform đã gỡ mount `tests/dataops_task1/dags`

- **File:** `docker-compose.yml` (thuộc Platform)
- **Lý do:** DataOps đã xoá các DAG test trong thư mục này khi merge `testpipeline`. Hai file còn lại (`dataops_notifications.py`, `task1_common.py`) không chứa DAG và không được file nào import. Airflow vì vậy in `No viable dags retrieved from /opt/airflow/dags/dataops_task1/task1_common.py` ở mỗi lượt quét DAG: 40 lần trong khoảng 2 giờ.
- **Nếu còn cần mount này:** báo Platform để thêm lại. Nên kèm `.airflowignore` cho các file helper, hoặc chuyển chúng vào `plugins/`.

<!-- HẾT `docs/platform/ban-giao/dataops-2026-12-08.md` -->

---

<a id="tl-13"></a>

# [13] `docs/platform/ban-giao/dataops-2026-12-09.md`

_Sửa lần cuối: ngntrongnam24 2026-12-08_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Bàn giao cho DataOps, bản 2 (Platform, 09/12/2026)

Bản này kiểm lại commit `9ce0ce8` ("sua lai DAG") của DataOps bằng **chạy thật** trên stack thử dựng mới. Bản trước là [dataops-2026-12-08.md](dataops-2026-12-08.md).

Platform **không sửa** code của DataOps. Mọi bằng chứng đã che bí mật.

## Tóm tắt

| # | Vấn đề | Kết quả kiểm | Trạng thái |
|---|---|---|---|
| 0 | Merge `f161199` không đưa thay đổi DAG của DataOps vào nhánh | Đọc git | Cần thống nhất ai merge |
| 1 | `customers_pipeline` gọi `gold_task("customers")` | Task fail, `sales_pipeline` không bao giờ chạy | **Lỗi mới** |
| 2 | `gold_dag`: `dim_customers` chạy **trước** `fact_sales` | Task fail, `fact_sales` không được tạo | **Lỗi mới** (mục 1 bản trước chưa xong) |
| 3 | `IngestOperator` gọi `super().execute()` | DO-01 vẫn còn 28 lần | Chưa sửa (mục 2 bản trước) |
| 4 | Comment "nối tiếp" sai sau khi bronze chạy song song | Đọc code | Sửa comment |
| 5 | `silver_tables.yaml` là file của DE | Đọc git | Cần DE xác nhận |
| 6 | `monitoring/superset_setup.py` dùng tài khoản chủ DB Airflow | Đọc code | Rủi ro bảo mật |
| 7 | `monitoring/collect_docker.py` mặc định project `lakehouse` | Đọc code | Sai tên project |
| 8 | Superset Alerts & Reports còn dùng không? (quyết định giữ hay gỡ 3 service Celery) | Đọc git | Câu hỏi |

Kết quả đối soát dữ liệu thử: **35/42**. Bản DAG đang nằm trong nhánh đạt 39/42, nên bản `9ce0ce8` kém hơn: gold không còn `fact_sales`.

## Cách đã kiểm

- **Stack thử** `lakehouse_test`:
  - Worktree dựng từ `f161199`.
  - Lấy đúng 7 file DataOps từ `9ce0ce8`: `infrastructure/airflow/dags/{bronze_dag,customers_pipeline,gold_dag,sales_pipeline,stores_pipeline}.py`, `infrastructure/airflow/plugins/dag_common.py`, `src/config/silver_tables.yaml`.
  - Dùng bộ dữ liệu thử của Platform (`sinh_du_lieu_thu.py`). Không có import error.
- **Phép thử A**, đường medallion: trigger `full_pipeline_DAG`, chạy bronze, silver rồi gold. Thời gian 08/12, 15:02–16:09 UTC.
- **Phép thử B**, đường từng bảng: trigger `customers_pipeline`, `stores_pipeline`, `products_pipeline`, và bật `sales_pipeline`. Thời gian 16:10–16:32 UTC.
- **Kiểm kết quả:**
  - `doi_soat_du_lieu_thu.py --project lakehouse_test`;
  - `quet_log.py --project lakehouse_test --since <mốc> --log-airflow <logs của worktree>`.

## 0. Merge `f161199` không có thay đổi DAG của DataOps

- Commit `f161199`, "Merge origin/testpipeline (adopt monitoring, keep DE/Platform tests and DAGs)", **giữ DAG cũ**. Vì vậy cả 7 file trên trong nhánh `ngntrongnam` vẫn là bản trước `9ce0ce8`.
- Merge này có nhận `monitoring/`. Nó cũng xoá `infrastructure/superset/ops_dashboard.py` và `setup_alerts_reports.py`.
- **Cần thống nhất:** ai merge bản DAG đã sửa, vào nhánh nào. Không merge nguyên `9ce0ce8`: hai lỗi 1 và 2 dưới đây sẽ làm hỏng gold.

## 1. `customers_pipeline.py`: `gold_task("customers")` không tồn tại

- **Code `9ce0ce8`:** `[oracle, csv] >> silver_task("customers") >> gold_task("customers") >> done_task("customers")`.
- **Vì sao lỗi:** `src/serving/gold_runner.py` khai báo `--tables` với `choices` lấy từ `gold_tables.yaml`. File đó không có bảng `customers`, nên argparse thoát với mã 2.
- **Bằng chứng** (`thu_B_dataops` và lần chạy theo lịch, cả hai đều fail):
  ```
  gold_runner.py: error: argument --tables: invalid choice: 'customers'
    (choose from 'dim_date', 'dim_products', 'dim_stores', 'fact_sales', 'dim_customers')
  customers_pipeline: gold_customers failed -> done upstream_failed
  sales_pipeline: 0 lần chạy
  ```
- **Hậu quả:**
  - `done` không chạy, nên Dataset `lakehouse://customers` **không bao giờ** được phát.
  - `sales_pipeline` lên lịch theo 3 Dataset master, nên không bao giờ chạy.
  - `daily_report` (chờ `lakehouse://gold`) cũng không chạy.
- **Đề xuất:** bỏ `gold_task("customers")`. `dim_customers` đã nằm trong `sales_pipeline`, sau `fact_sales`:
  ```python
  [oracle, csv] >> silver_task("customers") >> done_task("customers")
  ```
- **Cách kiểm:**
  - Trigger 3 DAG master; `customers_pipeline` success.
  - `sales_pipeline` tự chạy theo Dataset; `airflow dags list-runs -d sales_pipeline` có 1 lần chạy.

## 2. `gold_dag.py`: `dim_customers` phải chạy **sau** `fact_sales`

- **Code `9ce0ce8`:** `[dim_products, dim_stores, dim_date, dim_customers] >> fact_sales >> done`.
- **Vì sao lỗi:**
  - `src/serving/tables/dim_customers.py` đọc `gold.fact_sales` để tính phân khúc BR-12.
  - Docstring của chính DAG ghi `... >> gold_fact_sales >> gold_dim_customers >> done`.
  - `sales_pipeline` cũng xếp đúng thứ tự này.
- **Bằng chứng:** gold `manual__2026-12-08T15:03:13` và lần chạy `2026-12-07`, cả hai đều fail:
  ```
  AnalysisException: [TABLE_OR_VIEW_NOT_FOUND] The table or view `lakehouse`.`gold`.`fact_sales` cannot be found.
  gold_dim_customers failed -> gold_fact_sales upstream_failed -> done upstream_failed
  full_pipeline_DAG: run_gold failed
  ```
- **Đối soát 35/42.** Bảy mục lệch:
  - `dim_customers 0 vs silver 300/200`;
  - `fact_sales 0 vs silver 3000/2000`;
  - `Table 'iceberg.gold.fact_sales' does not exist`;
  - tổng `quantity` gold `None`.
- **Lưu ý trên stack đang có dữ liệu:** `fact_sales` đã tồn tại từ trước, nên task **không lỗi**. Khi đó `dim_customers` tính trên `fact_sales` của **lần chạy trước**, và phân khúc khách hàng trễ 1 ngày mà không ai biết. Lỗi chỉ lộ ra trên máy dựng mới.
- **Đề xuất:**
  ```python
  [dim_products, dim_stores, dim_date] >> fact_sales >> dim_customers >> done
  ```
- **Cách kiểm:** trên stack thử dựng mới, `doi_soat_du_lieu_thu.py` phải khớp **42/42**, và `platform_check.py` mục 5 phải PASS.

## 3. DO-01 vẫn còn: `IngestOperator.execute cannot be called outside TaskInstance!`

- `infrastructure/airflow/plugins/ingest_operator.py` **không đổi** trong `9ce0ce8`; dòng 12 vẫn là `super().execute(context)`.
- **Bằng chứng:** `quet_log` ghi 16 lần ở phép thử A và 12 lần ở phép thử B, đều mã DO-01.
- **Đề xuất:** giữ như bản trước. Gọi `SparkSubmitOperator.execute.__wrapped__(self, context)` thay cho `super().execute(context)`. Platform đã kiểm: thuộc tính `__wrapped__` có trên Airflow 2.9.3 trong image.
- **Cách kiểm:** chạy `bronze` trên stack thử. `quet_log` không còn DO-01, và task không có dữ liệu mới vẫn ra Skipped.

## 4. `sales_pipeline.py`, `stores_pipeline.py`: comment "nối tiếp" không còn đúng

- **Code:** `[bronze_task(..., "oracle"), bronze_task(..., "csv")]  # nối tiếp: 2 nguồn ghi chung bảng bronze.*`. Hai task nay là **song song**.
- **Đánh giá:**
  - Đổi sang song song là hợp lý: `silver_task` dùng `none_failed_min_one_success`. Khi chạy nối tiếp, silver chỉ thấy task CSV, nên lỗi Oracle bị che.
  - Hai task ghi cùng một bảng Iceberg. Nay chúng không chạy đồng thời chỉ nhờ pool `spark` có 1 slot (`dag_common.SPARK_ARGS`).
- **Đề xuất:** sửa comment cho đúng, ví dụ `# song song trong DAG, nhưng pool spark 1 slot nên không ghi đồng thời vào bronze.*`. Nếu sau này tăng slot pool, cần tách ra nối tiếp.

## 5. `src/config/silver_tables.yaml`: `sales.depends_on: [customers, products, stores]`

- Đây là file của **DE**, nên DE cần xác nhận thay đổi này.
- **Kèm đánh giá ảnh hưởng:**
  - `depends_on` được `silver_runner` dùng để làm gì: thứ tự chạy, hay kiểm tra khoá ngoại?
  - Khi chạy riêng `--tables sales`, có cần 3 bảng master đã có dữ liệu không?
  - Job có vẫn idempotent không?
- Phép thử A cho silver sales success trên dữ liệu thử. Điều này chưa chứng minh được trường hợp master trống.

## 6. `monitoring/superset_setup.py`: kết nối Superset dùng tài khoản chủ DB Airflow

- **Code** (khoảng dòng 87): `postgresql+psycopg2://airflow:<AIRFLOW_DB_PASSWORD>@postgres:5432/airflow`, `expose_in_sqllab: True`.
- **Rủi ro:**
  - Mọi người dùng SQL Lab có quyền trên database này sẽ dùng **tài khoản chủ** DB Airflow.
  - Tài khoản đó đọc được bảng `connection` và `variable`, và có quyền ghi.
  - Mật khẩu chủ DB bị lưu thêm một bản trong metadata Superset.
- **Đề xuất:**
  - Tạo role chỉ đọc, ví dụ `airflow_ro`, chỉ có `SELECT` trên `dag_run`, `task_instance`, `dag`.
  - Thêm `AIRFLOW_RO_PASSWORD` vào `.env.example` (Platform hỗ trợ phần `.env` và init SQL nếu cần).
  - Đặt `expose_in_sqllab: False` nếu chỉ phục vụ dashboard.

## 7. `monitoring/collect_docker.py`: tên project mặc định

- `COMPOSE_PROJECT = os.environ.get("DOCKER_COMPOSE_PROJECT", "lakehouse")`. Stack chính hiện tên `projectde_clone_20261127`; stack thử là `lakehouse_test`.
- Hiện tại chạy không đặt biến sẽ báo "Không tìm thấy container service nào".
- **Đề xuất:** đặt `DOCKER_COMPOSE_PROJECT` trong compose/`.env` (Platform làm được nếu DataOps muốn), hoặc lấy từ label `com.docker.compose.project` của chính container.

## 8. Câu hỏi: DataOps còn dùng Superset Alerts & Reports không?

- **Hiện trạng:** ba service `redis`, `superset-worker`, `superset-beat` chỉ phục vụ Superset Alerts & Reports (`ALERT_REPORTS`, `CELERY_CONFIG` trong `infrastructure/superset/superset_config.py`). SQL Lab không cần chúng.
- Script tạo alert `infrastructure/superset/setup_alerts_reports.py` đã bị xoá ở merge `f161199`. `monitoring/` mới chỉ tạo chart và dashboard, không tạo report.
- **Nếu không còn dùng:**
  - Platform gỡ cả ba: stack còn 16 service, bớt khoảng 1,75 GB `mem_limit`, bớt mật khẩu `REDIS_PASSWORD`.
  - Platform thử trên stack thử trước, rồi xin duyệt riêng trước khi áp lên stack chính.
- **Nếu còn dùng:** cho Platform biết alert nào, gửi tới đâu, để ghi vào [bản đồ hạ tầng](../ban-do-ha-tang.md) và giữ chúng.
- **Lưu ý thêm:** đề bài ghi công cụ mở rộng của nhóm 5 là "Superset (bỏ dashboard)". Dashboard giám sát trong `monitoring/` nên được nhóm thống nhất trước khi trình bày.

## Thứ tự đề xuất

1. DataOps sửa mục 1, 2, 3, 4 trên nhánh của mình.
2. DE xác nhận mục 5.
3. Platform chạy lại 2 phép thử trên stack thử dựng mới. Tiêu chí: đối soát 42/42, `quet_log` không còn DO-01 và không có dòng lạ.
4. Merge một lần vào nhánh chung. Không lấy nguyên `9ce0ce8`.

<!-- HẾT `docs/platform/ban-giao/dataops-2026-12-09.md` -->

---

<a id="tl-14"></a>

# [14] `docs/platform/ban-giao/de-2026-12-08.md`

_Sửa lần cuối: ngntrongnam24 2026-12-08_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Bàn giao cho DE (Platform, 08/12/2026)

Platform **không sửa** code của DE (`src/`, `src/config/`, `src/sql/ddl/`, `tests/`). Đây là các câu hỏi và đề xuất cần DE xác nhận.

## 1. `sales.depends_on` đổi thành `[]` trong `src/config/silver_tables.yaml`

- **Thay đổi:** merge `testpipeline` (commit `b5060d4`) đổi `depends_on: [customers, stores, products]` thành `depends_on: []`.
- **Ảnh hưởng:** `src/transform/silver_runner.py:303` dùng `depends_on` để bỏ qua `sales` khi một bảng chiều đã lỗi **trong cùng một lần chạy runner**. Với `[]`, nếu chạy nhiều bảng trong một job mà `customers` lỗi, `sales` vẫn chạy, và kiểm tra khoá ngoại DQ-05 sẽ so với dữ liệu chiều cũ.
  - Với DAG `silver` hiện tại (mỗi bảng một task, `[customers, products, stores] >> sales`), Airflow đã tự chặn `sales` khi task trước lỗi, nên ảnh hưởng thực tế thấp.
- **Cần DE xác nhận:** thay đổi này có cố ý không? Nếu chỉ để chạy riêng được `sales`, nên ghi lý do vào comment YAML.

## 2. Merge `testpipeline` đã xoá khoảng 500 dòng test

- **File bị xoá:**
  - `tests/bronze/test_bronze_ingest.py` (148 dòng)
  - `tests/common/test_dq_audit.py` (57 dòng)
  - `tests/gold/test_gold_core.py` (310 dòng)
- **Ảnh hưởng:** đây là bằng chứng tự động cho mục "Truy vấn và Data Quality" của bảng điểm (kiểm null, trùng khoá, đầy đủ). Khi vấn đáp, câu "DQ được kiểm thế nào?" sẽ mất phần chứng minh bằng test.
- **Cần DE xác nhận:** xoá có chủ ý (ví dụ test đã lỗi thời) hay xoá nhầm khi giải xung đột? Nếu nhầm thì lấy lại từ `6becddd` bằng `git checkout 6becddd -- <file>`, rồi chạy `pytest`.

## 3. Dữ liệu Oracle không tái lập được khi dựng mới

- **Vấn đề:** volume Oracle mới thì rỗng, vì repo không có script nạp dữ liệu nguồn. Người dựng lại từ repo sẽ không có dữ liệu Oracle để chạy pipeline.
- **Platform đã có:** `infrastructure/testdata/sinh_du_lieu_thu.py` sinh bộ dữ liệu thử nhỏ, có kỳ vọng (`ky_vong.json`). Bộ này chỉ được nạp vào **stack thử** (xem `docs/platform/stack-thu.md`).
- **Cần DE quyết định:** dữ liệu Oracle dùng để demo khi chấm lấy từ đâu (bộ 1 triệu dòng hiện tại sinh bằng cách nào), và có cần một script nạp lại hay không.
- **Cập nhật 08/12:** nhóm chốt **phương án C**. Dữ liệu thật chỉ trên máy DE; demo chạy trên máy DE; máy khác dùng bộ dữ liệu thử. DE tự sao lưu Oracle theo runbook Data Pump ở `docs/platform/van-hanh-platform.md` mục 5.

## 4. Đề xuất: trỏ link sang bản đồ hạ tầng (09/12)

- Platform vừa thêm `docs/platform/ban-do-ha-tang.md`. Trang này nêu mỗi service để làm gì, đáp ứng hạng mục nào trong 10 hạng mục checkpoint, và trả lời ngắn các câu mentor dễ hỏi.
- `docs/huong-dan-chay-ha-tang.md` và `docs/lenh-van-hanh-giam-sat.md` là file của DE, Platform không sửa. Đề nghị DE thêm một dòng đầu mỗi file trỏ sang bản đồ hạ tầng, để người đọc không phải đọc 7 tài liệu chồng nhau.

<!-- HẾT `docs/platform/ban-giao/de-2026-12-08.md` -->

---

<a id="tl-15"></a>

# [15] `docs/platform/ban-giao/truong-nhom-2026-12-09.md`

_Sửa lần cuối: ngntrongnam24 2026-12-09_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Biên bản bàn giao hạ tầng cho trưởng nhóm (Platform, 09/12/2026)

Nhánh `ngntrongnam` là bản chốt hạ tầng của Data Platform, giao qua PR vào `main`. Platform không tự merge. Trưởng nhóm nghiệm thu, merge, rồi sửa tiếp phần còn lại theo mục B.

Tài liệu nên đọc:
- [Bản đồ hạ tầng](../ban-do-ha-tang.md): mỗi service để làm gì, đáp ứng hạng mục nào của đề bài. Đọc trước.
- [Báo cáo nghiệm thu 12/2026](../nghiem-thu/bao-cao-nghiem-thu-2026-12.md): ĐẠT / KHÔNG ĐẠT kèm bằng chứng.
- [Dựng máy mới](../../dung-may-moi.md).

## A. Nghiệm thu nhanh

Chạy từ thư mục gốc repo, sau khi đã có `.env` và tài khoản Trino (`dung-may-moi.md` bước 4–5).

| # | Lệnh | Kỳ vọng |
|---|---|---|
| 1 | `docker compose config --quiet` | Không in gì, mã thoát 0 |
| 2 | `docker compose up -d --build`, rồi `docker compose ps -a` | 19 service. Các service chạy lâu đều `healthy`; `*-init` và `airflow-log-cleanup` `Exited (0)` |
| 3 | `python infrastructure/scripts/platform_check.py` | `13/13 PASS`. Máy không có dữ liệu Oracle thật (phương án C): mục 13 FAIL là đúng. Chưa chạy pipeline: mục 3, 5, 8 FAIL là đúng |
| 4 | `python infrastructure/scripts/quet_log.py --since <giờ UTC lúc bật stack>` | `KẾT QUẢ: ĐẠT` (không có dòng lạ) |
| 5 | Mở `docs/platform/ban-do-ha-tang.md` | Mỗi service có một dòng giải thích |

**Kết quả trên stack chính của Platform** (08/12/2026, 17:01 UTC, nhánh tại `871d590`):
- `platform_check`: 13/13 PASS, gồm gold `fact_sales` 1.000.000 dòng, Trino chặn tài khoản dịch vụ đọc Oracle, có sao lưu trong 36 giờ.
- `quet_log` từ lúc bật lại (16:36 UTC): ĐẠT, 0 dòng lạ, 0 dòng của nhóm khác.

## B. Việc trưởng nhóm cần quyết hoặc sửa

Theo mức ưu tiên. Chi tiết, bằng chứng và cách sửa nằm trong file được trỏ tới.

| # | Việc | Ai | Chi tiết |
|---|---|---|---|
| 1 | **Bản DAG của DataOps chưa vào nhánh.** Merge `f161199` giữ DAG cũ. Bản `9ce0ce8` có 2 lỗi làm gold fail: `gold_task("customers")` không tồn tại, và `dim_customers` chạy trước `fact_sales`. Không merge nguyên `9ce0ce8` | DataOps sửa, trưởng nhóm quyết ai merge | [dataops-2026-12-09.md](dataops-2026-12-09.md) mục 0–2 |
| 2 | **Đổi mật khẩu stack.** Mật khẩu trong `.env` của stack chính trùng giá trị từng commit trong `.env.example` (commit `6c2d7aa`, 18/11, nằm trong lịch sử `main`). Repo private, cổng chỉ mở trên `127.0.0.1`, nên rủi ro thấp. Nhưng ai có quyền đọc repo đều biết mật khẩu | Platform làm khi được duyệt: đổi `.env` và `ALTER USER` trên volume đang có | CLAUDE.md, mục Gotchas: mật khẩu |
| 3 | Cảnh báo DO-01 của `IngestOperator`; comment "nối tiếp" sai | DataOps | [dataops-2026-12-09.md](dataops-2026-12-09.md) mục 3, 4 |
| 4 | `sales.depends_on` trong `src/config/silver_tables.yaml`: hai bản đang khác nhau | DE xác nhận | [de-2026-12-08.md](de-2026-12-08.md) mục 1; [dataops-2026-12-09.md](dataops-2026-12-09.md) mục 5 |
| 5 | `monitoring/superset_setup.py` nối Superset vào DB Airflow bằng tài khoản chủ DB; `collect_docker.py` sai tên project | DataOps | [dataops-2026-12-09.md](dataops-2026-12-09.md) mục 6, 7 |
| 6 | Giữ hay gỡ Superset Celery (`redis`, `superset-worker`, `superset-beat`). Dashboard trong `monitoring/` mâu thuẫn với "Superset (bỏ dashboard)" của đề bài | Nhóm quyết | [dataops-2026-12-09.md](dataops-2026-12-09.md) mục 8 |
| 7 | Phương án C: sao lưu Oracle thật bằng Data Pump trước buổi demo | DE | [van-hanh-platform.md](../van-hanh-platform.md) mục 5 |
| 8 | Test bị xoá khi merge `testpipeline` | DE | [de-2026-12-08.md](de-2026-12-08.md) mục 2 |
| 9 | Dọn: namespace `legacy_*`, file lẻ ở thư mục gốc; trỏ link từ 2 tài liệu của DE sang bản đồ hạ tầng | Platform / chủ file | [ban-do-ha-tang.md](../ban-do-ha-tang.md) mục 6; [de-2026-12-08.md](de-2026-12-08.md) mục 4 |

Sau khi DataOps sửa mục 1 và 3, Platform chạy lại phép thử trên stack thử dựng mới. Tiêu chí: `doi_soat_du_lieu_thu.py` khớp 42/42, `quet_log` không còn DO-01.

## C. Thay đổi của Platform so với `main`

PR có 80 commit: 49 của Platform, 16 của DE và DataOps đã merge vào nhánh, còn lại là commit merge. Lấy danh sách của Platform:

```bash
git log --author=ngntrongnam24 origin/main..ngntrongnam --no-merges --oneline
```

| Nhóm | Nội dung | Commit tiêu biểu | Rollback |
|---|---|---|---|
| Compose | Cổng chỉ mở trên `127.0.0.1`; `mem_limit` theo máy 12 GB; healthcheck mọi service; `stop_grace_period`; `dumb-init --single-child`; Airflow gửi mail qua `smtp_default` | `f08f6b7`, `40ed86d`, `174c2ef`, `1e50c4d`, `413a187` | Mỗi chỗ sửa có comment `Rollback:` |
| Bí mật | Mật khẩu chỉ đọc từ `.env`, không ghi trong file cấu hình; MinIO có user ứng dụng riêng thay root | `78c6168`, `d7e9df1` | `git revert` |
| Image | Oracle dẫn xuất (setuid `oradism`, hết ORA-00800); Superset (driver Trino pin, `google-auth`, `exec gunicorn`); Spark, Airflow pin phiên bản và jar có SHA-256 | `d9fbcbf`, `afaa2d0`, `174c2ef` | `git revert` rồi `docker compose up -d --build` |
| Trino | HTTPS + mật khẩu + phân quyền theo file; tài khoản dịch vụ chỉ đọc `iceberg`; bỏ `trino-proxy` | `6becddd`, `666450c` | `docs/xac-thuc-trino.md` |
| Lưu trữ | Bucket `lakehouse` có versioning và tự xoá bản cũ 7 ngày; `pg-backup` hằng ngày, giữ 14 ngày, có diễn tập khôi phục; `airflow-log-cleanup` | `0e0d93e`, `1774adc`, `86b7953` | `van-hanh-platform.md` mục 5, 8 |
| Kiểm tra | `platform_check.py` (13 mục), `quet_log.py` + danh sách cảnh báo chấp nhận, stack thử, dữ liệu thử, đối soát, tiêm lỗi | `1774adc`, `ea53ff2`, `61525bb`, `3411ff7` | Chỉ đọc, không ảnh hưởng stack |
| Tài liệu | Bản đồ hạ tầng, dựng máy mới, vận hành, runbook, báo cáo nghiệm thu, câu hỏi vấn đáp, bàn giao | `871d590`, `288d3d2`, `bca691f`, `c48a3f0` | `git revert` |

Rollback toàn bộ phần Platform: không merge PR. Nếu đã merge: `git revert -m 1 <commit merge>`, rồi `docker compose up -d --build`. Volume dữ liệu không bị ảnh hưởng.

## D. Platform không đụng tới

- Code của DE và DataOps: `src/`, `tests/`, `infrastructure/airflow/dags/`, `infrastructure/airflow/plugins/`, `monitoring/`. Mọi đề xuất nằm trong file bàn giao.
- Ngoại lệ cũ: commit `9ce2159` (02/12, "update airflow") của Platform có sửa DAG, có trước khi nhóm chia quyền sở hữu. Hiện chỉ còn `infrastructure/airflow/dags/alert_smoke_test.py` từ commit đó (`src/pipeline_alerts.py` đã bị xoá); DataOps quyết giữ hay bỏ.

<!-- HẾT `docs/platform/ban-giao/truong-nhom-2026-12-09.md` -->

---

<a id="tl-16"></a>

# [16] `docs/platform/bien-ban-dien-tap-khoi-phuc.md`

_Sửa lần cuối: ngntrongnam24 2026-12-06_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Biên bản diễn tập khôi phục catalog Iceberg — 06/12/2026

> Người thực hiện: Data Platform. Làm theo `van-hanh-platform.md` mục 5, "Diễn tập khôi phục". Chỉ khôi phục vào DB tạm `restore_drill`, **không đụng DB thật**.

## Mục tiêu

Chứng minh rằng nếu DB catalog Iceberg (`iceberg_catalog_lakehouse`) bị hỏng hoặc bị xoá, bản sao lưu tự động có thể dựng lại đầy đủ "mục lục" của mọi bảng.

## Các bước đã làm

| # | Bước | Kết quả |
|---|---|---|
| 1 | Lấy bản sao lưu tự động mới nhất `backups/postgres/20261206T083542Z/iceberg_catalog_lakehouse.dump` | Có |
| 2 | Chép file dump vào container `postgres` | OK |
| 3 | `CREATE DATABASE restore_drill` rồi `pg_restore --no-owner` | OK, không lỗi |
| 4 | Đếm bảng theo namespace trong DB tạm, so với DB thật | **Khớp hoàn toàn** (bảng dưới) |
| 5 | `DROP DATABASE restore_drill`, xoá file tạm | Đã dọn |

| Namespace | DB thật | Bản khôi phục |
|---|---|---|
| `audit` | 2 | 2 |
| `bronze` | 5 | 5 |
| `silver` | 5 | 5 |
| `gold` | 6 | 6 |
| `quarantine` | 1 | 1 |
| `legacy_20261206` | 21 | 21 |
| `legacy_20261206b` | 14 | 14 |

**Thời gian khôi phục: dưới 2 giây.** Catalog chỉ chứa con trỏ tới file metadata trên MinIO, không chứa dữ liệu, nên rất nhỏ.

## Phát hiện trong lúc diễn tập

- **Lỗi:** sau khi Docker khởi động lại (07:35), `pg-backup` chạy trước khi Postgres sẵn sàng. Lần sao lưu đó lỗi `Connection refused`, rồi script **chờ 24 giờ** mới thử lại.
- **Vì sao không ai biết:** healthcheck vẫn báo `healthy` vì bản cũ chưa quá 36 giờ.
- **Đã sửa:** khi lỗi, `infrastructure/backup/pg_backup.sh` thử lại sau 5 phút. Sau khi sửa, bản `20261206T083542Z` được tạo ngay.

## Kết luận

- Bản sao lưu dùng được.
- Quy trình khôi phục ở `van-hanh-platform.md` mục 5 chạy đúng.
- Nên diễn tập lại mỗi tháng, hoặc sau mỗi lần đổi cấu hình Postgres.

<!-- HẾT `docs/platform/bien-ban-dien-tap-khoi-phuc.md` -->

---

<a id="tl-17"></a>

# [17] `docs/platform/bien-ban-dien-tap-xu-ly-lai.md`

_Sửa lần cuối: (chưa commit)_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Biên bản diễn tập xử lý lại và cảnh báo — 09/12/2026

> Làm theo [runbook-xu-ly-lai.md](runbook-xu-ly-lai.md) mục 4, mục 6 và mục 7, trên **stack chính** (lakehouse đang có 1 triệu dòng sales). Mọi lô diễn tập dùng file CSV sales tạo riêng (`2026-11-24.csv`, `2026-11-25.csv`, đơn `9100001`–`9100100`); cuối buổi đã lùi hết, lakehouse trở về đúng mốc ban đầu. Giờ trong bảng là UTC.

## Mục tiêu

1. Chứng minh lùi được **một lô đã chạy SUCCESS nhưng dữ liệu sai**, kể cả khi lô đã đi tới Gold, mà không mất dữ liệu khác.
2. Chứng minh dòng lỗi trong quarantine được **tự xử lý lại** khi nguồn gửi bản sửa (mục 6).
3. Chứng minh 3 cảnh báo Superset **chạy được và gửi được email**.

## Mốc ban đầu (trước diễn tập)

| Bảng | Số dòng | Mốc |
|---|---|---|
| bronze.sales csv / oracle | 653.167 / 500.687 | `_file_date` csv = 2026-11-23 |
| silver.sales csv / oracle | 500.002 / 499.572 | `_ingested_at` csv = 15:04:48 |
| quarantine sales | 431 (oracle) | |
| gold.fact_sales csv / oracle | 500.002 / 499.572 | tổng `quantity` = **2.998.982** |
| gold.agg_customer_segment | 97.796 | |

## Kết quả

| # | Bước | Kết quả | Đạt |
|---|---|---|---|
| 1 | **Lô sai**: thả `2026-11-24.csv` 100 dòng, quantity bị nhân 100 (nguồn gửi nhầm đơn vị), 2 dòng quantity = 0. Chạy `full_pipeline_DAG` (`manual__dien_tap_lo_sai`) | Lô **SUCCESS** (đúng tình huống "dữ liệu sai mà pipeline vẫn xanh"). Bronze +100, Silver +98, quarantine +2 (DQ-02), fact +98, tổng quantity **3.028.782** (sai), agg_customer_segment tính lại 71 khách | ✅ |
| 2 | Tìm lô và bảng bị đổi (runbook, phần Chuẩn bị) | `batch_code = manual__2026-12-09T15:48:33+00:00`, `T = 15:49:12`. Bảng có snapshot sau `T`: bronze.sales, silver.sales, quarantine, gold.fact_sales, gold.agg_customer_segment. Các bảng master và dim SKIPPED, không cần lùi | ✅ |
| 3 | **Lùi lô** (mục 4): pause DAG, bỏ file sai khỏi `data/sales/`, `DELETE` Bronze theo `_batch_code`, `rollback_to_snapshot` silver.sales, `DELETE` quarantine từ `T`, `rollback_to_snapshot` 2 bảng Gold (Spark, [chay_spark_sql.py](../../infrastructure/scripts/chay_spark_sql.py)) | Số dòng, **mốc nạp** và tổng quantity **khớp 100%** với mốc ban đầu (so bằng `diff` toàn bộ bảng đếm) | ✅ |
| 4 | **Nạp lại bản đúng**: thả `2026-11-24.csv` đã sửa (quantity đúng, 2 dòng quantity = 0 vẫn còn), unpause, chạy (`manual__dien_tap_lo_sua`) | Bronze +100, Silver +98, quarantine +2, fact +98, tổng quantity **2.999.280** = mốc + 298 (đúng). 10/10 kiểm tra DQ của lô **PASS** | ✅ |
| 5 | **Mục 6, trước khi sửa**: câu SQL "dòng lỗi chưa được sửa" (SQL Lab) | Liệt kê đúng 2 dòng `9100001`, `9100002` (DQ-02) | ✅ |
| 6 | **Mục 6, sửa ở nguồn**: thả `2026-11-25.csv` chứa 2 dòng đã sửa (quantity = 2), chạy (`manual__dien_tap_sua_dong_loi`) | Lô SUCCESS, Silver nhận 2 dòng. Câu SQL mục 6 trả **0 dòng** chưa sửa. Không phải chạy lại tay, không sửa quarantine | ✅ |
| 7 | **Dọn dẹp**: lùi 2 lô diễn tập (bước 4 và 6) cùng lúc theo mục 4, xoá 2 file diễn tập | Lần đầu tìm snapshot theo `.snapshots` ra **nhầm** snapshot của lô sai đã bỏ (xem Phát hiện). Tìm lại theo `.history` → lùi đúng. Số dòng, mốc nạp, tổng quantity **khớp 100%** mốc ban đầu; `full_pipeline_DAG` bật lại | ✅ |
| 8 | **Cảnh báo**: chạy 3 file SQL qua SQL Lab (kết nối Trino của Superset) | Cả 3 chạy được, `so_vi_pham = 0` với dữ liệu hiện tại | ✅ |
| 9 | Tạo cảnh báo bằng [tao_canh_bao_superset.py](../../infrastructure/scripts/tao_canh_bao_superset.py); chạy lại lần 2 | Tạo 3 dataset, 3 chart, 3 alert; lần 2 bỏ qua cả 9 (không tạo trùng) | ✅ |
| 10 | **Thử gửi email**: tạm cho alert khối lượng luôn kêu, chạy mỗi phút | Celery beat → worker → SQL trên Trino → email tới Mailpit sau ~1 phút, thân email có mô tả + bảng chi tiết (thấy cả lô diễn tập 100 dòng). Đã trả alert về lịch 08:00, ngưỡng > 0 | ✅ |

## Phát hiện trong lúc diễn tập

| Phát hiện | Đã xử lý |
|---|---|
| **Lỗi runbook nghiêm trọng nhất**: tìm "snapshot cuối cùng trước `T`" bằng `.snapshots` lọc theo `committed_at`. Sau lần lùi thứ nhất, `.snapshots` vẫn giữ snapshot của lô sai đã bị bỏ (16:02), nên ở lần lùi thứ hai câu này trả về đúng snapshot sai đó. Lùi về đó là đưa lại dữ liệu sai | Runbook đổi sang bảng `.history` lọc `is_current_ancestor`, kèm cảnh báo và cách kiểm tra chéo bằng `parent_id`. Đã dùng cách mới ở bước 7 |
| Mật khẩu `TRINO_PASSWORD_HOCVIEN` trong `.env` **không khớp** tài khoản `hocvien` trên Trino, nên lệnh ghi qua Trino như runbook bản đầu viết không chạy được | Runbook đổi sang Spark cho mọi lệnh ghi (đã kiểm chứng), Trino/SQL Lab chỉ để đọc. Muốn dùng lại `hocvien` thì đặt lại mật khẩu theo [xac-thuc-trino.md](../xac-thuc-trino.md) |
| Runbook bản đầu bảo lùi **cả 6 bảng Gold**. Thực tế lô chỉ thêm sales thì dim SKIPPED, không có snapshot mới | Runbook thêm bước "bảng nào bị lô làm thay đổi" (bảng có `rows_written > 0` trong `etl_run_log` của lô) và chỉ lùi các bảng đó |
| Spark hiển thị giờ theo **UTC** | Runbook ghi rõ `T` tính theo UTC |
| `redis` bị tắt nên `superset-worker` unhealthy: alert sẽ không chạy dù đã tạo | Đã bật `redis`. Muốn có cảnh báo hằng ngày thì 5 service `superset`, `superset-worker`, `superset-beat`, `redis`, `trino` phải chạy |
| Cảnh báo khối lượng cần ≥ 3 lần nạp trước để so; hiện mỗi bảng mới có 0–1 lần nạp thường | Đúng thiết kế (tránh báo động giả lúc mới chạy); cảnh báo sẽ có hiệu lực sau vài ngày chạy hằng ngày |

## Kết luận

- **Đạt cả 3 mục tiêu.** Lùi được lô SUCCESS đã đi tới Gold về đúng từng con số (2 lần, lần sau gồm 2 lô liền nhau). Nạp lại bản sửa ra đúng số, DQ PASS. Dòng lỗi được xử lý lại chỉ bằng cách sửa ở nguồn. 3 cảnh báo chạy và gửi được email.
- **Runbook đã sửa 3 chỗ** nhờ diễn tập: ghi bằng Spark thay vì Trino, chỉ lùi bảng có snapshot sau `T`, tìm snapshot bằng `.history`.
- **Thời gian**: mỗi lệnh Spark (lùi, kiểm tra) khoảng 1–2 phút. Một lượt `full_pipeline_DAG` cho lô 100 dòng mất khoảng 15–20 phút, phần lớn là các job SKIPPED vẫn phải khởi động Spark.
- **Dấu vết còn lại** (cố ý giữ): các lượt chạy diễn tập trong `audit.etl_run_log` / `audit.dq_check_results` và Airflow; 3 email cảnh báo thử trong Mailpit.
- **Việc còn mở**: đặt lại mật khẩu `hocvien` cho khớp `.env` nếu muốn dùng Trino để ghi; cảnh báo khối lượng chỉ có hiệu lực sau ≥ 3 lần nạp thường mỗi bảng.

<!-- HẾT `docs/platform/bien-ban-dien-tap-xu-ly-lai.md` -->

---

<a id="tl-18"></a>

# [18] `docs/platform/bo-image-da-chot.md`

_Sửa lần cuối: ngntrongnam24 2026-12-08_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Bộ image đã chốt cho hạ tầng Lakehouse — 05/12/2026

> Chủ sở hữu: Data Platform. Căn cứ: yêu cầu đầu ra và tiêu chí chấm trong `docs/DataLakehouse_BigDataPlatform_Fresher.pdf`, phân tích ứng viên trong `docs/platform/danh-gia-va-lua-chon-image.md`.
> Số liệu RAM đo trên máy lab (Docker 9.6 GiB, 8 vCPU) lúc rảnh. Giới hạn đặt bằng `mem_limit` trong `docker-compose.yml`.

## 1. Nguyên tắc chọn

1. **Đúng yêu cầu đầu ra:** đề bài bắt buộc MinIO (object storage), Apache Iceberg (table format), Spark (ETL), Trino (SQL), Bronze → Silver → Gold. Công cụ mở rộng của nhóm là Superset (không dùng dashboard). Không dùng công cụ của nhóm khác (Ranger, OpenMetadata, Grafana/Prometheus, dbt).
2. **Chạy cùng nhau ổn định:** giữ đúng các cặp phiên bản đang chạy được với code DE/DO (Spark 3.5.5 ↔ `pyspark` 3.5.5 ↔ Iceberg 1.6.1; Python 3.12 ở driver và executor). Không thay đổi nào bắt DE/DO sửa code.
3. **Mã nguồn mở, miễn phí, còn được duy trì.** Nếu bắt buộc giữ image cũ thì ghi rõ lý do, cách giảm rủi ro và lộ trình thay.
4. **Bảo mật và phân quyền theo lớp:** mạng tách lớp, xác thực ở mọi cổng người dùng, tài khoản dịch vụ quyền tối thiểu, bí mật chỉ nằm trong `.env`.
5. **Tái lập được:** mọi image pin phiên bản cụ thể, không dùng `latest` hay tag trôi.

## 2. Bộ image

| # | Service | Image | Thay đổi hôm nay | Giấy phép |
|---|---|---|---|---|
| 1 | `oracle-db` | `gvenzl/oracle-xe:21-slim` | Giữ | Oracle Free Use (không mã nguồn mở, miễn phí) |
| 2 | `minio`, `minio-init` | `bitnamilegacy/minio:2025.4.22-debian-12-r2` | Giữ; thêm user ứng dụng quyền tối thiểu | AGPLv3 |
| 3 | `postgres`, `pg-backup` | `postgres:16.16-alpine` | Pin từ `16-alpine` | PostgreSQL License |
| 4 | `iceberg-rest` | `tabulario/iceberg-rest:1.6.0` | Giữ | Apache-2.0 |
| 5 | `spark-master`, `spark-worker` | `lakehouse-spark:3.5.5` ← `apache/spark:3.5.5-scala2.12-java17-python3-ubuntu` | Đổi biến thể Java 17 / Ubuntu 22.04; kiểm SHA-256 Python | Apache-2.0 |
| 6 | `trino` | `trinodb/trino:455` | Giữ | Apache-2.0 |
| 7 | `airflow-*` | `lakehouse-airflow:2.9.3` ← `apache/airflow:2.9.3` | Giữ | Apache-2.0 |
| 8 | `superset*` | `lakehouse-superset:3.1.0` ← `apache/superset:3.1.0` | Pin driver Trino | Apache-2.0 |
| 9 | `redis` | `valkey/valkey:8.1.9-alpine` | **Thay** `redis:7-alpine`; bật mật khẩu | BSD-3-Clause |
| 10 | `mailpit` | `axllent/mailpit:v1.34.1` | Pin từ `latest` | MIT |
| 12 | ~~`trino-proxy`~~ | ~~`nginx:1.28.3-alpine`~~ | **Đã gỡ ngày 07/12** (xem mục 3.12) | — |
| 11 | (chạy 1 lần) | `httpd:2.4.71` | Pin từ `2.4` (chỉ dùng `htpasswd`) | Apache-2.0 |

### 2.1. Ma trận tương thích (đã chạy cùng nhau)

| Cặp | Phiên bản | Ràng buộc |
|---|---|---|
| Spark cluster ↔ driver trong Airflow | Spark 3.5.5 ↔ `pyspark` 3.5.5 | Phải cùng bản Spark |
| Python driver ↔ executor | 3.12.4 ↔ 3.12.4 | PySpark bắt buộc cùng minor |
| Java driver ↔ executor | 17 ↔ 17 | Đồng nhất từ hôm nay (trước là 17 ↔ 11) |
| Iceberg client ↔ REST catalog | `iceberg-spark-runtime-3.5_2.12` 1.6.1 ↔ REST 1.6.0 | Cùng REST spec, cùng dòng 1.6 |
| Trino ↔ Iceberg | Trino 455 connector `iceberg` (REST catalog, native S3) | Đọc/ghi được bảng Spark tạo |
| Superset ↔ Trino | `trino` 0.340.0 (SQLAlchemy dialect) ↔ Trino 455 qua HTTPS 8443 | — |
| Superset Celery ↔ broker | Celery 5.2.2 ↔ Valkey 8.1.9 (giao thức Redis) | Giữ tên service `redis` |
| Airflow ↔ Trino | `trino` 0.328.0 ↔ Trino 455 (Connection `trino_default`) | — |

### 2.2. Đối chiếu tiêu chí chấm

| Tiêu chí | Điểm | Image đáp ứng |
|---|---|---|
| Kiến trúc & Data Zones | 15 | MinIO (bucket `lakehouse`, prefix theo zone), REST catalog (namespace bronze/silver/gold/quarantine/audit) |
| Deploy Docker & cấu hình | 20 | Cả 11 image: pin phiên bản, healthcheck, giới hạn RAM, 2 mạng, bí mật trong `.env` |
| Pipeline Spark / Iceberg | 15 | Spark 3.5.5 Java 17 + jar Iceberg 1.6.1 có sẵn trong image Airflow |
| Truy vấn & DQ | 10 | Trino 455: TLS, mật khẩu, phân quyền theo catalog |
| Vận hành, troubleshooting | 10 | Healthcheck mọi service, log xoay vòng, `pg-backup`, MinIO versioning |
| Tài liệu & vấn đáp | 30 | Tài liệu này + đánh giá ứng viên |

## 3. Chi tiết từng image

### 3.1. Oracle — `gvenzl/oracle-xe:21-slim`

> **Từ 08/12/2026** dự án build image dẫn xuất `lakehouse-oracle-xe:21-slim` ([`infrastructure/oracle/Dockerfile`](../../infrastructure/oracle/Dockerfile)). Image này chỉ thêm một bước: trả `oradism` về quyền chuẩn của bộ cài Oracle (`root:oinstall`, setuid `4750`), kèm `cap_add: SYS_NICE` trong compose. Mục đích là bỏ lỗi `ORA-00800 [Set Priority Failed]` của VKTM/LGWR trong alert log. Ngoài ra, script `infrastructure/oracle/startdb/01-cau-hinh-container.sql` chạy mỗi lần khởi động, bỏ các lỗi image check và cảnh báo shared server. Chi tiết: `docs/platform/nghiem-thu/canh-bao-duoc-chap-nhan.md`.

- **Vì sao chọn:** đề bài có nguồn Oracle. Code DE ghi cứng `oracle-db:1521/XEPDB1` (`src/ingestion/bronze_ingestor.py:48`), và volume `oracle_data` đã có dữ liệu nguồn. Image của Gerald Venzl (Oracle) là image Oracle XE phổ biến nhất trên Docker Hub: tự tạo `APP_USER`, có sẵn `healthcheck.sh`, bản `slim` nhỏ hơn bản đầy đủ.
- **Vì sao không chọn khác:** image chính thức `container-registry.oracle.com` phải đăng nhập và chấp nhận điều khoản, khởi động chậm. `gvenzl/oracle-free:23-slim` (23ai) còn được duy trì, nhưng tên PDB mặc định là `FREEPDB1`: đổi sang sẽ phá code DE và phải nạp lại dữ liệu → để sau hạn nộp.
- **Công nghệ bên trong:** Oracle Linux 8.10, Oracle Database XE 21c (CDB `XE` + PDB `XEPDB1`), listener TNS.
- **Giải quyết vấn đề gì:** mô phỏng hệ thống nguồn giao dịch (core/CRM) để luyện ingest JDBC incremental theo `updated_at`.
- **Thành phần chức năng:** listener (`tnslsnr`), các tiến trình nền `ora_*` (PMON, DBWn, LGWR…), PDB `XEPDB1`, schema ứng dụng `lakehouse`.
- **Cổng / mạng:** 1521 (SQL*Net), publish `127.0.0.1:1521`; mạng `lakehouse_net`. Được gọi bởi Spark executor (JDBC) và Trino (catalog `oracle`).
- **Bảo mật / phân quyền:** chạy user `oracle` (54321), không root. Chỉ riêng `oradism` là setuid root, đúng như bản cài Oracle chuẩn sau `root.sh`; nó chỉ dùng để đặt độ ưu tiên tiến trình, trong phạm vi `SYS_NICE` của container. `ORACLE_PASSWORD` cho SYS/SYSTEM, `APP_USER` chỉ sở hữu schema của mình. Qua Trino, catalog `oracle` **chỉ đọc** với mọi user (`rules.json`).
- **Tài nguyên:** XE tự giới hạn 2 CPU, 2 GB RAM (SGA+PGA), 12 GB dữ liệu người dùng. Đo được ~1.9 GB; `mem_limit` 2.5 GB.
- **Điểm yếu:** không mã nguồn mở; XE 21c không có bản vá; image build 09/2024. **Giảm thiểu:** chỉ mở `127.0.0.1`, chỉ là dữ liệu giả lập. **Lộ trình:** `gvenzl/oracle-free:23-slim` + PDB `XEPDB1`.

### 3.2. Object storage — `bitnamilegacy/minio:2025.4.22-debian-12-r2`

- **Vì sao chọn:** đề bài **bắt buộc MinIO**. Đây là bản đã chạy ổn định với Spark (S3FileIO), Trino (native S3) và REST catalog trong dự án. Bản 2025-04-22 là bản cuối còn **đủ console quản trị** (từ 05/2025 MinIO cộng đồng bỏ quản trị IAM trên console). Image Bitnami chạy non-root, có sẵn `mc` cho `minio-init` và healthcheck `mc ready local`.
- **Vì sao không chọn khác:**
  - `minio/minio` chính thức: ngừng phát hành image từ 10/2025.
  - Bản vá CVE-2025-62506 (`RELEASE.2025-10-15T17-29-55Z`) chỉ có ở bản build của bên thứ ba (Chainguard, ImageGenius, fork `pgsty/minio`). Các bản này đổi đường dẫn dữ liệu, user và cách cấu hình → phải chuyển volume, không làm kịp hôm nay.
  - RustFS và SeaweedFS không phải MinIO nên không đúng đề bài.
- **Công nghệ bên trong:** Debian 12; MinIO server (Go) với API tương thích S3, erasure coding, versioning, ILM, IAM theo chuẩn AWS; client `mc`.
- **Giải quyết vấn đề gì:** lưu trữ object rẻ, mở rộng được cho file Parquet và metadata Iceberg. Tách lưu trữ khỏi tính toán: Spark và Trino cùng đọc một bản dữ liệu.
- **Thành phần chức năng:** S3 API (9000), console (9001), bucket `lakehouse` (versioning bật, ILM giữ bản cũ 7 ngày), IAM user `lakehouse-app` + policy `lakehouse-rw`. Danh sách bucket cấu hình bằng `MINIO_APP_BUCKETS` (mặc định `lakehouse`). Máy nào để catalog ở bucket khác (ví dụ `warehouse`) phải khai báo bucket đó trong `.env`, nếu không MinIO sẽ trả 403. `minio-init` tự thử lại từng lệnh, vì entrypoint Bitnami khởi động MinIO hai lần.
- **Cổng / mạng:** 9000, 9001 publish `127.0.0.1`; mạng `lakehouse_net` (Superset không thấy MinIO).
- **Bảo mật / phân quyền:**
  - Chạy uid 1001, không phải root.
  - **Từ hôm nay**, Spark, Trino và REST catalog dùng user ứng dụng `MINIO_APP_ACCESS_KEY`. Policy `lakehouse-rw` chỉ cho liệt kê bucket và đọc/ghi/xoá object trong `lakehouse`; không tạo/xoá bucket, không quản trị IAM.
  - Root key chỉ dùng cho console và `minio-init`.
- **Tài nguyên:** đo ~440 MB; `mem_limit` 1.5 GB.
- **Điểm yếu:**
  - Image đóng băng, không còn bản vá.
  - Dính CVE-2025-62506 (leo thang quyền qua service account/STS có session policy). Hệ thống **không dùng** service account/STS. User ứng dụng là IAM user thường, cổng chỉ mở `127.0.0.1`.
  - Không mã hoá at-rest (cần KMS).

  **Lộ trình:** image MinIO bản đã vá (từ `RELEASE.2025-10-15`), hoặc chuyển sang RustFS nếu đề bài cho phép.

### 3.3. PostgreSQL — `postgres:16.16-alpine`

- **Vì sao chọn:** Docker Official Image, PostgreSQL 16 còn hỗ trợ tới 11/2028. Một instance phục vụ 3 DB metadata (catalog Iceberg, Airflow, Superset), đủ nhẹ cho PC. Pin bản vá `16.16` để mọi máy chạy giống nhau.
- **Vì sao không chọn khác:** lên 17/18 phải `pg_upgrade` dữ liệu catalog đang có. Bitnami PostgreSQL đã thành legacy. MySQL thì Airflow/Superset/JdbcCatalog đều chạy được, nhưng nhóm đã dựng xong trên Postgres.
- **Công nghệ bên trong:** Alpine 3.24 (musl), PostgreSQL 16.16, `docker-entrypoint.sh` chạy script trong `/docker-entrypoint-initdb.d` ở lần khởi tạo đầu.
- **Giải quyết vấn đề gì:** lưu trạng thái giao dịch ACID cho con trỏ bảng Iceberg (JdbcCatalog), lịch sử chạy Airflow và metadata Superset.
- **Thành phần chức năng:** DB `iceberg_catalog_lakehouse`, `airflow`, `superset`; script `01-init-databases.sh` tạo user riêng cho từng DB; `pg-backup` (cùng image) chạy `pg_dump` mỗi 24h.
- **Cổng / mạng:** 5432, publish `127.0.0.1:${POSTGRES_HOST_PORT}`; ở cả `lakehouse_net` và `bi_net` (Superset cần DB metadata của nó).
- **Bảo mật / phân quyền:** tiến trình server chạy uid 70 (`postgres`). Mỗi ứng dụng có user và DB riêng (`airflow`, `superset`, `iceberg`); superuser chỉ dùng cho khởi tạo và sao lưu. Mật khẩu xác thực SCRAM.
- **Tài nguyên:** đo ~60 MB; `mem_limit` 1 GB.
- **Điểm yếu:** một instance chung là điểm lỗi đơn (giảm thiểu: `pg-backup` + runbook khôi phục). `pg-backup` chạy root trong container (chỉ ghi vào `./backups`).

### 3.4. Iceberg REST catalog — `tabulario/iceberg-rest:1.6.0`

- **Vì sao chọn:** cùng dòng 1.6 với client Iceberg 1.6.1 của DE nên tương thích chắc chắn. Image này đang giữ toàn bộ con trỏ bảng của lakehouse (JdbcCatalog trên Postgres). Gọn: 1 fat jar, cấu hình bằng biến `CATALOG_*`.
- **Vì sao không chọn khác:**
  - **Apache Polaris** (RBAC đầy đủ, OAuth2) là đích đến: phải đăng ký lại mọi bảng và cấu hình OAuth2 cho Spark/Trino → cần kiểm thử, không làm kịp hôm nay.
  - **Lakekeeper** cần thêm OpenFGA và một IdP OIDC.
  - `apache/iceberg-rest-fixture` là image dùng cho kiểm thử.
  - Hive Metastore nặng hơn và thuộc thế hệ cũ.
- **Công nghệ bên trong:** Ubuntu 22.04, OpenJDK 17, Iceberg `RESTCatalogServlet` (Jetty) bọc `JdbcCatalog` + `S3FileIO`.
- **Giải quyết vấn đề gì:** một catalog dùng chung cho mọi engine. Commit nguyên tử, tức là đổi con trỏ metadata trong một giao dịch Postgres, nên Spark và Trino luôn thấy cùng một phiên bản bảng.
- **Thành phần chức năng:** REST API `/v1/config`, `/v1/namespaces`, `/v1/.../tables`; JdbcCatalog (bảng `iceberg_tables` trong Postgres); S3FileIO ghi metadata lên MinIO.
- **Cổng / mạng:** 8181, **không publish**; chỉ `lakehouse_net`.
- **Bảo mật / phân quyền:** chạy user `iceberg` (1000). **Không có xác thực và không có phân quyền.** Giảm thiểu bằng mạng: không mở cổng ra host, Superset không cùng mạng. Người dùng cuối chỉ chạm dữ liệu qua Trino, nơi có xác thực + `rules.json`.
- **Tài nguyên:** đo ~140 MB; `mem_limit` 1 GB (JVM tự lấy ~25% làm heap).
- **Điểm yếu:** không có bản mới từ 08/2024; không auth; không tự có healthcheck (đã thêm bằng bash `/dev/tcp`). **Lộ trình:** Apache Polaris.

### 3.5. Spark — `apache/spark:3.5.5-scala2.12-java17-python3-ubuntu` (+ Python 3.12)

- **Vì sao chọn:** image chính thức do Apache Spark phát hành. Cùng bản Spark 3.5.5 với `pyspark` trong image Airflow (driver), nên không lệch phiên bản. Biến thể Java 17 / Ubuntu 22.04 khớp Java của driver và thay cho Ubuntu 20.04 (hết hỗ trợ chuẩn) + Java 11. Dòng 3.5 có bản vá bảo mật tới 11/2027.
- **Vì sao không chọn khác:**
  - Spark 3.5.8 thì phải nâng `pyspark` cùng lúc.
  - Spark 4.x cần Iceberg ≥ 1.10, ảnh hưởng code và test của DE.
  - Bitnami Spark đã thành legacy.
  - Image `spark` (Docker Official) có cùng nội dung nhưng ít tag hơn.
- **Công nghệ bên trong:** Ubuntu 22.04, OpenJDK 17.0.14, Spark 3.5.5 (Scala 2.12), Hadoop client 3.3.4; Python 3.12.4 build từ mã nguồn, **kiểm SHA-256 lấy từ file đã xác minh chữ ký GPG** của release manager Python.
- **Giải quyết vấn đề gì:** ETL phân tán: đọc Oracle/CSV, biến đổi, MERGE vào bảng Iceberg theo Bronze/Silver/Gold.
- **Thành phần chức năng:**
  - Master (cluster manager standalone, UI 8080).
  - Worker (2 core / 2 GB cho executor, UI 8081, tự dọn thư mục app sau 1 ngày).
  - Executor chạy Python 3.12. Driver nằm trong container `airflow-scheduler` (deploy-mode client).
- **Cổng / mạng:** 7077 (RPC) **không publish**; UI 8080/8081 publish `127.0.0.1`; mạng `lakehouse_net`.
- **Bảo mật / phân quyền:** chạy user `spark` (185). Standalone **không xác thực** (`spark.authenticate` tắt). Giảm thiểu: 7077 không mở ra host, chỉ Airflow trong `lakehouse_net` submit được. Credential S3 là user ứng dụng MinIO.
- **Tài nguyên:** worker cấp 2 core / 2 GB cho executor; `mem_limit` worker 3.5 GB, master 1.25 GB; executor memory 2g, driver memory 1g.
- **Điểm yếu:** image lớn (~660 MB + Python tự build); build lâu vì biên dịch Python có PGO; không có HA cho master.

### 3.6. Trino — `trinodb/trino:455`

- **Vì sao chọn:** image chính thức. Có connector Iceberg (REST catalog, native S3) và Oracle, xác thực mật khẩu file, access control theo file, healthcheck sẵn. Bản 455 đã được kiểm chứng với bộ truy vấn của DE/DO và Superset.
- **Vì sao không chọn khác:**
  - Bản mới (≥ 476 cần JDK 24) có thay đổi phá vỡ cấu hình, phải kiểm thử lại toàn bộ truy vấn.
  - Starburst Galaxy/Enterprise là trả phí.
  - Presto (PrestoDB) có cộng đồng Iceberg nhỏ hơn.
  - Ranger plugin là công cụ của nhóm 1.
- **Công nghệ bên trong:** RHEL 9.4 UBI, JDK 22.0.2 đóng gói sẵn, khoảng 60 plugin (dùng `iceberg`, `oracle`, `password-authenticators`).
- **Giải quyết vấn đề gì:** SQL phân tán ANSI trên dữ liệu lakehouse và liên kết (federation) với Oracle, không phải chép dữ liệu.
- **Thành phần chức năng:** coordinator kiêm worker (1 node), catalog `iceberg` và `oracle`, catalog hệ thống `system`; xác thực PASSWORD (file bcrypt), TLS, shared secret nội bộ, access control file `rules.json`.
- **Cổng / mạng:** HTTPS 8443 publish `127.0.0.1:8082`; HTTP 8080 chỉ nội bộ (healthcheck, từ chối truy vấn có mật khẩu). Ở cả `lakehouse_net` và `bi_net`: Trino là **cửa duy nhất** từ lớp khai thác vào dữ liệu.
- **Bảo mật / phân quyền:** chạy user `trino` (1000).
  - `superset_service`, `airflow_service`: chỉ đọc `iceberg`, không thấy `oracle`.
  - User khác (vd `hocvien`): đọc/ghi `iceberg`, chỉ đọc `oracle`.
  - `system`: chỉ đọc.
- **Tài nguyên:** `-Xmx1536M`, `query.max-memory` 1 GB; đo ~720 MB; `mem_limit` 2.5 GB.
- **Điểm yếu:**
  - JDK 22 đã ngừng cập nhật.
  - Image 1.08 GB vì kèm nhiều plugin không dùng.
  - Chạy 1 node nên không có HA.

  **Lộ trình:** nâng bản Trino mới sau hạn nộp và build image chỉ giữ plugin cần dùng.

### 3.7. Airflow — `apache/airflow:2.9.3` (+ Java 17, jar, provider)

- **Vì sao chọn:** image chính thức. DAG và plugin của DE/DO viết cho API Airflow 2 (Datasets, `SparkSubmitOperator`, `sla`). Image tự build thêm Java 17 để chạy driver Spark, 3 jar Iceberg/Oracle có kiểm SHA-256 (không tải Maven lúc chạy), provider Spark 5.2.1 và client `trino`.
- **Vì sao không chọn khác:**
  - Airflow 3 phá vỡ tương thích DAG: đổi import sang `airflow.sdk`, task không truy cập DB metadata, bỏ SLA. Code là của DE/DO.
  - Airflow 2.11 cũng đã EOL nên không có lợi.
  - Dagster/Prefect: viết lại toàn bộ.
- **Công nghệ bên trong:** Debian 12, Python 3.12.4, Airflow 2.9.3 (`LocalExecutor`), OpenJDK 17.0.21, `pyspark` 3.5.5, `dumb-init`.
- **Giải quyết vấn đề gì:** điều phối pipeline theo lịch và theo Dataset, retry, pool `spark` (1 slot) chống chạy chồng, email cảnh báo.
- **Thành phần chức năng:** `airflow-init` (migrate DB, tạo pool, tạo admin), webserver (UI, 2 gunicorn worker), scheduler (kiêm executor và driver Spark, health server 8974).
- **Cổng / mạng:** UI 8083 → 8080 publish `127.0.0.1`; 8974 nội bộ; mạng `lakehouse_net`.
- **Bảo mật / phân quyền:**
  - Chạy uid 50000.
  - RBAC Flask-AppBuilder (Admin/Op/User/Viewer).
  - **Fernet key bắt buộc** (mã hoá Connection/Variable).
  - Mật khẩu admin không còn nằm trong command.
  - Chỉ mount CA công khai của Trino, không mount `password.db`.
- **Tài nguyên:** scheduler 3 GB (chứa driver Spark 1g), webserver 1.5 GB; đo ~440 MB và ~730 MB.
- **Điểm yếu:** Airflow 2.x hết hỗ trợ từ 22/04/2026. Driver Spark nằm chung container scheduler. **Lộ trình:** lên Airflow 3 cùng DE/DO.

### 3.8. Superset — `apache/superset:3.1.0` (+ driver Trino)

- **Vì sao chọn:** công cụ mở rộng của nhóm theo đề bài. Bản 3.1.0 đang chạy SQL Lab, RBAC và Alerts & Reports với script của DO (`setup_alerts_reports.py`). Driver `trino` 0.340.0 và `sqlalchemy-trino` 0.5.0 nay được **pin** để build lặp lại được.
- **Vì sao không chọn khác:** Superset 6.x có Python mới hơn và bản vá, nhưng nhảy 3 major, phải kiểm thử lại script và cấu hình của DO → sau hạn nộp. Metabase, Redash là công cụ khác, không đúng đề.
- **Công nghệ bên trong:** Debian 12, Python 3.9.18, Flask + Flask-AppBuilder 4.3.10, SQLAlchemy 1.4, gunicorn 21.2, Celery 5.2.2.
- **Giải quyết vấn đề gì:** cửa khai thác dữ liệu cho người dùng nghiệp vụ: SQL Lab, phân quyền theo schema/bảng, cảnh báo và báo cáo định kỳ không cần dashboard.
- **Thành phần chức năng:** `superset-init` (upgrade DB, tạo admin, `superset init`), web (8088), `superset-worker` (Celery chạy alert/report), `superset-beat` (lịch).
- **Cổng / mạng:** 8088 publish `127.0.0.1`; **chỉ `bi_net`**: thấy Trino, Postgres, Valkey, Mailpit; không thấy MinIO, Oracle, REST catalog, Spark.
- **Bảo mật / phân quyền:**
  - Chạy user `superset` (1000).
  - RBAC FAB (Admin, Alpha, Gamma, `sql_lab`, role tự tạo theo Luồng 2), `SECRET_KEY` từ `.env`.
  - Kết nối Trino bằng `superset_service`, nên cả khi Superset bị chiếm quyền thì Trino vẫn chỉ cho đọc `iceberg`.
- **Tài nguyên:** web 1.5 GB, worker 1 GB, beat 512 MB; đo ~180, ~300 và ~175 MB.
- **Điểm yếu:** Python 3.9 đã hết hỗ trợ; bản 3.1 cũ. `ENABLE_TEMPLATE_PROCESSING` bật (Jinja trong SQL), cần xác nhận với DO trước khi tắt.

### 3.9. Broker Celery — `valkey/valkey:8.1.9-alpine` (thay `redis:7-alpine`)

- **Vì sao chọn:** từ bản 7.4, Redis chuyển sang giấy phép RSALv2/SSPLv1 (không phải mã nguồn mở theo OSI). Valkey là fork BSD-3 từ Redis 7.2.4 do Linux Foundation quản lý, tương thích giao thức `redis://`, nên Celery không phải đổi gì. Giữ tên service `redis` nên `superset_config.py` không đổi host.
- **Vì sao không chọn khác:**
  - Redis 8 (có thêm AGPLv3) vẫn bị ràng buộc giấy phép.
  - RabbitMQ đúng chuẩn broker hơn nhưng phải đổi cấu hình Celery và thêm Erlang.
  - Valkey 9.x mới hơn nhưng 8.1 an toàn hơn với Celery 5.2.
- **Công nghệ bên trong:** Alpine, Valkey 8.1.9 (C, jemalloc), lưu trữ trong bộ nhớ có snapshot RDB.
- **Giải quyết vấn đề gì:** hàng đợi tác vụ (DB 0) và nơi lưu kết quả (DB 1) cho Celery chạy Alerts & Reports.
- **Cổng / mạng:** 6379 **không publish**; chỉ `bi_net`.
- **Bảo mật / phân quyền:** **bật `requirepass`** (`REDIS_PASSWORD` trong `.env`). Mật khẩu được ghi vào file cấu hình quyền 600 trong `/tmp`, không nằm trên dòng lệnh. Kết nối không mật khẩu bị từ chối (`NOAUTH`). Chạy user `valkey` (999), không root. Có ACL user nếu cần tách quyền sâu hơn.
- **Tài nguyên:** đo ~10 MB; `mem_limit` 256 MB.
- **Điểm yếu:** 1 node, không có HA (Sentinel/cluster). Mất broker chỉ làm lỡ một lượt alert, không mất dữ liệu lakehouse.

### 3.10. SMTP thử nghiệm — `axllent/mailpit:v1.34.1`

- **Vì sao chọn:** MIT, rất nhẹ (18 MB), có web UI xem thư, healthcheck `readyz` sẵn. Dùng để kiểm thử email cảnh báo của Airflow/Superset mà không gửi thư thật.
- **Vì sao không chọn khác:** MailHog đã ngừng phát triển. SMTP thật (Gmail) cần tài khoản và lộ bí mật; vẫn cấu hình được qua `.env` khi cần.
- **Công nghệ / thành phần:** Alpine, binary Go: SMTP 1025, web UI và API 8025, kho thư trong bộ nhớ.
- **Cổng / mạng:** 1025, 8025 publish `127.0.0.1`; ở cả 2 mạng (Airflow và Superset đều gửi thư).
- **Bảo mật / phân quyền:** không có đăng nhập (có thể bật basic auth). Chỉ mở `127.0.0.1`. Chạy root trong container.
- **Tài nguyên:** đo ~10 MB; `mem_limit` 128 MB.
- **Điểm yếu:** chỉ dành cho lab; production thay bằng SMTP relay thật có TLS + xác thực.

### 3.11. Công cụ tạo mật khẩu Trino — `httpd:2.4.71`

- **Vì sao chọn:** cần `htpasswd -B -C 10` (bcrypt) để tạo `password.db` cho Trino. Image Apache httpd chính thức có sẵn lệnh này. Chạy một lần, xoá ngay (`--rm`), chạy bằng `--user 1000:1000`.
- **Vì sao không chọn khác:** cài `htpasswd` trên Windows rất rườm rà; image Python + `bcrypt` phải tự viết script.
- **Điểm yếu:** image 45 MB chỉ để dùng 1 lệnh.

### 3.12. Proxy Trino nội bộ — `nginx:1.28.3-alpine`

> **Đã gỡ ngày 07/12/2026.** Đề bài không yêu cầu báo cáo email tự động, Superset Alerts & Reports đã làm việc này, và proxy là một đường HTTP không mật khẩu. DAG nào cần đọc Trino dùng Connection `trino_default` (HTTPS), xem `van-hanh-platform.md` mục 4. Phần dưới giữ lại để tham khảo.

- **Vì sao chọn (lúc đó):** DAG `daily_report` (DataOps) gọi Trino bằng HTTP không mật khẩu qua biến `TRINO_HTTP_URL`, trong khi Trino bắt mật khẩu qua HTTPS. Proxy bắc cầu giữa hai bên mà không phải sửa DAG và không phải hạ bảo mật Trino. nginx là Docker Official Image; dòng 1.28 là bản stable; Alpine nhỏ (~50 MB).
- **Vì sao không chọn khác:**
  - Bật `allow-insecure-over-http` của Trino: mọi container cùng mạng (cả Superset qua `bi_net`) tự xưng được bất kỳ user nào.
  - Trino Gateway: nặng, cần DB riêng.
  - HAProxy hoặc Envoy: không có sẵn `sub_filter` để đổi `nextUri`.
- **Công nghệ / thành phần:** nginx reverse proxy; `proxy_ssl_verify` với CA dự án; `sub_filter` đổi `https://trino:8443` thành `http://trino-proxy:8080` trong JSON phản hồi; `envsubst` điền thông tin xác thực lúc khởi động.
- **Cổng / mạng:** 8080, không publish; **chỉ `lakehouse_net`**.
- **Bảo mật / phân quyền:**
  - Chạy uid 101 (không root). File cấu hình có thông tin xác thực nằm ở `/tmp` với quyền 600.
  - Chỉ chuyển `/v1/statement`; đường khác trả 403.
  - Luôn dùng `airflow_service` (chỉ đọc `iceberg`, không thấy `oracle`), ghi đè header user của client.
- **Tài nguyên:** `mem_limit` 64 MB.
- **Điểm yếu:**
  - Trong `lakehouse_net`, ai gọi được proxy cũng đọc được `iceberg` mà không cần mật khẩu. Các container trong mạng này vốn đã có khoá MinIO nên không có thêm quyền nào.
  - Lộ trình: khi DO chuyển `daily_report` sang Connection `trino_default` thì gỡ proxy.

## 4. Tổng hợp mạng và cổng

| Service | Cổng trong container | Publish ra host | `lakehouse_net` | `bi_net` |
|---|---|---|---|---|
| oracle-db | 1521 | 127.0.0.1:1521 | ✅ | |
| minio | 9000 (S3), 9001 (console) | 127.0.0.1:9000, 9001 | ✅ | |
| postgres | 5432 | 127.0.0.1:${POSTGRES_HOST_PORT} | ✅ | ✅ |
| iceberg-rest | 8181 | — | ✅ | |
| spark-master | 7077 (RPC), 8080 (UI) | 127.0.0.1:8080 (UI) | ✅ | |
| spark-worker | 8081 (UI) | 127.0.0.1:8081 | ✅ | |
| trino | 8443 (HTTPS), 8080 (HTTP nội bộ) | 127.0.0.1:8082 → 8443 | ✅ | ✅ |
| airflow-webserver | 8080 | 127.0.0.1:8083 | ✅ | |
| airflow-scheduler | 8974 (health) | — | ✅ | |
| superset | 8088 | 127.0.0.1:8088 | | ✅ |
| redis (Valkey) | 6379 | — | | ✅ |
| mailpit | 1025, 8025 | 127.0.0.1:1025, 8025 | ✅ | ✅ |

## 5. Phân quyền theo lớp

| Lớp | Cơ chế | Ai được gì |
|---|---|---|
| Mạng | 2 mạng Docker, chỉ publish `127.0.0.1` | Superset chỉ thấy Trino/Postgres/Valkey/Mailpit; REST, Spark RPC, Valkey không mở ra host |
| Object storage | MinIO IAM | `lakehouse-app`: object trong bucket `lakehouse`; root: quản trị |
| Catalog | (chưa có) | Bù bằng lớp mạng; lộ trình Polaris RBAC |
| Truy vấn | Trino PASSWORD + TLS + `rules.json` | Tài khoản dịch vụ chỉ đọc `iceberg`; người dùng đọc/ghi `iceberg`, chỉ đọc `oracle` |
| Khai thác | Superset RBAC | Theo role (Luồng 2 trong `docs/luong-superset-chi-tiet.md`) |
| Điều phối | Airflow RBAC + Fernet | Admin/Op/User/Viewer; bí mật Connection được mã hoá |
| Metadata DB | User Postgres riêng mỗi ứng dụng | Mỗi ứng dụng chỉ có DB của mình |
| Broker | Valkey `requirepass` | Chỉ Superset có mật khẩu |

## 6. Tài nguyên

| Service | RAM lúc rảnh (đo) | `mem_limit` |
|---|---|---|
| oracle-db | ~1.9 GB | 2.5 GB |
| minio | ~440 MB | 1.5 GB |
| postgres | ~60 MB | 1 GB |
| iceberg-rest | ~140 MB | 1 GB |
| spark-master / worker | ~265 / ~250 MB | 1.25 / 3.5 GB |
| trino | ~720 MB | 2.5 GB |
| airflow-scheduler / webserver | ~440 / ~730 MB | 3 / 1.5 GB |
| superset / worker / beat | ~180 / ~300 / ~175 MB | 1.5 GB / 1 GB / 512 MB |
| redis (Valkey) / mailpit / pg-backup | ~10 / ~10 / ~1 MB | 256 / 128 / 256 MB |

Lúc rảnh cả stack dùng ~5.6 GB. Máy cần **tối thiểu 10 GB RAM cấp cho Docker** để chạy job Spark (executor 2 GB + driver 1 GB) mà không swap. Không giới hạn CPU: worker Spark tự giới hạn 2 core, Oracle XE 2 CPU.

## 7. Thay đổi hôm nay và rollback

| Thay đổi | Rollback |
|---|---|
| Spark → biến thể Java 17 + kiểm SHA-256 Python | `docker compose build --build-arg SPARK_IMAGE=apache/spark:3.5.5 spark-master spark-worker` |
| Redis → Valkey + mật khẩu | `image: redis:7-alpine`, bỏ `user`/`entrypoint`/`environment`; `superset_config.py` tự bỏ mật khẩu khi thiếu `REDIS_PASSWORD` |
| Tách `bi_net` | Đưa Superset/Redis về `lakehouse_net` |
| User ứng dụng MinIO | Đặt `x-s3-env` về `MINIO_ROOT_*` |
| Pin Postgres / Mailpit / driver Superset / httpd | Đổi lại tag cũ |

## 8. Kết quả kiểm chứng trên máy lab (05/12/2026)

| Kiểm tra | Kết quả |
|---|---|
| `docker compose ps -a` | 16 service `healthy` (gồm `trino-proxy`), 3 service init `Exited (0)` |
| Executor Spark | Python 3.12.4, OpenJDK 17.0.14 (chạy code Python trên executor) |
| Iceberg qua REST + MinIO bằng user ứng dụng | Tạo bảng, INSERT, MERGE, `DROP … PURGE` trong namespace tạm: **PASS** |
| Đọc bảng thật bằng user ứng dụng | `gold.fact_sales` 547.661 dòng, `gold.dim_customers` 1.009.846, `silver.sales` 547.661, `audit.etl_run_log` 174 |
| Quyền user ứng dụng MinIO | Đọc/ghi/xoá object: được. Tạo bucket, quản trị IAM: **bị chặn** |
| Cách ly mạng từ container Superset | Thấy `trino`, `postgres`, `redis`, `mailpit`; **không thấy** `minio`, `oracle-db`, `iceberg-rest`, `spark-master` |
| Valkey | Không mật khẩu → `NOAUTH`; Celery worker ping qua broker có mật khẩu → `1 node online` |
| Image Spark | SHA-256 Python khớp (`sha256sum -c` OK lúc build) |
| Superset SQL Lab → Trino (người dùng chạy thật) | `SELECT … current_user` trên kết nối `Trino - Iceberg` (HTTPS 8443, user `superset_service`): **success** |
| Quyền `superset_service` trên Trino | Đọc `iceberg.gold.fact_sales` (547.661 dòng): được. Đọc catalog `oracle`, `CREATE TABLE`, `DELETE` trên `iceberg`: **bị chặn** (`PERMISSION_DENIED`) |

Pipeline đầy đủ của DE/DO (06/12): 4 DAG `*_pipeline` và `daily_report` đều `success` trên bộ image này. Số liệu kiểm chứng ở `docs/platform/pham-vi-va-ke-hoach-data-platform.md` mục 1.

## Nguồn

- Đề bài: `docs/DataLakehouse_BigDataPlatform_Fresher.pdf` (trang 8, 13, 15)
- Phân tích ứng viên và nguồn tham khảo: `docs/platform/danh-gia-va-lua-chon-image.md`
- CVE-2025-62506 (MinIO): https://nvd.nist.gov/vuln/detail/CVE-2025-62506 · https://asec.ahnlab.com/en/91238/
- Spark image chính thức: https://hub.docker.com/_/spark/tags · https://apache.googlesource.com/spark-docker
- Valkey: https://valkey.io/download/ · https://hub.docker.com/r/valkey/valkey

<!-- HẾT `docs/platform/bo-image-da-chot.md` -->

---

<a id="tl-19"></a>

# [19] `docs/platform/cau-hoi-van-dap.md`

_Sửa lần cuối: ngntrongnam24 2026-12-08_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Bộ câu hỏi vấn đáp — phần Data Platform và kiến thức chéo

> Dùng để ôn trước buổi vấn đáp (30 điểm, tính chung cho 3 người). Câu trả lời dựa trên hệ thống thật của nhóm 5. Đề bài trang 15 yêu cầu **mỗi thành viên nắm được cả 3 mảng**.
>
> Câu hỏi về "service này để làm gì, bỏ được không": xem bảng trong [`ban-do-ha-tang.md`](ban-do-ha-tang.md) mục 3 và 4.

## A. Kiến thức chung (trang 14)

**1. Lake, Warehouse và Lakehouse khác nhau thế nào?**
- **Data Lake:** lưu file thô giá rẻ (CSV, Parquet) trên object storage. Linh hoạt, nhưng không có giao dịch (transaction), schema lỏng, dễ thành "đầm lầy dữ liệu".
- **Data Warehouse:** dữ liệu đã chuẩn hoá trong một hệ quản trị CSDL, có ACID và SQL nhanh, nhưng đắt và khó chứa dữ liệu thô.
- **Lakehouse:** giữ dữ liệu trên object storage như Lake, nhưng thêm định dạng bảng (Iceberg) để có ACID, schema, time travel và SQL như Warehouse.
- Ở nhóm: MinIO là kho file, Iceberg là định dạng bảng, Trino là SQL.

**2. Vai trò của Bronze, Silver, Gold?**
- **Bronze:** bản sao nguyên trạng từ nguồn (Oracle, CSV), có thêm cột kỹ thuật `_source_system`, `_ingested_at`. Dùng để nạp lại khi cần.
- **Silver:** dữ liệu đã làm sạch, chuẩn hoá, loại trùng, kiểm DQ. Dòng lỗi được đưa sang `quarantine.silver_rejects`. `customers`, `products`, `stores` lưu lịch sử theo SCD2.
- **Gold:** mô hình sao (`fact_sales` cùng các `dim_*`) phục vụ báo cáo và Superset.

**3. Spark, Trino và Iceberg mỗi cái làm gì?**
- **Iceberg** là *định dạng bảng*: file metadata ghi bảng gồm những file Parquet nào, schema gì, snapshot nào. Nó không chạy tính toán.
- **Spark** là *engine xử lý*: đọc nguồn, biến đổi, ghi (MERGE) vào Iceberg. Dùng cho ETL.
- **Trino** là *engine truy vấn SQL*: đọc nhanh bảng Iceberg cho người dùng và Superset, không dùng để ETL.
- Hai engine dùng **chung một catalog** (iceberg-rest), nên cùng thấy một bảng. Spark gọi catalog là `lakehouse`, Trino gọi là `iceberg`.

## B. Kiến trúc và triển khai (Platform)

**4. Mô tả kiến trúc triển khai.**
19 container chạy bằng Docker Compose, chia 2 mạng:
- `lakehouse_net` (lớp dữ liệu): Oracle, MinIO, Postgres, iceberg-rest, Spark master/worker, Airflow, Trino, Mailpit.
- `bi_net` (lớp khai thác): Superset (web, worker, beat), Valkey. Lớp này chỉ thấy Trino, Postgres và Mailpit, **không gọi thẳng được** MinIO, Oracle hay Spark.
- Mọi cổng chỉ mở trên `127.0.0.1`.

**5. Catalog Iceberg lưu ở đâu? Mất nó thì sao?**
- `iceberg-rest` (JdbcCatalog) lưu con trỏ "bảng X → file metadata nào" trong DB Postgres `iceberg_catalog_lakehouse`.
- Mất DB này thì dữ liệu trên MinIO vẫn còn, nhưng không còn biết file nào thuộc bảng nào.
- Vì vậy `pg-backup` sao lưu mọi DB mỗi ngày. Diễn tập khôi phục chạy dưới 2 giây (`bien-ban-dien-tap-khoi-phuc.md`).

**6. Vì sao dùng bucket `lakehouse` mà không phải `warehouse`?**
- Đúng đề bài, đúng repo, máy nào clone về cũng giống nhau.
- Code DE không ghi tên bucket, vị trí lưu do `iceberg-rest` quyết định.
- `warehouse` từng chỉ có trên một máy, qua file override ngoài repo. File đó còn ghi cứng mật khẩu root, nên đã bỏ (`van-hanh-platform.md` mục 1).

**7. Bảo mật đã làm những gì?**
- Trino bật HTTPS + mật khẩu và phân quyền bằng `rules.json`: tài khoản dịch vụ chỉ đọc `iceberg`, không thấy `oracle`.
- MinIO có user ứng dụng riêng `lakehouse-app` với policy chỉ trên bucket dự án; root key chỉ dùng cho quản trị.
- Valkey có mật khẩu. Fernet key bắt buộc, để Airflow không lưu mật khẩu Connection dạng rõ.
- Không publish cổng ra ngoài `127.0.0.1`. Tách mạng `bi_net`.
- Secret chỉ nằm trong `.env`, không đưa lên git.

**8. Trước đây có `trino-proxy`, vì sao gỡ?**
- Proxy (nginx) từng là cầu nối để DAG `daily_report` của DO gọi Trino bằng HTTP không mật khẩu.
- Ngày 07/12 Platform gỡ proxy vì:
  - Đề bài không yêu cầu báo cáo email tự động; Superset Alerts & Reports đã gửi báo cáo.
  - Bớt một đường HTTP không mật khẩu và một nơi giữ mật khẩu `airflow_service`.
- Giờ mọi DAG/script đọc Trino đều qua HTTPS bằng Connection `trino_default` (chỉ đọc). Script `platform_check.py` dùng đúng lối này và đạt 12/12 PASS (mục 5–8).

**9. Vì sao chọn và giữ các image hiện tại?**
- Ưu tiên image chính thức, có ghim phiên bản; jar trong image được kiểm SHA-256.
- MinIO Community Edition đã ngừng phát hành image, nhưng thay thế sẽ phải chuyển dữ liệu và làm hỏng healthcheck của DO. Vì vậy giữ bản `bitnamilegacy` đã ghim và ghi rủi ro.
- iceberg-rest chính thức của Apache chỉ là image dùng để kiểm thử, lại thiếu driver Postgres.
- Chi tiết ở `van-hanh-platform.md` mục 7.

**10. Máy 12 GB RAM có chạy được không?**
- Có. Đặt WSL `memory=8GB`, `swap=4GB` (quy tắc: tổng RAM − 4 GB).
- Đã giả lập và dựng lại cả 4 pipeline từ đầu: `success` trong 29 phút, không có OOM.
- Đỉnh RAM: spark-worker 2.8 GB, Oracle 2.0 GB, scheduler cộng driver 1.8 GB.

## C. Pipeline và chạy lại an toàn (chéo với DE)

**11. Vì sao chạy lại không nhân đôi dữ liệu?**
- Bronze nạp theo *watermark*: Oracle theo `max(updated_at)`, CSV theo ngày trong tên file. Không có dữ liệu mới thì task trả mã 99 và bị Skipped.
- Silver và Gold ghi bằng `MERGE` theo khoá chính.
- Đã kiểm chứng: chạy lại `customers_pipeline` thì số dòng vẫn là 1.009.846.

**12. Các pipeline nối với nhau thế nào?**
- Airflow có một DAG cho mỗi bảng.
- `customers`, `stores`, `products` chạy `@daily`. Mỗi DAG khi xong phát một Dataset `lakehouse://<bảng>`.
- `sales_pipeline` tự chạy khi đủ 3 Dataset đó, rồi phát `lakehouse://gold` để kích `daily_report`.
- Mọi job Spark dùng pool `spark` (1 slot) nên chạy lần lượt.

**13. Khi task Silver lỗi giữa chừng thì sao?**
Silver ghi nhận snapshot trước khi chạy. Lỗi ở bước MERGE hoặc kiểm DQ thì `rollback_table` đưa bảng về snapshot cũ, nên không để lại dữ liệu dở dang.

## D. Chất lượng dữ liệu và vận hành (chéo với DO)

**14. Kiểm tra chất lượng gồm những gì?**
- DQ-01 đến DQ-08: null, trùng, completeness, định dạng, khoá tham chiếu…
- Kết quả ghi vào `audit.dq_check_results`; lịch sử chạy ghi vào `audit.etl_run_log`.
- Lần chạy gần nhất: 21/21 PASS, 0 khoá mồ côi ở `fact_sales`.

**15. Xem log và khoanh vùng lỗi thế nào?**
1. Chạy `python infrastructure/scripts/platform_check.py` để biết lớp nào hỏng.
2. Xem log Docker của service đó: `docker compose logs <service>`.
3. Xem log task Airflow trong UI hoặc thư mục `infrastructure/airflow/logs`.
4. Tra runbook theo 4 nhóm lỗi trang 12 (`runbook-ha-tang.md`).

**16. Ví dụ một sự cố thật và cách xử lý?**
- **Triệu chứng:** ngày 06/12, sau khi Trino được tạo lại, `daily_report` lỗi 502.
- **Nguyên nhân:** nginx chỉ tra IP của Trino một lần lúc khởi động, nên vẫn gọi vào IP cũ.
- **Cách sửa:** dùng resolver DNS của Docker kèm biến upstream.
- **Kiểm chứng:** khởi động lại Trino, proxy vẫn chạy. (Sau đó proxy đã được gỡ ngày 07/12, xem câu 8.)

## E. Ranh giới production (trang 12)

**17. Muốn lên production cần thêm gì?**
- HA và scale trên Kubernetes: nhiều node Trino, Spark trên K8s, Postgres HA.
- SSO/RBAC (LDAP/OIDC cho Trino và Superset), KMS và mã hoá at-rest.
- Thay MinIO bằng storage còn được bảo trì.
- Catalog có xác thực (Polaris, Lakekeeper).
- Sao lưu ra máy hoặc site khác; giám sát bằng Prometheus/Grafana.
- Bảo trì Iceberg định kỳ (`expire_snapshots`, `rewrite_data_files`).
- CI/CD đầy đủ, có build và scan image.

<!-- HẾT `docs/platform/cau-hoi-van-dap.md` -->

---

<a id="tl-20"></a>

# [20] `docs/platform/danh-gia-va-lua-chon-image.md`

_Sửa lần cuối: ngntrongnam24 2026-12-06_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Đánh giá và lựa chọn Docker image — Data Platform

> **Quyết định cuối cùng ở `docs/platform/bo-image-da-chot.md`.** Lưu ý: đề bài bắt buộc MinIO, nên RustFS/SeaweedFS chỉ là hướng tham khảo.

> Ngày: 05/12/2026. Phạm vi: image của mọi service trong `docker-compose.yml` và 3 Dockerfile tự build.
> Tiêu chí ưu tiên (theo yêu cầu): **mã nguồn mở, miễn phí** nhưng **đủ tính năng**, **tin cậy cao** (được duy trì, có bản vá), **bảo mật tốt**, **phân quyền đầy đủ**. Kèm điều kiện của đề bài: không dùng công cụ mở rộng của nhóm khác (Ranger, OpenMetadata, Grafana/Prometheus, dbt), và mọi thay đổi phải **tương thích với code DE/DataOps** (không sửa `src/`, `dags/`, `tests/`).
> Số liệu "hiện trạng" đo trực tiếp trên máy (`docker image inspect`, `docker exec`, `docker top`). Thông tin vòng đời lấy từ nguồn ở cuối tài liệu. Mục nào chưa kiểm chứng được ghi rõ **[cần kiểm chứng]**.

## 1. Hiện trạng image đang dùng

| Service | Image | Hệ điều hành gốc | Thành phần chính bên trong | Tiến trình chạy bằng | Kích thước | Ngày build image |
|---|---|---|---|---|---|---|
| `oracle-db` | `gvenzl/oracle-xe:21-slim` | Oracle Linux 8.10 | Oracle Database XE 21c | `oracle` (54321) | 755 MB | 30/09/2024 |
| `minio`, `minio-init` | `bitnamilegacy/minio:2025.4.22-debian-12-r2` | Debian 12 | MinIO RELEASE.2025-04-22, `mc` 2025-04-16 | uid 1001 (gid 0) | 105 MB | 17/05/2025 |
| `postgres`, `pg-backup` | `postgres:16-alpine` (tag trôi) | Alpine 3.24 | PostgreSQL 16.16 | `postgres` (70); `pg-backup` chạy root | 116 MB | 18/11/2026 |
| `iceberg-rest` | `tabulario/iceberg-rest:1.6.0` | Ubuntu 22.04 | 1 fat jar, OpenJDK 17.0.12, JdbcCatalog + S3FileIO | `iceberg` (1000) | 259 MB | 28/08/2024 |
| `spark-master`, `spark-worker` | `lakehouse-spark:3.5.5` ← `apache/spark:3.5.5` | **Ubuntu 20.04** | Spark 3.5.5, **OpenJDK 11**, Hadoop client 3.3.4, Python 3.8 + Python 3.12.4 tự build | `spark` (185) | 660 MB | 27/11/2026 |
| `trino` | `trinodb/trino:455` | RHEL 9.4 (UBI) | Trino 455, **OpenJDK 22.0.2** đóng gói sẵn, ~60 plugin (chỉ dùng `iceberg`, `oracle`, `password-authenticators`) | `trino` (1000) | 1.08 GB | 29/08/2024 |
| `airflow-*` | `lakehouse-airflow:2.9.3` ← `apache/airflow:2.9.3` | Debian 12 | Airflow 2.9.3, Python 3.12.4, OpenJDK 17.0.21, provider Spark 5.2.1, `pyspark` 3.5.5, `trino` 0.328.0, 3 jar Iceberg/Oracle | `airflow` (50000, gid 0) | 878 MB | 05/12/2026 |
| `superset*` | `lakehouse-superset:3.1.0` ← `apache/superset:3.1.0` | Debian 12 | Superset 3.1.0, **Python 3.9.18**, FAB 4.3.10, Celery 5.2.2, gunicorn 21.2.0, `trino` 0.340.0 (không pin), `sqlalchemy-trino` 0.5.0 | `superset` (1000) | 418 MB | 27/11/2026 |
| `redis` | `redis:7-alpine` (tag trôi) | Alpine 3.22 | Redis 7.4.12 | `redis` (999) | 16 MB | 09/11/2026 |
| `mailpit` | `axllent/mailpit:latest` (tag trôi) | Alpine 3.24 | Mailpit v1.34.1 (Go) | **root** | 18 MB | 30/11/2026 |
| (chạy 1 lần) `init-auth.sh` | `httpd:2.4` | Debian | `htpasswd` để băm bcrypt mật khẩu Trino | root, `--user 1000:1000` khi chạy | 45 MB | 24/11/2026 |

### 1.1. Đánh giá nhanh theo tiêu chí

✅ đạt · ⚠️ đạt có điều kiện · ❌ không đạt

| Image | Mã nguồn mở / miễn phí | Còn được duy trì, có bản vá | Tài liệu | Đủ tính năng cho dự án | Bảo mật | Phân quyền | Kết luận |
|---|---|---|---|---|---|---|---|
| `gvenzl/oracle-xe:21-slim` | ❌ Oracle độc quyền (miễn phí dùng) / ✅ | ❌ XE 21c không có bản vá, image 2024 | ✅ | ✅ | ⚠️ | ✅ user/role Oracle | **Thay** bằng Oracle Free 23ai (bắt buộc dùng Oracle theo đề bài) |
| `bitnamilegacy/minio` | ✅ | ❌ Kho `bitnamilegacy` bị đóng băng từ 28/08/2025; MinIO community ngừng phát triển (12/2025) | ⚠️ | ✅ | ❌ không còn vá | ✅ IAM, policy | **Thay** |
| `postgres:16-alpine` | ✅ | ✅ PostgreSQL 16 còn hỗ trợ tới 11/2028 | ✅ | ✅ | ✅ | ✅ role, `pg_hba` | **Giữ**, pin bản vá |
| `tabulario/iceberg-rest:1.6.0` | ✅ | ❌ không có bản mới từ 08/2024 | ⚠️ ít tài liệu | ✅ | ❌ **không có xác thực** | ❌ không có | **Thay** |
| `apache/spark:3.5.5` | ✅ | ⚠️ Spark 3.5 còn bản vá bảo mật tới 11/2027; nhưng biến thể đang dùng là Ubuntu 20.04 (hết hỗ trợ chuẩn) + Java 11 | ✅ | ✅ | ⚠️ | ⚠️ standalone không xác thực | **Đổi biến thể** sang Java 17 / Ubuntu 22.04 |
| `trinodb/trino:455` | ✅ | ⚠️ Trino ra bản gần như hằng tuần; bản 455 dùng JDK 22 (không phải LTS, đã ngừng cập nhật) | ✅ | ✅ | ⚠️ | ✅ file-based access control, OPA | **Giữ dòng**, nâng bản sau khi kiểm thử |
| `apache/airflow:2.9.3` | ✅ | ❌ Airflow 2.x hết hỗ trợ (EOL) 22/04/2026 | ✅ | ✅ | ⚠️ | ✅ RBAC | **Giữ tạm**, lộ trình lên Airflow 3 cùng DE/DO |
| `apache/superset:3.1.0` | ✅ | ❌ bản cũ (hiện có 6.x); Python 3.9 đã hết hỗ trợ (10/2025) | ✅ | ✅ | ⚠️ | ✅ RBAC FAB | **Nâng** sau hạn nộp, cùng DO kiểm thử |
| `redis:7-alpine` | ⚠️ từ 7.4 đổi sang giấy phép RSALv2/SSPLv1 (không phải OSI) | ✅ | ✅ | ✅ | ⚠️ đang không đặt mật khẩu | ✅ ACL | **Thay** bằng Valkey (BSD-3) |
| `axllent/mailpit:latest` | ✅ MIT | ✅ | ✅ | ✅ | ⚠️ chạy root, tag trôi | ⚠️ basic auth tùy chọn | **Giữ**, pin `v1.34.1` |
| `httpd:2.4` | ✅ | ✅ | ✅ | ✅ (chỉ dùng `htpasswd`) | ✅ | — | **Giữ**, pin bản |

### 1.2. Vấn đề trong 3 Dockerfile tự build (không phụ thuộc image gốc)

| File | Vấn đề | Mức |
|---|---|---|
| `infrastructure/spark/Dockerfile` | Tải mã nguồn Python 3.12.4 bằng `wget` **không kiểm tra checksum/chữ ký** rồi biên dịch; giữ cả Python 3.8 hết hỗ trợ | Cao |
| `infrastructure/superset/Dockerfile` | `pip install trino sqlalchemy-trino` **không pin phiên bản** (đang ra `trino` 0.340.0) → mỗi lần build có thể khác nhau. `sqlalchemy-trino` là gói cũ, gói `trino` đã có sẵn dialect SQLAlchemy | Trung bình |
| `docker-compose.yml` | Không service nào đặt `security_opt: no-new-privileges`, `cap_drop`, `read_only`; image chưa pin digest | Trung bình |
| Spark ↔ Airflow | Driver (Airflow) chạy Java 17, executor (Spark) chạy Java 11. Spark 3.5 chạy được nhưng nên đồng nhất | Thấp |

## 2. Lựa chọn thay thế theo từng thành phần

### 2.1. Object storage (thay `bitnamilegacy/minio`)

Vấn đề: MinIO cộng đồng bỏ phần quản trị trên console (05/2025), ngừng phát hành image/binary (10/2025), chuyển sang chế độ chỉ bảo trì (12/2025). Bitnami chuyển image sang `bitnamilegacy` và ngừng cập nhật (08/2025). Image đang dùng **không bao giờ được vá nữa**.

| Ứng viên | Giấy phép | Độ trưởng thành | Phân quyền | Console | Ghi chú |
|---|---|---|---|---|---|
| **RustFS** (`rustfs/rustfs`) | Apache-2.0 | Bản ổn định đầu tiên 1.0.0 ngày 16/09/2026 → **mới** | IAM theo chuẩn AWS (user, group, policy `readwrite`/`readonly`/...), bucket policy, STS, OIDC | Có | Tương thích API MinIO, thay thế gần như 1-1 |
| **SeaweedFS** (`chrislusf/seaweedfs`) | Apache-2.0 | **Lâu đời, dùng rộng rãi** | Identity + action theo bucket, bucket policy, IAM API (đơn giản hơn AWS IAM) | Hạn chế | Một số trường hợp biên của S3 (multipart) kém hơn MinIO |
| Garage | AGPLv3 | Ổn định | Key + quyền theo bucket, **không có IAM policy** | Không | Không có Object Lock; hợp cụm nhỏ nhiều nơi |
| Ceph RGW | LGPL | Rất trưởng thành | IAM, STS, bucket policy | Có (dashboard) | **Quá nặng** cho PC lab |

**Đề xuất: RustFS** vì đủ tính năng nhất (IAM, policy, OIDC, console) và đổi được mà không sửa code. Spark, Trino và REST catalog chỉ thấy endpoint `http://minio:9000` cùng `AWS_*`, nên giữ nguyên tên service `minio` là đủ. Rủi ro: dự án còn mới, nên phải kiểm thử Iceberg (multipart, xoá, versioning) trước khi dùng. **Phương án dự phòng: SeaweedFS** nếu ưu tiên độ trưởng thành hơn tính năng phân quyền. **[cần kiểm chứng]**: RustFS hỗ trợ versioning/ILM tương đương lệnh `mc` trong `init-minio.sh`.

### 2.2. Iceberg REST catalog (thay `tabulario/iceberg-rest`)

Vấn đề: không có bản mới từ 08/2024, **không xác thực, không phân quyền**. Ai vào được mạng Docker là ghi được mọi bảng. `apache/iceberg-rest-fixture` là image dùng cho kiểm thử, không dùng cho vận hành.

| Ứng viên | Giấy phép | Phân quyền | Cần thêm thành phần | Ghi chú |
|---|---|---|---|---|
| **Apache Polaris** (`apache/polaris`) | Apache-2.0, dự án ASF (tốt nghiệp incubator 02/2026) | **RBAC sẵn có**: principal → principal role → catalog role → privilege trên catalog/namespace/bảng; OAuth2 client credentials do Polaris tự cấp; cấp credential S3 tạm thời (credential vending) | PostgreSQL (dùng chung `postgres`), chạy `polaris-admin-tool` để bootstrap 1 lần | Không cần IdP ngoài |
| Lakekeeper (`quay.io/lakekeeper/catalog`) | Apache-2.0 | Theo quan hệ (OpenFGA), OIDC, có cầu nối OPA cho Trino | **OpenFGA + IdP OIDC (vd Keycloak)** | Mạnh nhưng thêm 2–3 container |
| Apache Gravitino, Project Nessie | Apache-2.0 | Có | Nhiều | Phạm vi rộng hơn nhu cầu |

**Đề xuất: Apache Polaris.** Đây là bản tham chiếu của ASF, có phân quyền đầy đủ mà không cần thêm IdP. Spark (Iceberg 1.6.1) và Trino đều hỗ trợ REST catalog có OAuth2. Platform chỉ cần sửa `spark-defaults.conf` và `trino/etc/catalog/iceberg.properties`; code DE dùng tên catalog `lakehouse`, không đổi.

Rủi ro: phải chuyển metadata bảng đang có sang catalog mới (đăng ký lại bảng bằng `register_table`, hoặc nạp lại từ đầu). **[cần kiểm chứng]**: image `apache/polaris` chính thức đã có sẵn driver PostgreSQL cho persistence `relational-jdbc` hay phải tự build.

### 2.3. Spark

**Đề xuất: giữ Spark 3.5** (Iceberg 1.6.1 của DE dùng runtime 3.5; Spark 4 cần Iceberg mới hơn → ảnh hưởng DE). Đổi image gốc sang `apache/spark:3.5.8-scala2.12-java17-python3-ubuntu` (bản vá mới nhất của dòng 3.5, Java 17 khớp với driver trong Airflow, Ubuntu 22.04). Vẫn cần Python 3.12 cho executor, và phải **kiểm tra SHA-256** file mã nguồn Python khi build. **[cần kiểm chứng]**: tag `3.5.8-…` là bản mới nhất và dùng Ubuntu 22.04.

### 2.4. Trino

**Đề xuất: giữ `trinodb/trino`** (Apache-2.0, phân quyền file-based đang dùng, có plugin OPA nếu cần chi tiết hơn; không dùng Ranger vì đó là công cụ của nhóm 1). Nâng lên bản mới (tag mới nhất thấy được là 480, dùng JDK mới hơn) **sau khi** kiểm thử bộ truy vấn của DE/DO, vì Trino có thay đổi phá vỡ giữa các bản. Có thể build image gọn hơn chỉ giữ 3 plugin cần dùng, để giảm bề mặt tấn công.

### 2.5. Airflow

Airflow 2.x hết hỗ trợ ngày 22/04/2026. Airflow 3 **phá vỡ tương thích DAG**: đổi đường dẫn import sang `airflow.sdk`, task không được truy cập thẳng DB metadata. DAG và plugin là code của DE/DO.

**Đề xuất:** giữ `apache/airflow:2.9.3` cho bài nộp 12/12. Sau đó lập kế hoạch lên Airflow 3 cùng DE/DO: chạy `ruff --select AIR3` trên DAG của họ để biết phải sửa gì. Platform chuẩn bị sẵn image Airflow 3 song song.

### 2.6. Superset (công cụ mở rộng của nhóm)

**Đề xuất:** giữ `apache/superset` (Apache-2.0, RBAC Flask-AppBuilder đủ cho Luồng 2) và nâng lên dòng 6.x để có Python được hỗ trợ và bản vá bảo mật. Đây là bước nhảy lớn (3.1 → 6.x): script cảnh báo của DO (`setup_alerts_reports.py`) và `superset_config.py` phải được kiểm thử lại. Nên làm **sau hạn nộp**. Ngay bây giờ: pin `trino==0.340.0` và bỏ `sqlalchemy-trino`. **[cần kiểm chứng]**: Superset 6.x vẫn chạy Celery Alerts & Reports với cấu hình hiện tại.

### 2.7. Redis → Valkey

**Đề xuất: `valkey/valkey:8.1-alpine`** (BSD-3-Clause, fork từ Redis 7.2.4, Linux Foundation). Không đổi gì phía Superset/Celery vì vẫn dùng giao thức `redis://`. Valkey có ACL user và `requirepass` để đặt mật khẩu (kế hoạch G2-3). Nên giữ tên service `redis` để không phải sửa `superset_config.py`. Dòng 9.x đã có (9.1.1) nhưng chọn 8.1 để tương thích an toàn với Celery 5.2. **[cần kiểm chứng]**: Celery 5.2.2/kombu chạy ổn với Valkey 8.1.

### 2.8. PostgreSQL

**Đề xuất: giữ `postgres:16-alpine`** (giấy phép PostgreSQL, Docker Official Image, hỗ trợ tới 11/2028), chỉ đổi tag trôi thành pin bản vá, ví dụ `postgres:16.x-alpine`. Không lên 17/18 lúc này vì phải `pg_upgrade` dữ liệu catalog.

### 2.9. Oracle (nguồn dữ liệu bắt buộc theo đề bài)

Oracle không phải mã nguồn mở. Bản miễn phí đang được duy trì là **Oracle Database Free 23ai**, image `gvenzl/oracle-free:23-slim`. Giới hạn giống XE: 2 CPU, 2 GB RAM, 12 GB dữ liệu. Image này còn được duy trì (dòng 23.26.x), cùng tác giả và cùng cách dùng (`APP_USER`, `healthcheck.sh`).

**Ràng buộc tương thích:** code DE ghi cứng `jdbc:oracle:thin:@oracle-db:1521/XEPDB1` (`src/ingestion/bronze_ingestor.py:48`). Muốn đổi mà không sửa code DE, platform phải tạo PDB tên `XEPDB1` bằng biến `ORACLE_DATABASE` của image **[cần kiểm chứng]** và nạp lại dữ liệu nguồn. Rủi ro cao trước hạn nộp → **làm sau 12/12**.

### 2.10. Image tăng cường bảo mật (tùy chọn)

Docker Hardened Images (DHI) miễn phí, mã nguồn mở Apache-2.0 từ 12/2025. Hơn 1.000 image dựng trên Debian/Alpine, có SBOM và provenance. Image này có thể thay cho bản gốc của PostgreSQL, Valkey, Python…. **[cần kiểm chứng]**: danh mục có đủ bản cho từng service và đúng phiên bản dự án cần. Cần tài khoản Docker Hub để xem danh mục.

## 3. Bảng đề xuất tổng hợp

| Thành phần | Hiện tại | Đề xuất | Lý do chính | Ảnh hưởng DE/DO | Khi nào |
|---|---|---|---|---|---|
| Object storage | `bitnamilegacy/minio` (đóng băng) | **RustFS** (dự phòng: SeaweedFS) | Còn duy trì, Apache-2.0, IAM + policy + OIDC | Không (giữ endpoint, `AWS_*`) | Sau khi thử nghiệm Iceberg |
| REST catalog | `tabulario/iceberg-rest` (không auth) | **Apache Polaris** | ASF, RBAC đầy đủ, OAuth2, không cần IdP | Không sửa code; phải chuyển metadata bảng | Sau 12/12 (chuyển dữ liệu) |
| Spark | `apache/spark:3.5.5` (Ubuntu 20.04, Java 11) | `apache/spark:3.5.8-scala2.12-java17-python3-ubuntu` | Bản vá mới, Java 17 đồng nhất | Không | Trước 12/12 (rủi ro thấp) |
| Trino | `455` (JDK 22 hết cập nhật) | Bản mới nhất sau kiểm thử | Bản vá, JDK được hỗ trợ | Kiểm thử truy vấn | Sau 12/12 |
| Airflow | 2.9.3 (EOL) | 2.9.3 → Airflow 3 | 2.x hết hỗ trợ | **Có**: DAG phải sửa | Lộ trình chung với DE/DO |
| Superset | 3.1.0 (Python 3.9) | Dòng 6.x | Bản vá, Python mới | **Có**: script cảnh báo của DO | Sau 12/12 |
| Redis | `redis:7-alpine` (RSAL/SSPL) | `valkey/valkey:8.1-alpine` | BSD-3, ACL | Không | Trước 12/12 (rủi ro thấp) |
| PostgreSQL | `16-alpine` (trôi) | `16.x-alpine` (pin) | Tái lập được | Không | Trước 12/12 |
| Oracle | XE 21c (không vá) | `gvenzl/oracle-free:23-slim` + PDB `XEPDB1` | Còn duy trì | Không nếu giữ `XEPDB1` | Sau 12/12 |
| Mailpit | `latest` | `v1.34.1` | Tái lập được | Không | Trước 12/12 |
| httpd | `2.4` | `2.4.x` (pin) | Tái lập được | Không | Trước 12/12 |

## 4. Việc nên làm trước hạn nộp 12/12 (rủi ro thấp, không đụng code DE/DO)

1. Pin tag: `mailpit:v1.34.1`, `postgres:16.x-alpine`, `httpd:2.4.x`; pin `trino==0.340.0` trong Dockerfile Superset và bỏ `sqlalchemy-trino`.
2. Spark Dockerfile: đổi sang biến thể Java 17 / Ubuntu 22.04 và kiểm tra SHA-256 mã nguồn Python.
3. Redis → Valkey, giữ tên service `redis`, thêm mật khẩu (gộp với G2-3).
4. Thêm `security_opt: [no-new-privileges:true]` cho các service không cần đổi user lúc chạy. **[cần kiểm chứng]** từng service vì `postgres`, `redis`, `oracle` đổi user trong entrypoint.
5. Quét lỗ hổng toàn bộ image (Trivy hoặc Docker Scout) và đưa kết quả vào báo cáo.

Thay MinIO, REST catalog, Oracle và nâng Airflow, Superset, Trino là việc lớn: cần kiểm thử, chuyển dữ liệu hoặc phối hợp với DE/DO. Các việc này ghi vào báo cáo như lộ trình production.

## Nguồn

- Airflow — phiên bản được hỗ trợ: https://airflow.apache.org/docs/stable/installation/supported-versions.html ; nâng lên Airflow 3: https://airflow.apache.org/docs/apache-airflow/3.4.0/installation/upgrading_to_airflow3.html
- Bitnami chuyển sang `bitnamilegacy`: https://www.docker.com/blog/broadcoms-new-bitnami-restrictions-migrate-easily-with-docker/ ; https://hub.docker.com/u/bitnamilegacy
- MinIO ngừng phát hành image và chế độ bảo trì: https://linuxiac.com/minio-ends-active-development/ ; https://www.gigazine.net/gsc_news/en/20251023-minio-stops-distributing-free-docker-images ; https://github.com/minio/minio
- So sánh lựa chọn thay MinIO: https://www.glukhov.org/data-infrastructure/object-storage/self-hosted-s3-alternatives/ ; https://lowcloud.io/en/blog/minio-alternatives
- RustFS IAM / OIDC: https://docs.rustfs.com/administration/iam/policies ; https://docs.rustfs.com/administration/iam/oidc ; https://docs.rustfs.com/administration/iam/sts
- SeaweedFS IAM và bucket policy: https://github.com/seaweedfs/seaweedfs/wiki/Amazon-IAM-API ; https://github.com/seaweedfs/seaweedfs/wiki/AWS-IAM-CLI
- Iceberg REST fixture: https://hub.docker.com/r/apache/iceberg-rest-fixture
- Apache Polaris — JDBC/PostgreSQL: https://polaris.apache.org/guides/jdbc/ ; https://polaris.apache.org/releases/1.7.0/metastores/relational-jdbc/
- Lakekeeper: https://github.com/lakekeeper/lakekeeper ; https://docs.lakekeeper.io/getting-started/
- So sánh catalog: https://dlthub.com/discover/apache-polaris ; https://lakeops.dev/blog/best-catalog-for-apache-iceberg
- Spark — chính sách phiên bản: https://spark.apache.org/versioning-policy.html ; image chính thức: https://hub.docker.com/_/spark/tags ; https://apache.googlesource.com/spark-docker
- Trino — Java: https://trino.io/blog/2024/03/13/java-22 ; https://trino.io/docs/current/release/release-476 ; tag: https://hub.docker.com/r/trinodb/trino/tags
- Superset — Docker: https://superset.apache.org/docs/installation/docker-builds ; https://preset.io/blog/apache-superset-6-1-release/
- Redis đổi giấy phép / Valkey: https://redis.io/blog/redis-adopts-dual-source-available-licensing/ ; https://www.theregister.com/2025/05/01/redis_returns_to_open_source/ ; https://valkey.io/download/ ; https://hub.docker.com/r/valkey/valkey
- Oracle Free — giới hạn: https://docs.oracle.com/en/database/oracle/oracle-database/23/xeinl/licensing-restrictions.html ; https://www.oracle.com/database/free/faq/ ; image: https://github.com/gvenzl/oci-oracle-free/blob/main/README.md
- Docker Hardened Images miễn phí: https://www.docker.com/blog/docker-hardened-images-for-every-developer/ ; https://www.docker.com/press-release/docker-makes-hardened-images-free-open-and-transparent-for-everyone/

<!-- HẾT `docs/platform/danh-gia-va-lua-chon-image.md` -->

---

<a id="tl-21"></a>

# [21] `docs/platform/kien-thuc-data-platform.md`

_Sửa lần cuối: ngntrongnam24 2026-12-08_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Kiến thức Data Platform — từ tổng quan đến chi tiết

> Dành cho người **chưa biết gì về hạ tầng**. Mọi con số lấy từ hệ thống thật của nhóm 5, đã kiểm chứng ngày 06/12/2026. Mỗi thuật ngữ được giải thích ở lần đầu xuất hiện; tra lại ở [Phần 12 – Thuật ngữ](#phần-12--thuật-ngữ).

## Mục lục
0. [Cách dùng tài liệu](#phần-0--cách-dùng-tài-liệu)
1. [Bức tranh tổng thể](#phần-1--bức-tranh-tổng-thể)
2. [Thành phần chức năng theo 8 lớp](#phần-2--thành-phần-chức-năng-theo-8-lớp)
3. [Từng công nghệ: 7 câu hỏi](#phần-3--từng-công-nghệ-7-câu-hỏi)
4. [Hình thức và mô hình triển khai](#phần-4--hình-thức-và-mô-hình-triển-khai)
5. [Độ tin cậy](#phần-5--độ-tin-cậy)
6. [Bảo mật](#phần-6--bảo-mật)
7. [Phân quyền](#phần-7--phân-quyền)
8. [Tài nguyên](#phần-8--tài-nguyên)
9. [Chọn image](#phần-9--chọn-image)
10. [Điểm mạnh, điểm yếu và đường lên production](#phần-10--điểm-mạnh-điểm-yếu-và-đường-lên-production)
11. [Phương pháp nghiên cứu một công nghệ](#phần-11--phương-pháp-nghiên-cứu-một-công-nghệ)
12. [Thuật ngữ](#phần-12--thuật-ngữ)

---

## Phần 0 – Cách dùng tài liệu

Học theo 5 buổi. Mỗi buổi khoảng 1–2 giờ, vừa đọc vừa mở hệ thống thật để xem:

| Buổi | Đọc | Thực hành |
|---|---|---|
| 1 | Phần 1, 2 | Chạy `docker compose ps`, mở từng giao diện web (Phần 2) |
| 2 | Phần 3, 4 | Chạy `airflow dags test customers_pipeline`, quan sát từng bước như Phần 4.4 |
| 3 | Phần 5, 6 | Chạy `python infrastructure/scripts/platform_check.py`, đọc từng mục |
| 4 | Phần 7, 8, 9 | Thử đăng nhập Trino bằng `superset_service` rồi thử ghi bảng (sẽ bị chặn); chạy `docker stats` |
| 5 | Phần 10, 11 | Tự trả lời [`cau-hoi-van-dap.md`](cau-hoi-van-dap.md) mà không nhìn đáp án |

Tài liệu chi tiết đi kèm:
- Thao tác vận hành: [`van-hanh-platform.md`](van-hanh-platform.md).
- Sửa lỗi: [`runbook-ha-tang.md`](runbook-ha-tang.md).
- Lý do chọn từng image: [`bo-image-da-chot.md`](bo-image-da-chot.md).
- Đăng nhập Trino: [`../xac-thuc-trino.md`](../xac-thuc-trino.md).

---

## Phần 1 – Bức tranh tổng thể

### 1.1. Bài toán

Đề bài (trang 15): một doanh nghiệp có **dữ liệu đơn hàng** nằm ở hai nơi:
- File **CSV**: thư mục `data/customers`, `products`, `stores`, `sales`.
- CSDL **Oracle**.

Nhóm phải dựng một "nhà máy dữ liệu" mini làm 4 việc: **nạp → lưu → xử lý → truy vấn**.

### 1.2. Lake, Warehouse, Lakehouse — ví dụ thư viện

| | Ví dụ đời thường | Ưu | Nhược |
|---|---|---|---|
| **Data Lake** | Kho chứa sách đổ đống, không có mục lục | Rẻ, chứa được mọi thứ | Khó tìm; hai người sửa cùng lúc là hỏng |
| **Data Warehouse** | Thư viện xịn, sách xếp ngay ngắn, có thủ thư | Tìm nhanh, đúng, an toàn | Đắt; chỉ nhận sách đã "đóng gáy chuẩn" |
| **Lakehouse** | Kho rẻ của Lake, cộng **mục lục điện tử** và **thủ thư** của Warehouse | Rẻ mà vẫn tra cứu chuẩn, có lịch sử | Phải ghép nhiều công nghệ, nên cần người làm Platform |

Trong dự án:
- **Kho** = MinIO.
- **Mục lục điện tử** = Iceberg + catalog.
- **Thủ thư tra cứu** = Trino.
- **Thợ sắp xếp sách** = Spark.

### 1.3. Ba tầng dữ liệu Bronze / Silver / Gold

| Tầng | Ví dụ | Trong dự án |
|---|---|---|
| **Bronze** (thô) | Quặng vừa đào lên | Bản sao nguyên trạng từ Oracle và CSV, thêm cột ghi nguồn và giờ nạp |
| **Silver** (sạch) | Quặng đã lọc tạp chất | Đã chuẩn hoá, bỏ trùng, kiểm chất lượng. Dòng lỗi được chuyển sang `quarantine.silver_rejects`. Khách hàng, sản phẩm, cửa hàng giữ lịch sử thay đổi (SCD2) |
| **Gold** (thành phẩm) | Trang sức bày bán | Mô hình sao: `fact_sales` cùng các bảng `dim_*`, phục vụ báo cáo |

Ngoài ra còn 2 khu phụ: `audit` (nhật ký chạy và kết quả kiểm chất lượng) và `quarantine` (dòng bị loại).

### 1.4. Dữ liệu chảy qua hệ thống thế nào

```mermaid
flowchart LR
    subgraph Nguon["Nguồn"]
        ORA[(Oracle XE)]
        CSV[/File CSV/]
    end
    subgraph Xuly["Xử lý (Spark)"]
        B[Bronze] --> S[Silver] --> G[Gold]
    end
    subgraph Luutru["Lưu trữ"]
        MINIO[(MinIO<br/>bucket lakehouse<br/>file Parquet)]
        CAT[iceberg-rest<br/>catalog] --> PG[(Postgres<br/>con trỏ bảng)]
    end
    AF[Airflow<br/>lên lịch] -. ra lệnh .-> Xuly
    ORA --> B
    CSV --> B
    Xuly -- ghi file --> MINIO
    Xuly -- cập nhật mục lục --> CAT
    TRINO[Trino<br/>SQL] -- đọc mục lục --> CAT
    TRINO -- đọc file --> MINIO
    SUP[Superset<br/>SQL Lab] --> TRINO
    SUP -- báo cáo email --> MAIL[Mailpit<br/>email]
```

### 1.5. Ba vai trò trong nhóm

| Vai trò | Làm gì | Sở hữu file |
|---|---|---|
| **Platform (DP)** | Dựng và giữ "nhà máy" chạy ổn: máy móc, đường điện, khoá cửa | `docker-compose.yml`, `infrastructure/{spark,trino,minio,...}`, `docs/platform/` |
| **Data Engineer (DE)** | Viết "dây chuyền": đọc nguồn, làm sạch, tổng hợp | `src/`, DAG `*_pipeline.py`, `src/config`, `src/sql/ddl` |
| **DataOps (DO)** | Kiểm tra chất lượng, theo dõi, cảnh báo, báo cáo | `daily_report_dag.py`, `tests/dataops_*`, script cảnh báo Superset |

Nguyên tắc: Platform **không sửa code DE/DO**; hạ tầng phải chạy được với code của họ. Chi tiết ở `pham-vi-va-ke-hoach-data-platform.md`, mục 2.4.

---

## Phần 2 – Thành phần chức năng theo 8 lớp

Hệ thống có **19 service** (chương trình chạy trong container), chia theo chức năng:

| Lớp | Câu hỏi lớp đó trả lời | Service | Công nghệ | Cổng mở trên máy (`127.0.0.1`) |
|---|---|---|---|---|
| 1. Nguồn | Dữ liệu gốc ở đâu? | `oracle-db` | Oracle XE 21 | 1521 |
| 2. Lưu trữ | File nằm ở đâu? | `minio` | MinIO (S3) | 9000 (API), 9001 (Console) |
| 3. Catalog | Bảng X gồm những file nào? | `iceberg-rest` + `postgres` | Iceberg REST + PostgreSQL 16 | Postgres 5432; REST **không mở** |
| 4. Xử lý | Ai biến đổi dữ liệu? | `spark-master`, `spark-worker` | Apache Spark 3.5.5 | 8080, 8081 (giao diện) |
| 5. Điều phối | Ai ra lệnh chạy, theo thứ tự nào? | `airflow-scheduler`, `airflow-webserver` | Apache Airflow 2.9.3 | 8083 |
| 6. Truy vấn | Ai trả lời câu SQL? | `trino` | Trino 455 | 8082 (HTTPS) |
| 7. Khai thác | Người dùng xem dữ liệu ở đâu? | `superset`, `superset-worker`, `superset-beat`, `redis` | Superset 3.1, Celery, Valkey | 8088 |
| 8. Vận hành và phụ trợ | Ai lo sao lưu, khởi tạo, gửi mail? | `pg-backup`, `mailpit`, `minio-init`, `airflow-init`, `superset-init`, `airflow-log-cleanup` | PostgreSQL tools, Mailpit, script shell | 8025 (Mailpit) |

Service có đuôi `-init` và `airflow-log-cleanup` **chạy một lần rồi thoát** (trạng thái `Exited (0)` là bình thường). Các service còn lại chạy liên tục.

---

## Phần 3 – Từng công nghệ: 7 câu hỏi

Mỗi công nghệ được trả lời theo cùng 7 câu: **(1) Là gì · (2) Giải quyết vấn đề gì · (3) Vì sao chọn, so với lựa chọn khác · (4) Chạy thế nào trong dự án · (5) Điểm mạnh · (6) Điểm yếu · (7) Tham số cần nhớ.**

### 3.1. Oracle XE — nguồn dữ liệu
1. CSDL quan hệ của Oracle, bản miễn phí "Express Edition".
2. Giả lập hệ thống nghiệp vụ của doanh nghiệp: đề bài nói dữ liệu nằm ở Oracle.
3. Đề bài bắt buộc. Image `gvenzl/oracle-xe` gọn và phổ biến nhất cho môi trường thử nghiệm.
4. 1 container, DB `XEPDB1`. Spark đọc qua JDBC (thư viện `ojdbc11`). Trino đọc được nhưng chỉ ở chế độ chỉ đọc.
5. Giống môi trường doanh nghiệp thật.
6. Ngốn RAM nhất trong các nguồn: khoảng 2 GB.
7. `mem_limit: 2560m`. Cổng 1521.

### 3.2. MinIO — kho lưu file (object storage)
1. Phần mềm lưu file kiểu "object storage", nói chuyện bằng giao thức **S3** của Amazon. Thứ tự tổ chức: *bucket* (thùng) → *object* (file).
2. Cần một kho rẻ, chứa được rất nhiều file Parquet, và mọi công cụ (Spark, Trino) đều biết cách đọc. S3 là "ngôn ngữ chung" đó.
3. So sánh:
   - **HDFS**: cần cả cụm Hadoop, nặng.
   - **Ceph**: mạnh nhưng phức tạp, cần nhiều máy.
   - **SeaweedFS, Garage**: nhẹ nhưng ít tài liệu cho Iceberg.
   - Đề bài chỉ định MinIO.
4. 1 container.
   - Bucket `lakehouse` có bật **versioning**: giữ bản cũ khi file bị ghi đè hoặc xoá.
   - **ILM** tự dọn bản cũ sau 7 ngày.
   - Spark và Trino dùng user ứng dụng `lakehouse-app`, không dùng root.
5. Chuẩn S3, có giao diện web, nhẹ.
6. Bản cộng đồng đã ngừng bảo trì từ 2025–2026 (xem Phần 9). Chạy 1 node nên không có bản sao dự phòng.
7. `GOMEMLIMIT=512MiB`, `mem_limit: 1g`. Bucket chuẩn: `lakehouse`.

### 3.3. Apache Iceberg — định dạng bảng
1. **Không phải phần mềm chạy riêng**, mà là một *quy ước* (định dạng bảng). Nó gồm các file metadata ghi lại:
   - bảng gồm những file Parquet nào,
   - schema (danh sách cột, kiểu dữ liệu),
   - lịch sử các phiên bản (*snapshot*).
2. Một đống file Parquet trên MinIO thì không phải "bảng":
   - Hai người cùng ghi sẽ hỏng dữ liệu.
   - Không xoá hay sửa được từng dòng.
   - Không quay lại phiên bản cũ được.

   Iceberg đem lại **ACID** (ghi trọn vẹn hoặc không ghi gì), `MERGE`, *time travel*, và đổi schema an toàn.
3. So sánh:
   - **Delta Lake**: gắn chặt với Spark/Databricks; Trino đọc được nhưng hệ sinh thái hẹp hơn.
   - **Hudi**: mạnh về ghi liên tục nhưng phức tạp.
   - Iceberg trung lập, Spark và Trino đều hỗ trợ đầy đủ. Đề bài chỉ định Iceberg.
4. Phiên bản 1.6.1. Jar trong image Airflow, có kiểm SHA-256.
5. Có snapshot nên chạy lỗi thì quay lại được (`rollback_table`).
6. Sinh nhiều file nhỏ và snapshot, cần bảo trì định kỳ (việc của DE, chưa làm).
7. Định dạng file dữ liệu là Parquet. Bảng được chia nhỏ theo cột (*partition*), ví dụ `fact_sales` chia theo tháng.

### 3.4. iceberg-rest + PostgreSQL — catalog ("mục lục")
1. **Catalog** là cuốn sổ ghi "bảng `gold.fact_sales` hiện trỏ tới file metadata nào".
   - `iceberg-rest` là dịch vụ web để Spark và Trino hỏi sổ đó.
   - Bản thân cuốn sổ nằm trong DB Postgres `iceberg_catalog_lakehouse` (kiểu JdbcCatalog).
2. Spark và Trino phải **cùng nhìn một mục lục**: Spark ghi xong là Trino thấy ngay.
3. So sánh:
   - **Hive Metastore**: cũ, nặng, gắn với Hadoop.
   - **Nessie, Polaris, Lakekeeper**: hiện đại, có xác thực, nhưng mới và phức tạp hơn mức lab cần.
   - REST catalog là chuẩn chính thức của Iceberg.
4. 1 container `iceberg-rest` (heap 384 MB), không mở cổng ra máy.
5. Chuẩn, nhẹ, dễ thay bằng catalog khác sau này mà không phải sửa code Spark.
6. **Không có xác thực**: ai vào được mạng nội bộ là gọi được. Image `tabulario` không còn được cập nhật.
7. Mất DB catalog thì không còn biết file nào thuộc bảng nào. Vì vậy phải sao lưu mỗi ngày (Phần 5).

### 3.5. PostgreSQL — CSDL dùng chung cho metadata
1. CSDL quan hệ mã nguồn mở.
2. Lưu "trạng thái" của 3 hệ thống, mỗi hệ một DB và một user riêng:
   - Catalog Iceberg: DB `iceberg_catalog_lakehouse`, user `iceberg`.
   - Airflow: DB `airflow`, user `airflow` (lịch sử chạy, Connection).
   - Superset: DB `superset`, user `superset` (người dùng, câu SQL đã lưu).
3. Cả Airflow, Superset và iceberg-rest đều hỗ trợ Postgres tốt nhất. Dùng chung 1 instance để tiết kiệm RAM trong lab.
4. 1 container `postgres:16.16-alpine`, khoảng 80 MB RAM.
5. Ổn định, nhẹ.
6. Là **điểm lỗi đơn** (SPOF): Postgres chết thì cả 3 hệ cùng dừng.
7. Sao lưu bằng `pg-backup`; cách khôi phục ở `van-hanh-platform.md` mục 5.

### 3.6. Apache Spark — động cơ xử lý
1. Engine tính toán phân tán: chia việc lớn thành nhiều phần nhỏ chạy song song.
2. Đọc khoảng 1 triệu khách hàng và 550 nghìn dòng sales, làm sạch, ghép và `MERGE` vào Iceberg. Python thuần (Pandas) dễ hết RAM và không ghi Iceberg chuẩn được.
3. So sánh:
   - **Pandas**: một máy, một lõi.
   - **Flink**: mạnh về dữ liệu chảy liên tục (streaming), không cần cho bài toán batch.
   - **dbt**: chỉ viết SQL, phải dựa vào engine khác.
   - Đề bài chỉ định Spark.
4. **Mô hình master/worker, client mode:**
   - `spark-master`: "quản đốc", chỉ phân việc (heap 256 MB).
   - `spark-worker`: "công nhân", nhận 2 lõi CPU và 2 GB.
   - Mỗi job sinh 1 **executor** (2 GB) trên worker.
   - **Driver** (bộ não của job, 1 GB) chạy **bên trong container `airflow-scheduler`** (gọi là *client mode*).
5. Mạnh, chuẩn công nghiệp, đọc được nhiều nguồn.
6. Tốn RAM. Spark standalone không có xác thực.
7. Cấu hình ở `infrastructure/spark/conf/spark-defaults.conf`:
   - Catalog tên `lakehouse`.
   - `spark.executor.memory=2g`, `spark.driver.memory=1g`.
   - `spark.sql.iceberg.vectorization.enabled=false` (bật lên thì hỏng cột chữ).
   - Python 3.12 ở cả driver và executor.

### 3.7. Apache Airflow — người điều phối
1. Công cụ lên lịch và điều phối công việc. Mỗi quy trình là một **DAG** (đồ thị các bước có thứ tự).
2. Cần chạy hằng ngày, đúng thứ tự (Bronze → Silver → Gold), tự thử lại khi lỗi, gửi mail khi hỏng, và có giao diện xem lịch sử.
3. So sánh:
   - **cron**: chỉ hẹn giờ, không có thứ tự, thử lại hay giao diện.
   - **Dagster, Prefect**: hiện đại nhưng ít phổ biến trong doanh nghiệp Việt Nam.
   - Airflow là chuẩn ngành.
4. Thành phần:
   - `airflow-scheduler` (bộ lập lịch, kiêm chỗ chạy Spark driver).
   - `airflow-webserver` (giao diện, cổng 8083).
   - **LocalExecutor**: chạy task ngay trong scheduler, không cần thêm máy.
   - Pool `spark` có 1 slot, nên mỗi lúc chỉ chạy 1 job Spark.
   - **Dataset**: `customers`, `stores`, `products` xong thì tự kích hoạt `sales_pipeline`, rồi tới `daily_report`.
5. Thử lại tự động (`retries: 1`, sau 5 phút); xem log từng bước.
6. LocalExecutor chỉ dùng 1 máy. Tạo lại scheduler sẽ giết job Spark đang chạy.
7. `AIRFLOW__CORE__FERNET_KEY` bắt buộc (mã hoá mật khẩu lưu trong DB). Hiện cả 9 DAG đang tạm dừng (quyết định của nhóm).

### 3.8. Trino — người trả lời câu SQL
1. Engine truy vấn SQL phân tán, đọc thẳng dữ liệu tại chỗ, không cần nạp vào kho riêng.
2. Người dùng và Superset cần SQL nhanh trên bảng Iceberg. Trino còn đọc được Oracle trong cùng câu SQL (*federation*).
3. So sánh:
   - **Spark SQL**: khởi động chậm, hợp với ETL hơn hỏi đáp.
   - **Presto**: anh em sinh đôi, cộng đồng nhỏ hơn.
   - **Dremio**: bản đầy đủ phải trả phí.
   - Đề bài chỉ định Trino.
4. 1 node đóng cả vai **coordinator** (lập kế hoạch) lẫn **worker** (làm việc). Heap 1 GB, mỗi câu truy vấn tối đa 640 MB. Hai catalog:
   - `iceberg`: trỏ tới iceberg-rest và MinIO.
   - `oracle`.
5. Nhanh, chuẩn SQL, có TLS, mật khẩu và phân quyền.
6. 1 node nên không chịu lỗi. Bản 455 đã cũ.
7. Ở `infrastructure/trino/etc/`:
   - `config.properties`: HTTPS + PASSWORD.
   - `rules.json`: phân quyền.
   - `jvm.config`: heap.

### 3.9. Lối đọc Trino cho DAG (HTTPS) — thay cho trino-proxy đã gỡ
1. DAG hoặc script trong Airflow đọc Trino qua HTTPS 8443 bằng Connection `trino_default` (tài khoản `airflow_service`, chỉ đọc).
2. Trước ngày 07/12 có `trino-proxy` (nginx) làm cầu nối HTTP không mật khẩu cho DAG `daily_report` của DO.
3. Đã gỡ proxy vì: đề bài không yêu cầu báo cáo email tự động, Superset Alerts & Reports đã làm việc này, và bớt được một đường không mật khẩu.
4. Mẫu code: `TRINO_TRONG_CONTAINER` trong `infrastructure/scripts/platform_check.py`.
5. Chi tiết: `van-hanh-platform.md` mục 4.

### 3.10. Superset + Celery + Valkey — công cụ khai thác
1. **Superset** là web để viết SQL (SQL Lab), xem dữ liệu và đặt cảnh báo. **Celery** chạy việc nền như gửi cảnh báo theo lịch. **Valkey** là "hàng đợi" giữa Superset và Celery.
2. Người không biết lệnh vẫn truy vấn được qua trình duyệt. Đây là **công cụ mở rộng** của nhóm 5 (không làm dashboard).
3. So sánh:
   - **Metabase**: dễ hơn nhưng yếu về phân quyền chi tiết.
   - **Redash**: ít được bảo trì.
   - Superset do đề bài phân cho nhóm.
   - **Valkey** thay Redis vì Redis đổi giấy phép năm 2024; Valkey là bản mã nguồn mở thuộc Linux Foundation và tương thích 100%.
4. Ba container:
   - `superset`: web, cổng 8088.
   - `superset-worker`: Celery, 2 luồng.
   - `superset-beat`: đồng hồ hẹn giờ.

   Cùng với Valkey có mật khẩu, tất cả nằm ở mạng riêng `bi_net`.
5. Giao diện thân thiện, phân quyền theo vai trò.
6. Bản 3.1 đã hết hỗ trợ. Không nâng cấp vì sợ làm hỏng script cảnh báo của DO.
7. Kết nối Trino bằng `superset_service` qua HTTPS. Khoá `SUPERSET_SECRET_KEY` ở `.env`.

### 3.11. Mailpit — hộp thư giả
1. Máy chủ email giả: nhận mọi email và hiện trên web, không gửi ra Internet.
2. Cho phép thử chức năng gửi email (mail báo lỗi DAG, báo cáo hằng ngày) mà không làm phiền ai.
3. Nhẹ hơn cài máy chủ mail thật.
4. Cổng SMTP 1025, giao diện web 8025.

### 3.12. Service phụ trợ (chạy một lần hoặc chạy nền)

| Service | Việc | Khi nào chạy |
|---|---|---|
| `minio-init` | Tạo bucket, bật versioning và ILM, tạo user `lakehouse-app` cùng policy | Mỗi lần `up`, xong thì thoát |
| `airflow-init` | Nâng cấp DB Airflow, tạo tài khoản admin | Mỗi lần `up` |
| `superset-init` | Nâng cấp DB Superset, tạo admin, nạp quyền mặc định | Mỗi lần `up` |
| `airflow-log-cleanup` | Xoá log task cũ hơn 30 ngày | Mỗi lần `up`, hoặc chạy tay |
| `pg-backup` | Sao lưu mọi DB Postgres; giữ 14 ngày; lỗi thì thử lại sau 5 phút | Chạy nền, mỗi 24 giờ |

---

## Phần 4 – Hình thức và mô hình triển khai

### 4.1. Hình thức: Docker Compose trên một máy

| Khái niệm | Ví dụ đời thường | Trong dự án |
|---|---|---|
| **Image** | Bản thiết kế + nguyên liệu đóng hộp của một chiếc máy | `trinodb/trino:455`, `lakehouse-spark:3.5.5` (tự build) |
| **Container** | Một chiếc máy được lắp từ bản thiết kế đó, đang chạy | 19 service |
| **Volume** | Ổ cứng gắn ngoài, tháo máy ra vẫn còn dữ liệu | `minio_data`, `postgres_data`, `oracle_data`… |
| **Network** | Mạng nội bộ riêng giữa các máy | `lakehouse_net`, `bi_net` |
| **Docker Compose** | Bản vẽ cả nhà máy: máy nào, nối dây ra sao | `docker-compose.yml` |
| **Healthcheck** | Bác sĩ khám định kỳ cho từng máy | Mỗi service có lệnh tự kiểm tra |

**Vì sao chọn Compose mà không chọn Kubernetes (K8s)?**
- Đề bài là lab trên PC (trang 9–10), và mọi thành viên phải chạy được trên laptop.
- K8s cần nhiều máy, thêm nhiều thành phần và tốn RAM. K8s là con đường khi lên production (Phần 10).

### 4.2. Có bao nhiêu node

**Cả hệ thống chạy trên 1 máy vật lý** (một "node" theo nghĩa phần cứng). Bên trong:

| Hệ | Số tiến trình | Vai trò |
|---|---|---|
| Spark | 1 master + 1 worker; mỗi job thêm 1 driver (trong scheduler) và 1 executor (trên worker) | Worker được 2 lõi CPU, 2 GB |
| Trino | 1 node vừa là coordinator vừa là worker | `node-scheduler.include-coordinator=true` |
| Airflow | 1 scheduler (LocalExecutor) + 1 webserver | Task chạy ngay trong scheduler |
| Superset | 1 web + 1 worker Celery (2 luồng) + 1 beat | |
| Các hệ còn lại | Mỗi hệ 1 instance | |

### 4.3. Khởi động theo thứ tự nào

`depends_on` + healthcheck bảo đảm "có điện rồi mới bật máy":

```mermaid
flowchart TD
    PG[postgres] --> PGB[pg-backup]
    PG --> REST[iceberg-rest]
    MINIO[minio] --> MINIT[minio-init] --> REST
    REST --> TRINO[trino]
    SM[spark-master] --> SW[spark-worker]
    PG --> AINIT[airflow-init] --> SCH[airflow-scheduler]
    REST --> SCH
    SM --> SCH
    AINIT --> WEB[airflow-webserver]
    AINIT --> LOGC[airflow-log-cleanup]
    PG --> SINIT[superset-init] --> SUP[superset / worker / beat]
    VALKEY[redis = Valkey] --> SUP
```

### 4.4. Một lần chạy `customers_pipeline` diễn ra thế nào

1. **Airflow scheduler** thấy đến lịch (`@daily`) và bắt đầu task `bronze_oracle`.
2. Task gọi `spark-submit` ở **client mode**: **driver** Spark khởi động *bên trong* container scheduler, xin `spark-master` cấp người làm.
3. `spark-master` bảo `spark-worker` mở một **executor** (2 GB, 2 lõi).
4. Executor đọc Oracle qua JDBC, chỉ lấy dòng mới hơn mốc (*watermark*) lần trước. Không có gì mới thì task kết thúc với mã 99 và được đánh dấu **Skipped**.
5. Executor ghi file **Parquet** lên MinIO (`s3://lakehouse/bronze/customers/data/...`) bằng user `lakehouse-app`.
6. Driver tạo file metadata Iceberg mới, rồi gọi **iceberg-rest** để "lật trang mục lục". Iceberg-rest lưu con trỏ mới vào **Postgres**. Bước này là nguyên tử: hoặc xong hết, hoặc như chưa có gì.
7. Lặp lại với `bronze_csv`, rồi `silver_customers`:
   - Silver làm sạch, kiểm chất lượng, và `MERGE` theo khoá (nên chạy lại không nhân đôi).
   - Lỗi giữa chừng thì quay lại snapshot cũ.
8. Task `done` phát **Dataset** `lakehouse://customers`. Khi đủ cả 3 bảng chủ, Airflow tự chạy `sales_pipeline`.
9. Báo cáo email hằng ngày do **Superset Alerts & Reports** chạy: hỏi **Trino** → Trino đọc mục lục từ iceberg-rest và đọc file từ MinIO → gửi mail qua **Mailpit**.
10. Người dùng mở **Superset**, viết SQL. Superset gọi Trino bằng `superset_service`, chỉ có quyền đọc.

Thời gian thật (dựng từ đầu, 06/12):
- `customers` khoảng 8 phút, `stores` khoảng 6, `products` khoảng 5, `sales` khoảng 10.
- Tổng 29 phút trên máy giả lập 12 GB.

### 4.5. Mạng và cổng

```mermaid
flowchart LR
    subgraph L["lakehouse_net (lớp dữ liệu)"]
        ORA[Oracle]
        MINIO[MinIO]
        REST[iceberg-rest]
        SPARK[Spark]
        AF[Airflow]
        MAIL[Mailpit]
    end
    subgraph B["bi_net (lớp khai thác)"]
        SUP[Superset web/worker/beat]
        VK[Valkey]
    end
    TRINO[Trino] --- L
    TRINO --- B
    PG[Postgres] --- L
    PG --- B
    MAIL --- B
```

- Superset **không** gọi thẳng được MinIO, Oracle, Spark hay catalog. Mọi truy vấn phải qua Trino, nơi có xác thực và phân quyền.
- Mọi cổng chỉ mở trên `127.0.0.1`: máy khác trong mạng LAN không truy cập được.
- iceberg-rest và Spark 7077 không mở cổng ra máy.

---

## Phần 5 – Độ tin cậy

### 5.1. Những gì đã tích hợp

| Rủi ro | Cơ chế chống | Ở đâu |
|---|---|---|
| Service treo mà không ai biết | **Healthcheck** cho mọi service chạy lâu | `docker-compose.yml` |
| Service chết | `restart: unless-stopped` tự bật lại | compose |
| Bật sai thứ tự | `depends_on` theo điều kiện `service_healthy` | compose |
| Một service ăn hết RAM, kéo sập cả máy | `mem_limit` cho từng service | compose, Phần 8 |
| Log container đầy đĩa | Xoay vòng 5 file × 10 MB | `x-logging` |
| Log Airflow phình | `airflow-log-cleanup` (30 ngày) | Phần 3.12 |
| Mất DB catalog, Airflow hoặc Superset | `pg-backup` mỗi 24 giờ, giữ 14 ngày, lỗi thì thử lại sau 5 phút; **đã diễn tập khôi phục: dưới 2 giây** | `bien-ban-dien-tap-khoi-phuc.md` |
| Ghi đè hoặc xoá nhầm file trên MinIO | Versioning + giữ bản cũ 7 ngày | `minio-init` |
| Job ghi dở rồi lỗi | Iceberg ghi nguyên tử; Silver quay lại snapshot cũ | code DE + Iceberg |
| Chạy lại bị nhân đôi dữ liệu | Watermark + `MERGE` theo khoá (đã kiểm: chạy lại, số dòng giữ nguyên) | code DE |
| Lỗi tạm thời (mạng chập chờn) | Airflow tự thử lại 1 lần sau 5 phút | `dag_common.py` |
| Hai job Spark tranh RAM | Pool `spark` 1 slot | Airflow |
| Không biết hệ thống có ổn không | `platform_check.py` kiểm 13 mục (chỉ đọc) bằng một lệnh | `infrastructure/scripts/` |

### 5.2. Điểm lỗi đơn (SPOF) — điểm yếu thật của mô hình 1 máy

| Thành phần | Nếu nó chết | Cách khắc phục trên production |
|---|---|---|
| Cả máy | Mọi thứ dừng | Cụm nhiều máy (K8s) |
| Postgres | Airflow, Superset và catalog cùng dừng | Postgres HA (Patroni) hoặc dịch vụ CSDL có sẵn |
| MinIO | Không đọc/ghi được dữ liệu | Storage phân tán, nhiều ổ hoặc nhiều máy, có erasure coding |
| Trino (1 node) | Không truy vấn được | 1 coordinator + nhiều worker |
| Spark worker | Không xử lý được | Nhiều worker, hoặc Spark trên K8s |
| Airflow scheduler | Không chạy lịch; job đang chạy chết vì driver nằm trong scheduler | Nhiều scheduler + CeleryExecutor hoặc KubernetesExecutor |

---

## Phần 6 – Bảo mật

Đi từ ngoài vào trong, giống như các lớp cửa của một ngôi nhà:

| Lớp | Đã làm | Tác dụng |
|---|---|---|
| **1. Mạng** | Cổng chỉ mở trên `127.0.0.1`; tách 2 mạng `lakehouse_net` / `bi_net`; catalog và Spark 7077 không mở cổng | Người ngoài không chạm tới; Superset không vòng qua Trino được |
| **2. Xác thực** (bạn là ai?) | Trino HTTPS + mật khẩu (mật khẩu băm bcrypt trong `password.db`); Valkey có mật khẩu; mỗi DB Postgres có mật khẩu riêng | Phải đăng nhập mới dùng được |
| **3. Phân quyền** (bạn được làm gì?) | Trino `rules.json`; MinIO policy `lakehouse-rw`; Superset theo vai trò | Xem Phần 7 |
| **4. Mã hoá** | TLS cho Trino (chứng chỉ còn hạn tới 02/12/2027); Fernet key mã hoá mật khẩu Connection trong DB Airflow | Không ai đọc trộm được trên đường truyền hay trong DB |
| **5. Secret** | Toàn bộ mật khẩu và khoá nằm trong `.env`, file này **không bao giờ commit** (đã kiểm). Compose báo lỗi ngay nếu thiếu biến bắt buộc | Không lộ lên GitHub |
| **6. Container** | Airflow chạy uid 50000 (không phải root); mỗi container có giới hạn RAM | Bị chiếm thì thiệt hại nhỏ |
| **7. Chuỗi cung ứng** | Ghim phiên bản image; jar Iceberg/Oracle kiểm **SHA-256** lúc build; không tải thư viện lúc chạy | Không bị "đánh tráo" thư viện |

**Điểm yếu còn lại** (nói thẳng khi vấn đáp; đây là ranh giới lab và production):
- iceberg-rest và Spark standalone **không có xác thực**, chỉ dựa vào việc nằm trong mạng nội bộ.
- `SUPERSET_SECRET_KEY` và `AIRFLOW__WEBSERVER__SECRET_KEY` vẫn là giá trị mẫu. Lab chạy localhost nên chấp nhận được; production phải sinh ngẫu nhiên.
- MinIO bản cộng đồng hết bảo trì; Superset 3.1 hết hỗ trợ.
- Secret nằm trong file `.env`; production dùng secret manager hoặc KMS.

---

## Phần 7 – Phân quyền

**Nguyên tắc đặc quyền tối thiểu (least privilege):** mỗi tài khoản chỉ có đúng quyền nó cần. Giống như bảo vệ giữ chìa cổng chứ không giữ chìa két sắt: lỡ mất chìa thì thiệt hại nhỏ.

| Hệ thống | Tài khoản | Quyền | Dùng bởi |
|---|---|---|---|
| **MinIO** | root (`MINIO_ROOT_USER`) | Toàn quyền | Chỉ quản trị: Console, `minio-init` |
| | `lakehouse-app` | Policy `lakehouse-rw`: đọc/ghi object **chỉ trong bucket dự án** | Spark, Trino, iceberg-rest |
| **Postgres** | `airflow` | Chỉ DB `airflow` | Airflow |
| | `superset` | Chỉ DB `superset` | Superset |
| | `iceberg` | Chỉ DB `iceberg_catalog_lakehouse` | iceberg-rest |
| **Trino** (`rules.json`) | `superset_service`, `airflow_service` | `iceberg`: **chỉ đọc**; `oracle`: **không thấy** | Superset; DAG/script qua Connection `trino_default` |
| | Người dùng khác (DE, quản trị) | `iceberg`: toàn quyền; `oracle`: chỉ đọc | Thao tác thủ công |
| **Superset** | `Admin` | Toàn quyền | Quản trị |
| | `DE_Custom`, `Analyst_Custom` | Theo bảng ở `luong-superset-chi-tiet.md` (Analyst không xem `audit` hay dữ liệu cá nhân) | Người dùng |

Đã kiểm thật: `superset_service` đọc được `gold.fact_sales`, nhưng bị chặn khi tạo bảng, xoá dữ liệu hoặc đọc Oracle (`platform_check.py` mục 6).

Có **hai lớp chặn** nối tiếp: Superset chặn theo vai trò trước, rồi Trino chặn theo tài khoản dịch vụ. Lớp này sót thì lớp kia vẫn giữ.

---

## Phần 8 – Tài nguyên

### 8.1. Cách tính

Đo đỉnh RAM thật khi chạy việc nặng nhất (dựng lại cả 4 pipeline), cộng lại, rồi để dư một khoảng an toàn. **Không đoán.**

### 8.2. Số đo thật (06/12/2026, máy giả lập 12 GB)

| Service | Giới hạn | Đỉnh đo được |
|---|---|---|
| `spark-worker` (có executor) | 3.5 GB | 2.8 GB |
| `oracle-db` | 2.5 GB | 2.0 GB |
| `airflow-scheduler` (có Spark driver) | 3 GB | 1.8 GB |
| `minio` | 1 GB | 0.9 GB |
| `trino` | 1.5 GB | 0.7 GB |
| `airflow-webserver` | 1.5 GB | 0.7 GB |
| Superset (3 container) | 3 GB | 0.9 GB |
| `iceberg-rest`, `spark-master`, Postgres, các service còn lại | | 0.6 GB |
| **Tổng lúc nặng nhất** | | **khoảng 9–9.5 GB** (có dùng swap) |

### 8.3. Quy tắc cho từng máy

- **RAM cho Docker (WSL) = tổng RAM máy − 4 GB**, tối đa 12 GB; swap 4 GB. Đặt trong `C:\Users\<tên>\.wslconfig`.
  - Máy 12 GB → 8 GB (đã chạy thử: 4 pipeline `success`, không OOM, nhưng sát ngưỡng).
  - Máy 16 GB trở lên → 12 GB.
- **CPU:** Spark worker được 2 lõi. Máy 4 lõi là đủ.
- **Đĩa** (đo ngày 06/12): volume dữ liệu 10.2 GB, image 18 GB, nên cần trống tối thiểu 40 GB. Build cache lúc build image có thể phình thêm hơn 20 GB; dọn bằng `docker builder prune`.
- **Máy yếu:** tạm dừng Superset khi chạy pipeline lớn (`docker compose stop superset superset-worker superset-beat`) để có thêm khoảng 0.9 GB.

### 8.4. Vì sao giới hạn RAM như vậy

- **Java** (Trino, Spark, iceberg-rest) chiếm hết heap được cấp, nên phải đặt heap vừa đủ:
  - Trino 1 GB.
  - iceberg-rest 384 MB.
  - Spark master/worker 256 MB cho tiến trình quản lý.
- **RAM của executor và driver Spark** là tham số của DE (`spark-defaults.conf`), Platform không tự giảm.
- **Go** (MinIO) giữ bộ nhớ đệm, nên dùng `GOMEMLIMIT` để nó dọn sớm.

---

## Phần 9 – Chọn image

### 9.1. Sáu tiêu chí
1. **Nguồn gốc rõ ràng:** image chính thức của dự án, hoặc của tổ chức uy tín.
2. **Còn bảo trì:** còn nhận bản vá bảo mật.
3. **Đủ tính năng** cho yêu cầu (TLS, JDBC, S3…).
4. **Bảo mật:** nhỏ gọn (bản `alpine`, `slim`), không chạy root nếu được.
5. **Tương thích DE/DO:** không làm hỏng code của họ. *Tiêu chí này được ưu tiên trước hạn nộp.*
6. **Ghim phiên bản cụ thể**, không dùng `latest`, để máy nào chạy cũng giống nhau.

### 9.2. Bảng quyết định

| Thành phần | Image đang dùng | Lựa chọn khác | Vì sao chọn |
|---|---|---|---|
| Postgres | `postgres:16.16-alpine` | `postgres:17`, Bitnami | Chính thức; bản 16 được cả Airflow 2.9 và Superset 3.1 hỗ trợ; alpine nhỏ |
| Hàng đợi | `valkey/valkey:8.1.9-alpine` | `redis:7` | Redis đổi giấy phép năm 2024; Valkey thuộc Linux Foundation, mã nguồn mở, tương thích 100% |
| Proxy | `nginx:1.28.3-alpine` | Envoy, HAProxy | Chính thức, nhánh ổn định, nhỏ, dễ cấu hình |
| Mail | `axllent/mailpit:v1.34.1` | MailHog | MailHog đã bỏ bảo trì; Mailpit đang phát triển |
| Trino | `trinodb/trino:455` | Bản mới hơn, Presto | Chính thức; đã chạy ổn cùng TLS và phân quyền; nâng cấp để sau hạn nộp |
| Spark | `lakehouse-spark:3.5.5` (tự build từ `apache/spark:3.5.5-...-java17-python3`) | `bitnami/spark` | Bản chính thức của Apache; thêm Python 3.12 (kiểm SHA-256) để khớp phiên bản Python giữa driver và executor |
| Airflow | `lakehouse-airflow:2.9.3` (tự build từ `apache/airflow`) | Bản 2.10, 3.x | Khớp code DAG của DE; jar Iceberg/Oracle đóng sẵn, kiểm SHA-256 |
| Superset | `lakehouse-superset:3.1.0` | 4.x, 5.x | Nâng cấp có thể làm hỏng script cảnh báo của DO |
| MinIO | `bitnamilegacy/minio:2025.4.22` | `minio/minio` (ngừng phát hành), SeaweedFS, Garage, RustFS, fork `pgsty/silo` | Bản cộng đồng đã ngừng; thay thế phải chuyển dữ liệu và làm hỏng `healthcheck_all.py` của DO (gọi `mc` trong container `minio`). Giữ và ghi rủi ro |
| Catalog | `tabulario/iceberg-rest:1.6.0` | `apache/iceberg-rest-fixture`, Polaris, Lakekeeper, Nessie | Bản Apache chỉ là image dùng để kiểm thử và thiếu driver Postgres; các catalog khác phải chuyển dữ liệu catalog |
| Oracle | `gvenzl/oracle-xe:21-slim` | Image chính thức của Oracle (phải đăng nhập, nặng) | Phổ biến nhất cho môi trường thử nghiệm, bản `slim` gọn |

Chi tiết và nguồn tham khảo: [`bo-image-da-chot.md`](bo-image-da-chot.md) và [`van-hanh-platform.md`](van-hanh-platform.md) mục 7.

---

## Phần 10 – Điểm mạnh, điểm yếu và đường lên production

### 10.1. Điểm mạnh
- Đủ checklist 10 mục của đề bài; pipeline chạy hết từ đầu đến cuối, đã kiểm chứng bằng số liệu.
- Chạy được trên máy 12 GB; cài đặt bằng một lệnh `docker compose up -d`.
- Bảo mật nhiều lớp: TLS, mật khẩu, phân quyền 2 tầng, tách mạng.
- Có sao lưu và đã diễn tập khôi phục; có runbook và script nghiệm thu.

### 10.2. Điểm yếu
- Một máy duy nhất, có nhiều điểm lỗi đơn (Phần 5.2).
- Một số image hết bảo trì (Phần 9).
- Catalog và Spark không có xác thực.
- Chưa bảo trì bảng Iceberg; chưa có CI; chưa có hệ thống giám sát (Prometheus/Grafana là công cụ của nhóm khác).

### 10.3. Đường lên production (đề bài trang 12)

| Hạng mục | Lab hiện tại | Production |
|---|---|---|
| Hạ tầng | Docker Compose, 1 máy | Kubernetes/OpenShift, nhiều máy |
| Storage | MinIO 1 node | Object storage phân tán còn được bảo trì |
| Catalog | iceberg-rest không xác thực | Apache Polaris hoặc Lakekeeper (OAuth, phân quyền theo bảng) |
| Truy vấn | Trino 1 node | 1 coordinator + nhiều worker, tự co giãn |
| Xử lý | Spark standalone | Spark trên K8s |
| Điều phối | LocalExecutor | KubernetesExecutor hoặc CeleryExecutor, nhiều scheduler |
| CSDL metadata | 1 Postgres | Postgres HA, sao lưu ra site khác |
| Bảo mật | Mật khẩu trong `.env` | SSO (LDAP/OIDC), KMS, secret manager, mã hoá lúc lưu |
| Giám sát | Healthcheck + script | Prometheus/Grafana, tập trung log |
| Quy trình | Commit tay | CI/CD: build, scan image, test tự động |

---

## Phần 11 – Phương pháp nghiên cứu một công nghệ

Áp dụng cho bất kỳ công nghệ nào, ví dụ "Trino":

| Bước | Làm gì | Ví dụ với Trino |
|---|---|---|
| 1. Đọc khái niệm | Trang "Concepts" hoặc "Overview" của tài liệu chính thức (chưa đọc phần cài đặt) | trino.io/docs → *Overview → Concepts*: coordinator, worker, catalog, connector |
| 2. Tìm trong repo | Nó nằm ở service nào, cấu hình ở file nào | `docker-compose.yml` (service `trino`), `infrastructure/trino/etc/` |
| 3. Chạy và quan sát | Mở giao diện, xem log, xem RAM | `https://localhost:8082/ui`, `docker compose logs trino`, `docker stats trino` |
| 4. Thử thay đổi nhỏ | Đổi một tham số trên môi trường thử, xem tác động | Đổi `query.max-memory` rồi chạy một câu GROUP BY |
| 5. Tự gây lỗi rồi sửa | Làm hỏng có chủ đích, sửa theo runbook | Đăng nhập sai mật khẩu; truy vấn Oracle bằng `superset_service` |
| 6. Ghi lại | Trả lời 7 câu hỏi của Phần 3 bằng lời của mình | Viết vào sổ tay; so lại với Phần 3.8 |

### Lệnh tra cứu nhanh

| Muốn biết | Lệnh |
|---|---|
| Mọi service có khoẻ không | `docker compose ps -a` |
| Kiểm tra toàn bộ hạ tầng | `python infrastructure/scripts/platform_check.py` |
| Một service đang báo gì | `docker compose logs --tail 50 <service>` |
| RAM từng container | `docker stats --no-stream` |
| Cấu hình thật sau khi ghép `.env` | `docker compose config` |
| Chạy thử một pipeline | `docker compose exec airflow-scheduler airflow dags test customers_pipeline` |
| Dừng hoặc bật lại cả hệ thống | `docker compose stop` / `docker compose up -d` (**không** dùng `down -v`) |

---

## Phần 12 – Thuật ngữ

| Thuật ngữ | Nghĩa dễ hiểu |
|---|---|
| ACID | Ghi dữ liệu "được ăn cả, ngã về không": không bao giờ ghi dở dang |
| Bucket | "Thùng" chứa file trên object storage (ở đây là `lakehouse`) |
| Catalog | Cuốn mục lục cho biết bảng nào gồm những file nào |
| Client mode | Chế độ Spark: driver chạy ở máy gửi lệnh (container Airflow) |
| Container | Một chương trình chạy trong "hộp" riêng, tách biệt với máy |
| Coordinator / Worker (Trino) | Người lập kế hoạch truy vấn / người thực hiện |
| DAG | Sơ đồ các bước công việc có thứ tự, không quay vòng (Airflow) |
| Dataset (Airflow) | Tín hiệu "bảng X vừa cập nhật", dùng để kích DAG khác |
| Driver / Executor (Spark) | Bộ não điều khiển job / người làm việc thật |
| Federation | Một câu SQL đọc được nhiều nguồn khác nhau (Iceberg + Oracle) |
| Fernet key | Khoá Airflow dùng để mã hoá mật khẩu lưu trong DB |
| Healthcheck | Lệnh tự kiểm tra định kỳ xem service còn khoẻ không |
| Heap | Vùng RAM chương trình Java được phép dùng |
| ILM | Quy tắc tự dọn bản cũ của file sau một thời gian |
| Image | Bản đóng gói sẵn để tạo container |
| Idempotent | Chạy lại bao nhiêu lần kết quả vẫn như chạy một lần |
| JDBC | Chuẩn kết nối Java tới CSDL (Spark đọc Oracle) |
| Least privilege | Mỗi tài khoản chỉ có đúng quyền cần dùng |
| MERGE | Lệnh "có thì cập nhật, chưa có thì thêm" theo khoá |
| Node | Một máy (hoặc một tiến trình) trong cụm |
| Object storage | Kho lưu file dạng "object" truy cập qua HTTP (S3) |
| OOM | Hết bộ nhớ, chương trình bị hệ điều hành giết |
| Parquet | Định dạng file lưu theo cột, nén tốt, đọc nhanh |
| Partition | Chia bảng theo một cột (ví dụ theo tháng) để đọc ít file hơn |
| S3 | Giao thức lưu trữ của Amazon, thành chuẩn chung (MinIO nói "tiếng" S3) |
| SCD2 | Giữ lịch sử thay đổi: mỗi lần đổi thêm 1 dòng mới, dòng cũ hết hiệu lực |
| Snapshot | "Ảnh chụp" phiên bản bảng tại một thời điểm, quay lại được |
| SPOF | Điểm lỗi đơn: hỏng một chỗ là cả hệ thống dừng |
| TLS / HTTPS | Mã hoá đường truyền, chống nghe lén |
| Volume | Ổ lưu dữ liệu bền vững gắn vào container |
| Watermark | Mốc "đã nạp tới đâu", lần sau chỉ nạp phần mới hơn |

<!-- HẾT `docs/platform/kien-thuc-data-platform.md` -->

---

<a id="tl-22"></a>

# [22] `docs/platform/nghiem-thu/01-hien-trang-va-baseline.md`

_Sửa lần cuối: ngntrongnam24 2026-12-08_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Nghiệm thu 12/2026 — Phần 1: Hiện trạng và baseline

> Người thực hiện: Data Platform. Thời điểm đo: **08/12/2026, 08:09–08:30 (giờ VN)**.
> Mọi bằng chứng đã che mật khẩu/khoá; không đọc hay in nội dung `.env`, `.auth/`, `backups/env/`.

## 1. Bối cảnh đo

| Mục | Giá trị | Nguồn bằng chứng |
|---|---|---|
| Commit | `383d07f` (nhánh `ngntrongnam`) | `git log -1` |
| Git status | sạch, trừ `docs/platform/bao-cao-mentor/` chưa track (của người dùng, giữ nguyên) | `git status --short` |
| Docker | Engine 29.7.2 (API 1.55), Docker Desktop, context `desktop-linux` | `docker version` |
| Compose | v5.4.0 | `docker compose version` |
| Máy | 1 máy Windows 11, 20 GB RAM, 8 CPU; WSL2 giới hạn 8 GB + 4 GB swap (`.wslconfig`, cố ý giả lập máy 12 GB) | `Win32_OperatingSystem`, `.wslconfig` |
| RAM Docker thấy | 7,8 GB | `docker info` |
| Đĩa C trống | ~34 GB | `Get-PSDrive C` |

## 2. Phát hiện lớn: stack chính không chạy dưới tên `lakehouse`

| Tài liệu nói | Thực tế | Bằng chứng | Tác động |
|---|---|---|---|
| Project `lakehouse` (`.env.example`, `dung-may-moi.md`) | `.env` đặt `COMPOSE_PROJECT_NAME=projectde_clone_20261127`; volume dữ liệu là `projectde_clone_20261127_*` (tạo 27/11) | `grep COMPOSE_PROJECT_NAME .env`, `docker volume inspect` | Ai làm theo tài liệu (`-p lakehouse` hoặc `.env` mới) sẽ dựng một stack **rỗng** thay vì stack có dữ liệu |
| "19 service: 15 healthy, 4 exited (0)" | Lúc bắt đầu (08:05) **không có container nào** của stack chính; chỉ còn volume. Docker Desktop đang tắt | `docker compose ps -a` rỗng, `docker compose ls -a` | Stack đã bị `down` (không `-v`) trước đó. Dữ liệu còn nguyên |
| — | Còn 2 project cũ đã dừng: `lakehouse_clean_20261203` (13 container, 5 volume ~3,1 GB), `project-de-warehouse-test` (4 container, 2 volume) | `docker ps -a`, `docker system df -v` | Chiếm đĩa; tên container khác nên **không** xung đột. Theo quyết định của người dùng: giữ nguyên |

Sau khi người dùng duyệt, stack chính được tạo lại container bằng `docker compose up -d` lúc 08:09 (1 phút 42 giây; Compose build lại 3 image do `pull_policy: build`, dùng cache). Kết quả lúc 08:13: **19/19 đúng trạng thái — 15 healthy + 4 `Exited (0)`** (`airflow-init`, `airflow-log-cleanup`, `minio-init`, `superset-init`). Giả thuyết "15 healthy / 4 exited" **đúng sau khi bật lại**, nhưng không đúng ở thời điểm bắt đầu.

## 3. Thành phần đang chạy (stack chính, sau khi bật lại)

| Service | Image (ID rút gọn) | Cổng host | Mạng | RAM giới hạn | RAM lúc nghỉ |
|---|---|---|---|---|---|
| oracle-db | gvenzl/oracle-xe:21-slim (ecdf4302ac3d) | 127.0.0.1:1521 | lakehouse_net | 2,5 GiB | 1,63 GiB |
| minio | bitnamilegacy/minio:2025.4.22-debian-12-r2 (50cec18ac418) | 9000, 9001 | lakehouse_net | 1 GiB | 380 MiB |
| postgres | postgres:16.16-alpine (f2f98726820d) | 5432 | lakehouse + bi | 1 GiB | 77 MiB |
| pg-backup | postgres:16.16-alpine | — | lakehouse_net | 256 MiB | 1 MiB |
| iceberg-rest | tabulario/iceberg-rest:1.6.0 (3b7d31bdfec6) | — (8181 không publish) | lakehouse_net | 640 MiB | 178 MiB |
| spark-master | lakehouse-spark:3.5.5 (04f9da44682f) | 8080 | lakehouse_net | 512 MiB | 205 MiB |
| spark-worker | lakehouse-spark:3.5.5 | 8081 | lakehouse_net | 3,5 GiB | 476 MiB |
| trino | trinodb/trino:455 (cb08dfd4bd58) | 8082→8443 (HTTPS) | lakehouse + bi | 1,5 GiB | 885 MiB |
| airflow-webserver | lakehouse-airflow:2.9.3 (7ddfe097617d) | 8083 | lakehouse_net | 1,5 GiB | 522 MiB |
| airflow-scheduler | lakehouse-airflow:2.9.3 | — | lakehouse_net | 3 GiB | 1,31 GiB |
| superset | lakehouse-superset:3.1.0 (66098299b420) | 8088 | bi_net | 1,5 GiB | 141 MiB |
| superset-worker / beat | lakehouse-superset:3.1.0 | — | bi_net | 1 GiB / 512 MiB | 326 / 130 MiB |
| redis (Valkey) | valkey/valkey:8.1.9-alpine | — | bi_net | 256 MiB | 17 MiB |
| mailpit | axllent/mailpit:v1.34.1 | 8025, 1025 | lakehouse + bi | 128 MiB | 28 MiB |
| 4 service chạy 1 lần | minio-init, airflow-init, airflow-log-cleanup (network none), superset-init | — | — | — | — |

- Không container nào bị `OOMKilled`, `RestartCount = 0`.
- Mọi cổng chỉ publish trên `127.0.0.1`.
- Mọi service chạy dài đều có healthcheck (Trino và Mailpit dùng healthcheck có sẵn trong image).
- Volume: `oracle_data` 3,35 GB, `minio_data` 3,54 GB, `postgres_data` 118 MB, `airflow_ivy` 161 MB, `superset_home` 45 kB.
- **Giả thuyết "Trino ~1,35/1,50 GiB":** lúc nghỉ đo được 885 MiB / 1,5 GiB. Con số 1,35 GiB không có trong tài liệu nào của repo; tài liệu gần nhất ghi "~1,20 GiB" (`backups/reports/…-2026-12-07.md:58`). Mức RAM khi có tải đo ở Phần 3.

## 4. Dữ liệu và catalog

| Kiểm tra | Kết quả | Cách đo |
|---|---|---|
| Namespace Iceberg | audit, bronze, silver, gold, quarantine, legacy_20261206, legacy_20261206b | Iceberg REST `/v1/namespaces`, Trino `SHOW SCHEMAS` |
| Số bảng | audit 2, bronze 5, silver 5, gold 6, quarantine 1, legacy 21 + 14 | `information_schema.tables` |
| `gold.fact_sales` | **1.000.000** (oracle 522.092 / csv 477.908) — **khớp giả thuyết** | `SELECT count(*)` qua Trino HTTPS |
| Các dim gold | dim_customers 1.009.846, dim_products 34.285, dim_stores 599, dim_date 7.305 | như trên |
| bronze.sales / silver.sales / quarantine | 1.000.000 / 1.000.000 / 0 | như trên |
| Bucket MinIO | `lakehouse` (versioning **bật**, ILM `expire-noncurrent-7d`, 1,2 GiB / 5.926 object) và `warehouse` (bucket cũ) | `mc version info`, `mc ilm rule ls`, `mc du` |
| Spark | 1 worker ALIVE, 2 core / 2048 MB | `spark-master:8080/json/` |

## 5. Bảo mật đường đọc

| Kiểm tra | Kết quả |
|---|---|
| Gọi như `daily_report` (HTTP 8080, `X-Trino-User: airflow`) | **HTTP 403 "Authentication over HTTP is not enabled"** — khớp giả thuyết `daily_report` 403 |
| HTTPS 8443 + đúng CA | HTTP 200 |
| HTTPS 8443 không có CA | curl lỗi 60 (không xác minh được chứng chỉ) — đúng kỳ vọng |
| `airflow_service` đọc catalog `oracle` | `Access Denied: Cannot access catalog oracle` — đúng |
| `superset_service` qua SQL Lab đọc `oracle` | bị chặn — đúng |
| Chứng chỉ server Trino | CN=localhost, SAN localhost + trino, hết hạn **02/12/2027** (còn 359 ngày) |
| CA "Project DE Trino Lab CA" | hết hạn **03/12/2027** (còn 360 ngày) |

## 6. Lịch chạy trên stack chính (trạng thái thực, không sửa)

| DAG | Lịch | Trạng thái | Lần chạy gần nhất |
|---|---|---|---|
| `customers_pipeline` | @daily | **đang bật** | `scheduled__2026-12-07` tự chạy khi bật lại stack 08/12 |
| `full_pipeline_DAG` | @daily | **đang bật** | manual 07/12 03:58 UTC — success |
| `products_pipeline`, `stores_pipeline` | @daily | tạm dừng | manual 06/12 — success |
| `sales_pipeline` | Dataset (3 master) | tạm dừng | manual 06/12 — success |
| `daily_report` | Dataset `lakehouse://gold` | tạm dừng | 4 lần manual 05–06/12 success (trước khi nhánh bị reset làm mất bản sửa HTTPS `513257f`) |
| `bronze_ingestion_test`, `silver_transformation_test`, `gold_serving_test` (mount từ `tests/dataops_task1/dags`) | @daily / Dataset | tạm dừng | — |
| `alert_smoke_test` | không lịch | tạm dừng | — |

Hệ quả: `full_pipeline_DAG` và `customers_pipeline` cùng chạy @daily trên **cùng bảng customers**. Đề xuất lịch chốt ở Phần 2.

## 7. Sao lưu

- Bản tự động mới nhất: `20261208T010941Z` (pg-backup sao lưu ngay khi khởi động lại lúc 08:09), trước đó `20261207T081649Z`. Có 2 bản trong 36 giờ.
- Database được dump: airflow, airflow_lakehouse_stage, iceberg_catalog, iceberg_catalog_lakehouse, reload_20261206_024549, superset + globals.
- **MinIO và Oracle không được sao lưu** (chỉ có versioning 7 ngày trên bucket).

## 8. Kết quả bộ kiểm tra mới (chỉ đọc) trên stack chính

`python infrastructure/scripts/platform_check.py` lúc 08:25 → **12/12 PASS, mã thoát 0** (32 giây). Bản cũ không được chạy trên stack chính vì nó có câu `CREATE TABLE`.

## 9. Lệch giữa repo, runtime và tài liệu

| # | Lệch | Thực tế | Nguồn | Tác động |
|---|---|---|---|---|
| L1 | Tên project | `projectde_clone_20261127`, không phải `lakehouse` | §2 | Dựng nhầm stack rỗng |
| L2 | `daily_report` "đã sửa P0-1" (review) | Code hiện tại vẫn gọi `http://trino:8080` → 403 | `daily_report_dag.py:25`, §5 | Báo cáo hằng ngày không chạy được |
| L3 | `iceberg_maintenance` "đã làm P0-3" (review) | Không có DAG/job nào | `ls infrastructure/airflow/dags`, `src/` | Snapshot/file nhỏ tích tụ |
| L4 | RAM giới hạn ở `bo-image-da-chot.md` §6 | minio 1g, iceberg-rest 640m, spark-master 512m, trino 1536m | `docker inspect` | Tài liệu sai số |
| L5 | Số dòng fact_sales trong tài liệu: 547.661 / 550k / 10,5 tr | 1.000.000 | §4 | Tài liệu cũ |
| L6 | `huong-dan-chay-ha-tang.md`: REST `localhost:8181`, Trino HTTP, `down -v` | 8181 không publish; Trino chỉ HTTPS | compose | Làm theo sẽ lỗi / mất dữ liệu |
| L7 | Dấu vết `trino-proxy` | Đã gỡ 07/12 | `van-hanh-platform.md:82`, `bao-cao-tai-khoan-phan-quyen.md:14` | Gây hiểu lầm |
| L8 | Repo không tự dựng lại được nguồn Oracle | `infrastructure/oracle/init/` trống; `data/*` bị `.gitignore` | `.gitignore` | Dựng mới từ commit thì Oracle rỗng, không có CSV |
| L9 | Image tự build không tái lập byte-by-byte | `pull_policy: build` build lại mỗi lần `up`; Dockerfile có `apt-get update` không ghim | compose, Dockerfile | Image ID đổi giữa các lần dựng |
| L10 | `platform_check.py` bản cũ ghi "CHỈ ĐỌC" | có `CREATE TABLE`, không timeout | bản cũ dòng 113, 35 | Đã viết lại (Phần 2) |

<!-- HẾT `docs/platform/nghiem-thu/01-hien-trang-va-baseline.md` -->

---

<a id="tl-23"></a>

# [23] `docs/platform/nghiem-thu/bao-cao-nghiem-thu-2026-12.md`

_Sửa lần cuối: ngntrongnam24 2026-12-08_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Báo cáo nghiệm thu hạ tầng Data Platform — 12/2026

- **Ngày kiểm:** 08/12/2026
- **Người kiểm:** vai trò Data Platform (nhóm 5)
- **Nhánh:** `ngntrongnam`, commit cuối `3411ff7` (chỉ commit cục bộ, chưa push)

## 1. Tiêu chí

1. **0 lỗi.**
2. **0 dòng WARN/ERROR chưa giải thích.**

Cả hai được kiểm bằng máy:
- [`quet_log.py`](../../../infrastructure/scripts/quet_log.py) đọc log mọi service, alert log Oracle và log task Airflow, rồi so với danh sách [`canh_bao_chap_nhan.txt`](../../../infrastructure/scripts/canh_bao_chap_nhan.txt). Mỗi mục trong danh sách được giải thích ở [`canh-bao-duoc-chap-nhan.md`](canh-bao-duoc-chap-nhan.md).
- Không hạ mức log, không nới healthcheck.
- Việc của nhóm khác được ghi **KHÔNG ĐẠT** cho tới khi nhóm đó sửa xong.

Ký hiệu: **ĐẠT** · **KHÔNG ĐẠT** · **CHƯA KIỂM**.

## 2. Môi trường

| Thành phần | Giá trị |
|---|---|
| Máy | Windows 11, RAM 19,9 GB, 8 CPU logic |
| WSL2 | `memory=12GB` (`.wslconfig`, nâng từ 8 GB trong đợt này) |
| Docker | Engine 29.7.2, Compose 5.4.0 (Docker Desktop) |
| Stack thử | Project `lakehouse_test`: worktree riêng, volume, cổng (+10000), container `t-*`, mật khẩu ngẫu nhiên riêng. Đã gỡ sau khi kiểm. |
| Stack chính | Project `projectde_clone_20261127`, giữ nguyên volume. Bật lại bằng `docker compose up -d --build` với cấu hình mới. |

## 3. Kết quả tổng hợp

| # | Hạng mục | Kết quả | Bằng chứng (tóm tắt) |
|---|---|---|---|
| 1 | Dựng mới từ đầu (stack thử, commit `1e50c4d`) | **ĐẠT** | `bat` 141 s; cả 19 service ổn định sau 216 s (15 healthy, 4 job chạy một lần thoát 0) |
| 2 | Quét log khung khởi động (dựng mới) | **ĐẠT** | 0 dòng lạ; 36 sự kiện đã giải thích (Oracle lần đầu của volume, Postgres initdb, Trino khởi động…) |
| 3 | `platform_check` trước pipeline | **ĐẠT** | 10/13, đúng kỳ vọng: 3 mục gold chưa có dữ liệu |
| 4 | Pipeline lần đầu (`full_pipeline_DAG`) | **ĐẠT** | `success`, 08:38:49 → 09:06:32 UTC (27,7 phút) |
| 5 | Đối soát dữ liệu với kỳ vọng | **KHÔNG ĐẠT** (chờ DataOps) | 39/42 khớp. 3 mục lệch đều do thiếu `gold.dim_customers` (`gold_dag.py` không build bảng này) — bàn giao DataOps mục 1 |
| 6 | Chạy lại cùng dữ liệu (idempotent) | **ĐẠT** | 8/8 task bronze Skipped; **0 snapshot mới** ở mọi bảng bronze/silver/quarantine/gold; số dòng không đổi |
| 7 | Nạp tăng dần đợt 2 (`--dot2`) | **ĐẠT** | Stack thử lần 1 (cùng code dữ liệu): bronze/silver/quarantine sales đúng kỳ vọng (3203/3200/3; 2152/2150/2), tổng quantity khớp. 3 mục `dim_customers` vẫn lệch như #5 |
| 8 | Quét log khung pipeline | **KHÔNG ĐẠT** (chờ DataOps) | Còn `DO-01`: 16 cảnh báo `IngestOperator.execute cannot be called outside TaskInstance!` (bàn giao DataOps mục 2). Lần chạy này lộ thêm 2 cảnh báo Superset, đã sửa ở `afaa2d0` (xem §4) |
| 9 | Dừng / khởi động lại toàn stack | **ĐẠT** | Dừng 10 s: 14 container exit 0, 5 exit 143 (JVM/Oracle nhận SIGTERM), **không còn exit 137**; Oracle `ORACLE instance shut down`; ổn định lại sau 177 s; quét log khung dừng+khởi động: 0 dòng lạ |
| 10 | Diễn tập khôi phục catalog thật (stack thử) | **ĐẠT** | Xoá dòng catalog `gold.dim_stores` → Trino `TABLE_NOT_FOUND` → `pg_restore --clean` bản 08:16:35 → 36 dòng trở lại, `fact_sales` 5350 không đổi; tổng thời gian 113 s |
| 11 | Tiêm lỗi (`platform_check_ephemeral.py`) | **6/8 ĐẠT**; 2 **KHÔNG ĐẠT** (chờ DataOps) | Mọi lỗi tiêm vào đều bị phát hiện. 2 phép "PASS lại sau khôi phục" (mục 0 và B2) không đạt chỉ vì mục 5 vốn đã FAIL do `dim_customers`; chạy lại sau đó cho thấy Trino đọc đủ 4 bảng còn lại |
| 12 | Stack chính sau khi áp cấu hình mới | **ĐẠT** | `platform_check` **13/13**; quét log từ 09:49:38Z tới 09:54Z: **0 dòng lạ, 0 bàn giao** |
| 13 | RAM khi chạy pipeline (WSL 12 GB) | **ĐẠT** | Đỉnh tổng các container 8,72 GiB. Scheduler (Spark driver) 2,14 / Oracle 1,96 / spark-worker 1,71 GiB; không OOMKilled |
| 14 | Dựng mới hoàn toàn lần nữa từ commit cuối `3411ff7` | **CHƯA KIỂM** | Các bản sửa sau `1e50c4d` được kiểm bằng cách tạo lại container trên chính stack thử đó (xem §4); chưa có thêm một lần `tat` → `chuan-bi` → `bat` |
| 15 | Chạy lại pipeline trên dữ liệu thật của stack chính | **CHƯA KIỂM** | Cần duyệt riêng (dữ liệu production); không tự chạy |

## 4. Đã sửa tại nguồn trong đợt này

Chi tiết từng mục, kèm cách rollback, nằm trong comment của file sửa và mục "Đã sửa tại nguồn" ở `canh-bao-duoc-chap-nhan.md`.

| Commit | Vấn đề | Cách sửa | Kiểm |
|---|---|---|---|
| `666450c` | CA Trino không đọc được từ container khác | `chmod 755 public` | Stack thử |
| `fba2f28` | Webserver kẹt vì file pid cũ; gunicorn SIGTERM theo chu kỳ; `fork()` DeprecationWarning; Spark `Truncated`; minio-init in lỗi các lần thử đầu (và lộ mật khẩu root trong log lỗi); superset-init `User already exists`; flask_limiter in-memory; Mailpit thiếu allowed-hosts | Xem commit | Dựng mới |
| `ea53ff2`, `bd59125` | Trino JVM agent; mount thừa của DataOps; Postgres `FATAL shutting down` khi init; `duplicate key` dataset khi dựng mới | `EnableDynamicAgentLoading`; healthcheck TCP; phân tích DAG tuần tự | Dựng mới |
| `7f55a8d`, `d9fbcbf` | Oracle: `ORA-00800 Set Priority Failed`, `ORA-00600 OSDEP_INTERNAL`, library mismatch, shared server | Image dẫn xuất trả `oradism` về setuid root chuẩn + `SYS_NICE`; script `startdb` | Tạo lại container, alert log |
| `413a187` | Airflow `smtp_user not found` + `RemovedInAirflow3Warning` mỗi lần gửi mail callback | Connection `smtp_default` → Mailpit (`smtp-auth-accept-any`) | 0 cảnh báo, Mailpit nhận mail; Superset gửi không xác thực vẫn được |
| `1e50c4d` | Scheduler `Exception when executing Executor.end` + `BrokenPipeError` mỗi lần dừng | `dumb-init --single-child` | 2 lần dừng sạch |
| `afaa2d0` | Superset `No module named 'google'` khi liệt kê driver | `google-auth==2.45.0` (bản mới nhất chưa in `FutureWarning` Python 3.9) + chặn loại kết nối gsheets | Không còn dialect lỗi; gsheets không có trong danh sách người dùng thấy, trino vẫn có |
| `174c2ef` | **Docker Desktop chỉ chờ ~3 s rồi SIGKILL**: Oracle bị kill giữa `shutdown immediate`; scheduler/webserver/Superset/Celery/pg-backup exit 137; gunicorn `Worker was sent SIGTERM!` | `stop_grace_period`; webserver single-child; `exec gunicorn`; `trap` trong `pg_backup.sh` | #9 ở bảng trên |
| `3411ff7` | `platform_check` mục 13 báo `ORA-12154` giả khi mật khẩu Oracle có `@` | Đặt mật khẩu trong ngoặc kép | Stack chính 13/13 |

## 5. Cảnh báo được chấp nhận đã gặp

Danh sách đầy đủ: `canh-bao-duoc-chap-nhan.md`. Có hai mục cần nêu rõ:

- **ORA-19 (VKTM forward time drift), gặp 1 lần** trên stack thử lần 1, lúc 07:14:31 UTC trong khi chạy silver.
  - Diễn biến: đồng hồ Oracle nhảy 6,9 s vì cả VM WSL bị Windows tạm dừng.
  - Không phải do thiếu tài nguyên trong container: trong WSL gần như không swap, và RAM container chỉ 7,7–8,1/12 GiB.
  - Lúc đó máy chỉ còn khoảng 2,8 GB RAM trống, Chrome dùng 3,5 GB.
  - Cấu hình repo không sửa được. Khi chạy pipeline nên đóng bớt ứng dụng. Trên stack dựng mới lần 2 không gặp lại.
  - **Ngày 08/12, 15:32 UTC, gặp dạng "VKTM detected a time stall"** khi kiểm bản DataOps. Trace `XE_vktm_*.trc` ghi đồng hồ đứng 1 s, rồi `Time jumped forward by 1708856 usec`. Cùng hiện tượng VM khựng, nên quy tắc ORA-19 được mở rộng cho cả dạng này.
- **SS-02 (Superset `LocalProxy is not mapped`)**: lỗi của Superset 3.1 khi có request chưa đăng nhập. Đã tái hiện bằng `curl`. Không sửa, vì sửa sẽ làm mất bản ghi audit của các lượt truy cập ẩn danh.

## 6. Việc còn mở (không thuộc Data Platform)

| Nhóm | Việc | Ảnh hưởng tới nghiệm thu | Tài liệu |
|---|---|---|---|
| DataOps | `gold_dag.py` không build `gold.dim_customers`. Bản sửa `9ce0ce8` xếp `dim_customers` **trước** `fact_sales`: stack dựng mới fail, đối soát còn 35/42 | #5, #7, #11 KHÔNG ĐẠT trên dữ liệu thử | `ban-giao/dataops-2026-12-09.md` mục 2 |
| DataOps | `9ce0ce8`: `customers_pipeline` gọi `gold_task("customers")` không tồn tại, nên `sales_pipeline` không bao giờ được Dataset kích hoạt | Chưa vào nhánh; sẽ chặn pipeline từng bảng | `ban-giao/dataops-2026-12-09.md` mục 1 |
| DataOps | Cảnh báo `IngestOperator.execute cannot be called outside TaskInstance!` ở mọi task bronze; `9ce0ce8` chưa sửa (kiểm 08/12: 28 lần) | #8 KHÔNG ĐẠT | `ban-giao/dataops-2026-12-09.md` mục 3 (có hướng sửa đã kiểm) |
| DataOps | `monitoring/superset_setup.py` dùng tài khoản chủ DB Airflow cho Superset; `collect_docker.py` sai tên project | Không (rủi ro bảo mật) | `ban-giao/dataops-2026-12-09.md` mục 6, 7 |
| DataOps | (ưu tiên thấp) silver/gold vẫn khởi động job Spark khi không có dữ liệu mới; không ghi dữ liệu thừa | Không | như trên, mục 3 |
| DE | `sales.depends_on: []`, các file test bị xoá khi merge | Không | `ban-giao/de-2026-12-08.md` |

**Ghi nhận merge `f161199`** (08/12): merge `origin/testpipeline` nhận `monitoring/` nhưng **giữ DAG cũ**. Vì vậy các thay đổi DAG của DataOps (`9ce0ce8`) chưa có trong nhánh. Platform đã chạy thật bản `9ce0ce8` trên stack thử; kết quả ở bàn giao bản 2.

### Dữ liệu nguồn: phương án C (nhóm chốt 08/12/2026)

- Dữ liệu Oracle thật **chỉ nằm trên máy DE**. CSV trong `data/` bị gitignore. Demo với số liệu thật chạy trên máy DE.
- Máy khác dựng mới sẽ có Oracle trống. Khi đó `platform_check` mục 13 FAIL là đúng kỳ vọng. Để chạy pipeline, dùng stack thử với bộ dữ liệu thử (`sinh_du_lieu_thu.py`, `doi_soat_du_lieu_thu.py`). Xem `docs/dung-may-moi.md` bước 7 và 9.
- **Rủi ro chỉ có một máy:** Oracle **không** nằm trong `pg-backup`. Nếu máy DE hỏng hoặc mất volume, dữ liệu nguồn mất.
  - Platform đã viết runbook sao lưu bằng Data Pump (`expdp` schema `LAKEHOUSE`) trong `docs/platform/van-hanh-platform.md` §5.
  - Runbook đã diễn tập trên stack thử 08/12: 4 bảng, 3.425 dòng; xuất mất 91 s; nhập vào schema tạm khớp số dòng.
  - **DE tự chạy runbook trên máy mình** trước buổi demo.
- File dump chứa dữ liệu cá nhân. Nó nằm trong `backups/` (đã gitignore) và không được chia sẻ ra ngoài.

Sau khi DataOps sửa, cách kiểm lại:
1. Chạy `stack_thu.ps1 chuan-bi` rồi `bat`, sau đó trigger `full_pipeline_DAG`.
2. Kỳ vọng `doi_soat_du_lieu_thu.py` khớp 42/42 và `quet_log.py` ĐẠT ở khung pipeline.

## 7. Rollback

- Mỗi thay đổi có comment `Rollback:` ngay tại chỗ sửa.
- Rollback cả đợt: `git revert 666450c^..3411ff7` rồi `docker compose up -d --build`. Volume không bị ảnh hưởng.
- Riêng Oracle: chạy hai lệnh `ALTER SYSTEM` ghi trong `infrastructure/oracle/startdb/01-cau-hinh-container.sql`, rồi khởi động lại.
- WSL: đặt lại `memory=8GB` trong `.wslconfig`, rồi `wsl --shutdown`.

## 8. Bảo mật bằng chứng

- Báo cáo và log trích dẫn không chứa mật khẩu, token, chuỗi kết nối đầy đủ hay nội dung `.env`.
- Mục 13 chỉ ghi đặc điểm của mật khẩu Oracle (có ký tự `@`), không ghi giá trị.
- Login/password của `AIRFLOW_CONN_SMTP_DEFAULT` trong compose không phải bí mật, vì Mailpit nhận mọi tài khoản. Điều này được ghi rõ trong comment.

<!-- HẾT `docs/platform/nghiem-thu/bao-cao-nghiem-thu-2026-12.md` -->

---

<a id="tl-24"></a>

# [24] `docs/platform/nghiem-thu/canh-bao-duoc-chap-nhan.md`

_Sửa lần cuối: Trang 2026-12-09_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Cảnh báo được chấp nhận

Tiêu chí nghiệm thu: **0 lỗi và 0 cảnh báo chưa giải thích.**
Một số cảnh báo do chính phần mềm bên thứ ba in ra, chỉ tắt được bằng cách hạ mức log. Brief nghiệm thu cấm hạ mức log, vì làm vậy sẽ che luôn cảnh báo thật. Những cảnh báo đó được liệt kê ở đây: mỗi mục có nguyên nhân, tác động, lý do không sửa và bằng chứng.

Kiểm bằng máy, không kiểm bằng mắt:

```powershell
python infrastructure/scripts/quet_log.py --since 2026-12-08T03:00:00Z                           # stack chính
python infrastructure/scripts/quet_log.py --project lakehouse_test --since 2026-12-08T03:00:00Z  # stack thử
```

Script đọc log của mọi service, **alert log của Oracle** (`alert_XE.log` trong container; `docker logs` chỉ có phần đuôi của file này) và log task Airflow, trong khung `--since`/`--until`. Nó so từng sự kiện có chữ WARN/ERROR/Exception/Traceback/`ORA-xxxxx` với [`canh_bao_chap_nhan.txt`](../../../infrastructure/scripts/canh_bao_chap_nhan.txt), rồi trả mã thoát 0 khi đạt, 1 khi không đạt. File `.txt` đó là nguồn duy nhất; bảng dưới đây giải thích từng mã trong file.

**Quy tắc:** chỉ thêm một mục khi đã tìm ra nguyên nhân gốc **và** đã thử sửa tại nguồn. Mục loại `ban-giao` (việc của nhóm khác) vẫn bị tính là KHÔNG ĐẠT cho tới khi nhóm đó sửa xong.

## Danh sách

| Mã | Service | Cảnh báo | Nguyên nhân | Tác động | Vì sao không sửa tại nguồn |
|---|---|---|---|---|---|
| TRINO-01 | trino | `WARNING: Using incubator modules: jdk.incubator.vector` | Trino 455 bắt buộc nạp module Vector API (đang ở dạng incubator) cho các phép tính nhanh. JVM in dòng này mỗi lần khởi động. | Không có | Bỏ module này thì Trino không chạy. Dòng này do JVM in ra, không có cờ nào để tắt. |
| TRINO-02 | trino | `WARNING: Unable to attach Serviceability Agent` | Thư viện JOL (Trino dùng để ước lượng bộ nhớ của object) thử gắn Serviceability Agent. Việc này cần quyền ptrace, mà container không có. | JOL tự chuyển sang cách ước lượng khác. Trino vẫn tính bộ nhớ truy vấn bình thường. | Muốn tắt phải cấp quyền `SYS_PTRACE` cho container, tức là nới quyền bảo mật chỉ để bớt một dòng log. Không đáng. |
| TRINO-03 | trino | `RemoteNodeMemory / RemoteNodeState ... has not returned in ...s`, **chỉ khi xuất hiện trước `SERVER STARTED`** | Lúc khởi động, coordinator hỏi trạng thái của chính nó trước khi HTTP server sẵn sàng. Con số giây vô nghĩa (ví dụ 18754s trên một container vừa tạo) vì giá trị lần cập nhật trước chưa được khởi tạo. | Không có. Hết ngay khi `SERVER STARTED`. | Thứ tự khởi động nằm trong code Trino. Script chỉ chấp nhận dòng này khi `SERVER STARTED` xuất hiện trong 1500 dòng ngay sau nó. **Nếu nó xuất hiện khi Trino đã chạy thì vẫn bị tính là lạ**, vì đó là dấu hiệu Trino bị treo (GC dài, swap). |
| SPARK-01 | spark-master, spark-worker, task Airflow | `NativeCodeLoader: Unable to load native-hadoop library` | Image không có thư viện native `libhadoop.so`. Hadoop tự dùng bản Java thay thế. | Không có. Dự án đọc/ghi S3 qua `S3FileIO` của Iceberg, không dùng nén native của Hadoop. | Muốn hết phải build Hadoop native cho đúng nền tảng và đưa vào cả image Spark lẫn image Airflow. Không đem lại lợi ích gì. |
| SPARK-02 | spark-master | `Got status update for unknown executor app-X/0`, **chỉ khi ngay trước đó có `Removing app app-X` của đúng app đó** | App kết thúc bình thường (`spark.stop()`): master xoá app trước, sau đó worker mới báo executor đã dừng. Lúc đó master không còn biết app này nên in WARN (`Master.scala`, nhánh xử lý `ExecutorStateChanged` khi không tìm thấy executor). | Không có. Mỗi app một dòng. | Thứ tự này nằm trong giao thức của Spark standalone. Script kiểm đúng mã app, nên trường hợp executor mất liên lạc thật vẫn bị bắt. |
| SPARK-03 | spark-master, spark-worker | `ERROR Worker: RECEIVED SIGNAL TERM` (hoặc `Master`) | Mỗi lần dừng container có chủ đích (`docker compose stop`, phép thử B1 của `platform_check_ephemeral.py`), Docker gửi SIGTERM. Spark ghi việc nhận tín hiệu ở mức ERROR, cố định trong `org.apache.spark.util.SignalUtils`. | Không có. Đây là tắt bình thường. | Mức log nằm cứng trong mã Spark. Nếu worker chết bất thường (OOM, SIGKILL) thì không in dòng này; khi đó `platform_check` mục 1 và mục 4 FAIL. |
| ICE-01 | iceberg-rest | `ERROR ... Error processing REST request`, kèm `ErrorResponse(code=404, type=NoSuchViewException ...)` | Trino và Spark hỏi "có view tên X không" trước khi đọc bảng X. REST catalog 1.6 ghi mọi phản hồi 404 ở mức ERROR, kèm stack trace. | Không có. Phản hồi 404 là câu trả lời đúng ("không phải view"). | Mức log nằm trong code servlet của image `tabulario/iceberg-rest`. Luật chỉ khớp đúng lỗi 404 `NoSuchViewException`; mọi ERROR khác của iceberg-rest vẫn bị tính. |
| ICE-02 | iceberg-rest | `ERROR ... Error processing REST request`, kèm `ErrorResponse(code=404, type=NoSuchNamespaceException` hoặc `NoSuchTableException` | Client hỏi "namespace/bảng đã có chưa": job Spark trước khi `CREATE ... IF NOT EXISTS` ở lần chạy đầu, Trino khi tra bảng. REST catalog 1.6 ghi mọi 404 ở mức ERROR. Ví dụ lần chạy đầu 08/12: 404 cho `audit.etl_run_log`, `bronze.customers`… rồi bảng được tạo ngay sau đó. | Không có. 404 là câu trả lời đúng "chưa có". | Mức log nằm trong code servlet của image. Khi **thiếu bảng thật**, lỗi lộ ra ở phía client, và phía client vẫn bị quét: task Airflow lỗi (log task), Superset/Trino báo `TABLE_NOT_FOUND` (log superset), `platform_check.py` mục 5 FAIL. Ví dụ `gold.dim_customers` bị bắt theo đường này. |
| PG-01 | postgres | `WARNING: no usable system locales were found` | Image `postgres:16-alpine` (musl libc) không có locale hệ thống. | Sắp xếp chuỗi theo kiểu C/byte. Catalog Iceberg, Airflow và Superset không phụ thuộc vào locale. | Muốn hết phải đổi sang image Debian, nặng hơn khoảng 300 MB, và phải dựng lại dữ liệu Postgres. |
| PG-02 | postgres | `initdb: warning: enabling "trust" authentication for local connections` | Khi khởi tạo lần đầu, image chính thức cho kết nối **từ bên trong container** (Unix socket và loopback 127.0.0.1 của chính container) khỏi cần mật khẩu, để chạy các script init. | Chỉ ai đã vào được trong container mới dùng được. Mọi kết nối qua mạng, kể cả từ máy host qua cổng publish, đều rơi vào dòng `host all all all scram-sha-256` nên vẫn bắt buộc mật khẩu (đã kiểm `pg_hba.conf` ngày 08/12/2026). | Đổi sang `--auth-local=scram-sha-256` thì các script init trong `infrastructure/postgres/init` phải tự truyền mật khẩu, và cần thử lại toàn bộ luồng dựng mới. Ghi lại như một đề xuất cải tiến. Chỉ xuất hiện khi dựng mới. |
| PG-03 | postgres | `ERROR: relation "log"/"connection"/"ab_user"/"ab_register_user" does not exist` (chỉ 4 bảng này) | Khi dựng mới, `airflow db migrate` (trong `airflow-init`) truy vấn các bảng này **trước khi** tạo chúng. Cụ thể: `action_cli` ghi sự kiện `cli_migratedb` vào bảng `log` (`airflow/utils/cli.py`), còn `_check_migration_errors` gọi `check_conn_id_duplicates` và `check_username_duplicates` (`airflow/utils/db.py` dòng 976–1010, 1481–1488). Airflow tự bắt lỗi rồi tiếp tục migrate, nhưng Postgres vẫn ghi lại câu lệnh lỗi. Đã kiểm: cả 4 lỗi cùng một kết nối (cùng pid) với `cli_migratedb`. | Không có. Migrate thành công (`airflow-init` thoát 0). Chỉ xảy ra một lần khi DB Airflow còn trống. | Muốn tắt thì phải sửa Airflow hoặc hạ mức log của Postgres (`log_min_error_statement`). Hạ mức log bị cấm, vì sẽ che cả lỗi SQL thật của các service khác. |
| ORA-01, ORA-02 | oracle-db | `$ORACLE_PASSWORD has been specified but the database is already initialized` và `If you want to reset the password ...` | Image `gvenzl/oracle-xe` nhắc rằng biến mật khẩu chỉ có tác dụng lúc khởi tạo. Đổi mật khẩu sau đó phải dùng `ALTER USER` (xem `CLAUDE.md`, mục Gotchas). | Không có | Thông báo cố định của entrypoint image, in mỗi lần khởi động với volume đã có dữ liệu. |
| AF-01 | airflow-init | `No user yet created, use flask fab command to do it` | `airflow db migrate` in dòng này khi bảng user còn trống. Ngay sau đó `airflow-init` tạo admin. | Không có. Chỉ xuất hiện khi dựng mới. | Dòng này do Airflow in trong lúc migrate, trước khi có thể tạo user. |
| DQ-01 | task Airflow | `[WARNING] [silver_runner] ... dòng lỗi {'DQ-..': n}` | Cảnh báo **nghiệp vụ** của DE: báo số dòng bị đưa vào `quarantine.silver_rejects` theo từng mã DQ. | Đây là cơ chế kiểm chất lượng đang làm đúng việc. Với dữ liệu thử, số dòng phải khớp `ky_vong.json` (do `doi_soat_du_lieu_thu.py` kiểm). | Không phải lỗi hạ tầng. Với dữ liệu thật, DataOps xử lý theo bảng quarantine. |

### Oracle: alert log

Oracle là **hệ thống nguồn giả lập**. Lỗi trong alert log là lỗi nội bộ của bản XE chạy trong container; không lỗi nào chạm tới schema `LAKEHOUSE`. Đã xử lý tại nguồn mọi thứ sửa được (xem mục "Đã sửa tại nguồn"). Phần còn lại:

| Mã | Cảnh báo | Nguyên nhân | Tác động | Vì sao không sửa tại nguồn |
|---|---|---|---|---|
| ORA-03, ORA-04, ORA-05, ORA-06 | `Errors in file .../XE_mzNN_NNN.trc`, `ORA-00060: deadlock detected`, đoạn "redo ... internal error" | Hai tiến trình nền MMON của Oracle tranh nhau bảng hệ thống `sys.col_usage$` lúc mở DB. Trace: `MZ03` chạy `KSXM:FLUSH COL`, `MZ04` chạy `KSXM:CLEAN_COL_USAGE`. Oracle tự phá deadlock bằng cách huỷ một câu, rồi xin dump redo để chẩn đoán. Gặp 1 lần trong 6 lần khởi động Oracle ngày 08/12 (lần dựng mới từ `bd59125`). | Chỉ mất một lần ghi thống kê sử dụng cột (dữ liệu gợi ý cho optimizer). Không chạm dữ liệu người dùng. | Lỗi nằm trong code của Oracle; bản XE không nhận bản vá. Luật chỉ khớp file trace của tiến trình `mz` (chỉ chạy việc nội bộ của SYS) đi kèm đúng `ORA-00060`. |
| ORA-07 … ORA-10 | `ORA-27167 ... binary image is stored on remote server failed`, `ORA-27300..27303 parse_df`, `Image consistency checking encountered an error, checking disabled` | Lúc khởi động, Oracle chạy `df` để xem thư mục cài có nằm trên ổ mạng không. Định dạng `df` của overlay filesystem trong Docker làm phép phân tích hỏng, nên Oracle tắt phép kiểm này. | Không có. Oracle tự tắt một phép kiểm chẩn đoán. | Tham số `_disable_image_check` không tắt được phép kiểm này (đã thử ngày 08/12). Phải đổi filesystem của container, nằm ngoài tầm Docker Desktop. |
| ORA-11 … ORA-16 | `ORA-00600 [OSDEP_INTERNAL]`, `ORA-27302 skgpiidcompa`, `dynamic library mismatch`, `SHARED_SERVERS is 0` | Kiểm tra "image" tiến trình của Oracle hỏng trong container; dispatcher XDB bật sẵn trong khi `SHARED_SERVERS = 0`. | Không có. Ingestion dùng kết nối dedicated. | Tắt được bằng tham số ẩn `_disable_image_check` và tắt dispatcher qua script `startdb`; đã gỡ ngày 09/12 để giữ Oracle dùng nguyên image gốc (xem mục "Chấp nhận để giữ cấu hình gọn"). |
| ORA-20 … ORA-23 | `Errors in file .../XE_vktm|lgwr_*.trc (incident=..)` kèm `ORA-00800: soft external error, arguments: [Set Priority Failed]`, `Error attempting to elevate VKTM's/LGWR's priority`, `VKTM detected a backward time drift` (vài giây sau khi VKTM không nâng được độ ưu tiên) | Image `gvenzl/oracle-xe` bỏ qua `root.sh`, nên `oradism` không phải setuid root; VKTM (đồng hồ nội bộ) và LGWR chạy ở độ ưu tiên thường. | Không có với tải lab. Đồng hồ VKTM kém chính xác hơn, dễ in `time drift` khi máy chủ thiếu RAM (ORA-19). Kiểm ngày 09/12 sau khi dựng lại: mỗi lần khởi động có 2 incident ORA-00800 và 1 dòng backward drift. | Sửa được bằng image dẫn xuất + `cap_add: SYS_NICE`; đã gỡ ngày 09/12 (xem mục "Chấp nhận để giữ cấu hình gọn"). |
| ORA-17, ORA-18 | `Unable to obtain current patch information due to error: 20013`, `ORA-06512 at "SYS.DBMS_QOPATCH"` | Khi mở PDB, Oracle đọc kho bản vá (OPatch inventory). Bản XE trong image không có kho này. | Không có. Chỉ là thông tin bản vá, mà XE không nhận bản vá. | Không có kho bản vá để Oracle đọc. |
| ORA-19 | `Warning: VKTM detected a forward time drift` hoặc `... a time stall` | Dạng "time stall" (gặp 08/12 15:32 UTC) cùng nguyên nhân: trace ghi đồng hồ đứng 1 s, rồi `Time jumped forward by (1708856)usec`. Tiến trình đồng hồ VKTM của Oracle không được chạy trong khoảng 7 giây. Trace ngày 08/12 07:14:31 UTC: `Time jumped forward by (6912029)usec ... whereas (1000000) is allowed`. Đây là cả VM WSL bị Windows tạm dừng, không phải thiếu tài nguyên trong container: trong WSL swap gần như không dùng, RAM 7,7–8,1/12 GiB, VKTM đã có quyền ưu tiên realtime (đã sửa `oradism`), và kernel WSL ghi `hrtimer: interrupt took 4.2ms`. Lúc đó máy Windows 19,9 GB chỉ còn khoảng 2,8 GB trống (Chrome 3,5 GB). | Oracle tự hiệu chỉnh giờ; các thao tác đang chờ có thể chậm thêm vài giây. Pipeline vẫn `success`, đối soát khớp. | Nằm ngoài repo: phụ thuộc RAM trống của máy Windows. Giảm bằng cách đóng bớt ứng dụng khi chạy pipeline. Trên máy chủ riêng thì không gặp. **Báo cáo nghiệm thu ghi rõ lần xảy ra này**, không coi là "không có". |

### Superset

| Mã | Cảnh báo | Nguyên nhân | Tác động | Vì sao chấp nhận |
|---|---|---|---|---|
| SS-01 | `SupersetErrorsException` + traceback kết thúc bằng `trino error: Access Denied: Cannot access catalog oracle` | Có người (hoặc mục 8 của `platform_check.py`, phép thử âm) truy vấn catalog `oracle` qua SQL Lab, và Trino chặn đúng theo `rules.json`. Superset ghi mọi lỗi truy vấn kèm traceback. | Đây chính là bằng chứng phân quyền đang hoạt động. | Luật chỉ khớp đúng thông điệp chặn catalog `oracle`; mọi lỗi SQL Lab khác vẫn bị tính. |
| SS-02 | `WARNING:root:Class 'werkzeug.local.LocalProxy' is not mapped` | Request **chưa đăng nhập** vào view có ghi log sự kiện, ví dụ trình duyệt mở `/superset/welcome/` trước khi login. Event logger của Superset 3.1 (`superset/utils/log.py`, khoảng dòng 153) gọi `session.add(g.user)` với người dùng ẩn danh, bắt lỗi và ghi ra `logging.warning`. Tái hiện ngày 08/12: `curl /superset/welcome/` khi chưa đăng nhập sinh đúng 1 dòng. | Không có. Dòng log sự kiện vẫn được ghi với `user_id = NULL`, đúng cho người chưa đăng nhập. | Lỗi nằm trong mã Superset 3.1. Viết event logger riêng để chặn thì sẽ mất bản ghi audit của các lượt truy cập ẩn danh, nên không đáng. |

### Chấp nhận để giữ cấu hình gọn

Ngày 09/12 đã gỡ các tham số chỉ dùng để bớt cảnh báo, để `docker-compose.yml` và các file cấu hình dễ đọc hơn. Không tham số nào trong số này ảnh hưởng dữ liệu hay kết quả pipeline. Muốn bật lại, xem commit gỡ trong git log.

| Mã | Service | Cảnh báo | Tham số đã gỡ | Tác động khi để lại cảnh báo |
|---|---|---|---|---|
| AF-02 | task Airflow, scheduler | `DeprecationWarning: ... multi-threaded, use of fork() may lead to deadlocks` | `AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER` | Không có; bỏ tham số giúp mỗi task khởi động nhanh hơn ~1–2 giây |
| AF-03 | airflow-webserver | `[ERROR] Worker (pid:N) was sent SIGTERM!` theo chu kỳ | `AIRFLOW__WEBSERVER__WORKER_REFRESH_BATCH_SIZE` | Không có; gunicorn tự thay worker theo chu kỳ mặc định |
| AF-04, AF-05 | task Airflow, dag-processor, scheduler | `section/key [smtp/smtp_user] not found` và `RemovedInAirflow3Warning: Fetching SMTP credentials from configuration variables` | `AIRFLOW_CONN_SMTP_DEFAULT`, `MP_SMTP_AUTH_*` của Mailpit | Không có; Airflow gửi mail không xác thực tới Mailpit như trước. Cần sửa khi lên Airflow 3 |
| TRINO-04 | trino | 4 dòng `WARNING: A Java agent has been loaded dynamically ...` | `-XX:+EnableDynamicAgentLoading` trong `jvm.config` | Không có |
| SPARK-04 | task Airflow | `Truncated the string representation of a plan` | `spark.sql.debug.maxToStringFields` | Chỉ chuỗi mô tả plan trong log/Spark UI bị cắt |
| SS-03 | superset | `Unable to load SQLAlchemy dialect ...: No module named 'google'` | gói `google-auth` + `DBS_AVAILABLE_DENYLIST` | Không có; loại kết nối Google Sheets không dùng được (dự án không dùng) |
| SS-04 | superset, superset-worker, superset-beat | `Using the in-memory storage for tracking rate limits` | `RATELIMIT_STORAGE_URI` | Giới hạn đăng nhập sai mật khẩu tính riêng trong từng tiến trình |
| ORA-11 … ORA-16, ORA-20, ORA-21 | oracle-db | Xem bảng Oracle ở trên | Image `infrastructure/oracle`, `cap_add: SYS_NICE`, script `startdb` | Không có với ingestion |

## Loại `ban-giao`: vẫn KHÔNG ĐẠT

| Mã | Nơi | Cảnh báo | Bàn giao |
|---|---|---|---|
| DO-01 | Task bronze (Airflow) | `IngestOperator.execute cannot be called outside TaskInstance!` | DataOps: [`ban-giao/dataops-2026-12-08.md`](../ban-giao/dataops-2026-12-08.md) mục 2 |

## Đã sửa tại nguồn (không còn trong danh sách)

Commit `fba2f28`:
- webserver giữ file pid cũ (`Already running on PID`, kéo theo `No response from gunicorn master`);
- minio-init `connection refused`;
- superset-init `User already exists`;
- mailpit thiếu `--allowed-hosts`.

Commit sau đó:
- Airflow `No viable dags retrieved from .../task1_common.py`, sửa bằng cách gỡ mount `tests/dataops_task1/dags`.
- Postgres `FATAL: the database system is shutting down` khi dựng mới: healthcheck chuyển sang kiểm qua TCP, nên không còn báo healthy trong pha server tạm.
- Airflow `duplicate key ... idx_uri_unique` và `Failed to write serialized DAG` khi dựng mới: phân tích DAG tuần tự (`PARSING_PROCESSES=1`).
- Airflow `ERROR - Exception when executing Executor.end` kèm `BrokenPipeError` mỗi lần dừng scheduler: dumb-init gửi SIGTERM cho cả nhóm tiến trình, làm Manager của LocalExecutor chết trước. Đã chuyển scheduler sang `dumb-init --single-child`; dừng 2 lần trên stack thử, cả hai sạch, mất 3 giây.
- **Container bị SIGKILL khi dừng** (exit 137 ở oracle-db, airflow-scheduler, airflow-webserver, superset, superset-worker, pg-backup). Docker Desktop trên máy nhóm chỉ chờ khoảng 3 giây (đo ngày 08/12: `docker stop` mất 3,8 s rồi exit 137), nên Oracle bị kill giữa lúc `shutdown immediate`. Đã sửa: đặt `stop_grace_period` (Oracle 60s, các service còn lại 30s); `dumb-init --single-child` cho webserver; `exec gunicorn` trong image Superset; `trap` trong `pg_backup.sh`. Sau khi sửa, dừng toàn stack mất 10 s: 14 container exit 0, 5 container exit 143 (JVM và Oracle thoát đúng khi nhận SIGTERM), Oracle in `ORACLE instance shut down`.

Thiếu RAM: Oracle `Heavy swapping`, `VKTM time stall`, và Trino `has not returned` khi đang chạy. Xử lý bằng cấu hình khuyến nghị WSL 12 GB, xem `docs/platform/van-hanh-platform.md` mục 2.2. Trên máy 12 GB (WSL 8 GB), các cảnh báo này vẫn xuất hiện và được ghi rõ ở đó, **không** đưa vào danh sách chấp nhận.

<!-- HẾT `docs/platform/nghiem-thu/canh-bao-duoc-chap-nhan.md` -->

---

<a id="tl-25"></a>

# [25] `docs/platform/pham-vi-va-ke-hoach-data-platform.md`

_Sửa lần cuối: ngntrongnam24 2026-12-07_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Phạm vi và kế hoạch Data Platform — nhóm 5

> Căn cứ: đề bài `docs/DataLakehouse_BigDataPlatform_Fresher.pdf` (trang 8, 12, 13, 15). Ngày lập: 05/12/2026. Hạn nộp báo cáo docx: **12/12/2026**.
> Nguyên tắc của đề bài: mỗi đầu việc chỉ có **một** người chịu trách nhiệm chính, không chồng chéo. Platform không sửa code của Data Engineer (DE) và DataOps (DO); mọi thay đổi platform phải tương thích với code của họ. Việc cần họ làm được ghi thành mục bàn giao (mục 6).

## 1. Đối chiếu yêu cầu đầu ra và tiêu chí chấm

### 1.1. Bảng điểm chính thức (100 điểm, chấm chung cho 3 người)

| Tiêu chí | Điểm | Mảng chịu trách nhiệm chính | Phần việc của Platform |
|---|---|---|---|
| Thiết kế kiến trúc và tổ chức Data Zones | 15 | DE (zone, mô hình dữ liệu) + **DP** (kiến trúc hạ tầng) | Sơ đồ triển khai, vị trí lưu trữ từng zone (bucket/namespace), chính sách truy cập và lưu giữ theo zone |
| Deploy Docker và cấu hình dịch vụ | 20 | **DP** | Toàn bộ: Compose, image, cấu hình MinIO / Catalog / Spark / Trino / Airflow / Superset, kết nối, bảo mật, healthcheck |
| Xây dựng pipeline Spark / Iceberg | 15 | DE | Cung cấp runtime Spark + Iceberg ổn định (jar, cấu hình, tài nguyên) |
| Truy vấn và Data Quality | 10 | DO (DQ) + **DP** (truy vấn) | Trino truy vấn được Iceberg qua TLS + mật khẩu, phân quyền theo catalog |
| Vận hành, troubleshooting | 10 | DO + **DP** (hạ tầng) | Log hạ tầng, runbook sự cố hạ tầng, sao lưu/khôi phục |
| Tài liệu báo cáo và vấn đáp | 30 | Cả 3 | Chương hạ tầng/triển khai/bảo mật/vận hành hạ tầng và hướng dẫn công cụ mở rộng (Superset) trong báo cáo docx; chuẩn bị vấn đáp |

### 1.2. Checklist kết quả (trang 13) — trạng thái phần Platform

| # | Hạng mục | Yêu cầu | Chủ | Hiện trạng | Còn thiếu |
|---|---|---|---|---|---|
*Cập nhật lúc 06/12/2026, chiều, sau khi chốt bucket `lakehouse` và dựng lại dữ liệu. Mọi mục đều đã kiểm chứng trên Docker.*

| # | Hạng mục | Yêu cầu | Chủ | Hiện trạng | Còn thiếu |
|---|---|---|---|---|---|
| 1 | Infrastructure | Tất cả container cần thiết hoạt động | **DP** | ✅ 19/19 service `healthy` hoặc `Exited (0)`; không container nào bị OOM | — |
| 2 | Object Storage | MinIO có bucket `lakehouse` | **DP** | ✅ Dữ liệu thật nằm ở `s3://lakehouse/`; có versioning, ILM, user ứng dụng `lakehouse-app` tách khỏi root | Đổi mật khẩu root MinIO (đã lộ trong phiên làm việc 06/12) |
| 3 | Data Zones | Có Bronze, Silver, Gold | DE | ✅ Có `bronze`, `silver`, `gold`, `quarantine`, `audit` | — |
| 4 | Table Format | Tạo được bảng Iceberg | DE | ✅ 16/16 bảng khớp DDL; REST catalog `iceberg_catalog_lakehouse` | — |
| 5 | ETL | Spark chạy thành công pipeline | DE | ✅ 4 pipeline `success` (06/12, 05:02–05:25) | — |
| 6 | Query | Trino truy vấn được bảng Iceberg | **DP** | ✅ HTTPS + mật khẩu + `rules.json`. Superset đọc được, bị chặn ghi và chặn Oracle. DAG/script đọc qua `trino_default` (HTTPS); `trino-proxy` đã gỡ 07/12 | — |
| 7 | Data Quality | Kiểm tra null, duplicate, completeness | DE/DO | ✅ 21/21 DQ PASS; 0 khoá mồ côi ở `fact_sales`; SCD2 mỗi khoá 1 dòng hiện hành | — |
| 8 | Incremental | Chạy lại không nhân đôi dữ liệu | DE | ✅ Chạy lại `customers_pipeline`: Bronze được skip, số dòng không đổi | — |
| 9 | Operations | Có log, hướng dẫn xử lý lỗi | DO + **DP** | ⚠️ Có runbook chung (DE/DO) và `docs/platform/van-hanh-platform.md`; sao lưu mọi DB mỗi 24h; log Docker xoay vòng | Runbook theo 4 nhóm lỗi ở trang 12 (G3-3); diễn tập khôi phục (G1-3); dọn log Airflow (G3-1) |
| 10 | Documentation | Tài liệu kiến trúc, triển khai, hướng dẫn công cụ mở rộng | Cả 3 | ⚠️ Nhiều file Markdown | **Chưa có báo cáo docx** (G5) |

### 1.4. Điểm tự chấm (06/12/2026, chiều)

| Tiêu chí | Tối đa | Sáng 06/12 (hệ thống lệch repo) | Hiện tại | Còn mất điểm vì |
|---|---|---|---|---|
| Kiến trúc & Data Zones | 15 | 12 | **13** | Chưa có sơ đồ triển khai hạ tầng trong tài liệu nộp |
| Deploy Docker & cấu hình | 20 | 9 | **17** | Image hết hỗ trợ (`bitnamilegacy/minio`, `tabulario/iceberg-rest`, Superset 3.1); chưa có CI |
| Pipeline Spark/Iceberg | 15 | 13 | **14** | Chưa có bảo trì bảng Iceberg (DE) |
| Truy vấn & Data Quality | 10 | 4 | **9** | — |
| Vận hành, troubleshooting | 10 | 5 | **8** | Chưa diễn tập khôi phục; chưa có runbook theo 4 nhóm lỗi |
| Tài liệu & vấn đáp | 30 | ~8 | **~10** | **Chưa có docx**; chưa có bộ câu hỏi vấn đáp |
| **Tổng** | **100** | **~51** | **~71** | Nếu nộp docx tốt trước 12/12: **~81–86** |

### 1.5. Tiến độ các nhóm việc (mục 4)

| Nhóm | Đã xong | Còn lại |
|---|---|---|
| G1 Nghiệm thu runtime | G1-1 (tạo lại stack, nghiệm thu đầy đủ); G1-4 (chạy đủ `sales_pipeline`, không OOM) | G1-2 script nghiệm thu; G1-3 diễn tập khôi phục |
| G2 Bảo mật & cấu hình | G2-1 user MinIO; G2-2 pin image; G2-3 mật khẩu Valkey; G2-6 tách `bi_net` | G2-4 chặn `SECRET_KEY` rỗng; G2-5 tự tạo kết nối/role Superset; G2-7 hạn chứng chỉ Trino |
| G3 Vận hành | Sao lưu mọi DB (sửa lỗi bỏ sót catalog thật); proxy tự tra lại IP Trino | G3-1, G3-2, G3-3, G3-4 |
| G4 CI/CD | — | G4-1, G4-2 |
| G5 Tài liệu | Phân vùng trách nhiệm (2.4); chốt bucket và runbook Platform | **G5-1, G5-2 (docx), G5-3** |

### 1.3. Yêu cầu khác trong đề bài

- **Công cụ mở rộng của nhóm: Superset (không dùng dashboard).** Các nhóm khác đã giữ Ranger, Airflow + dbt, OpenMetadata, Grafana + Prometheus. Platform **không** thêm các công cụ đó để tránh trùng lặp.
- Khuyến khích CI/CD cho code Python với Airflow + Spark (G4).
- Trang 12 "Muốn lên production": HA/scale, SSO/RBAC/TLS/KMS, Backup/DR + monitoring, CI/CD, catalog, governance. Lab không làm hết được; platform làm phần khả thi và **ghi rõ ranh giới production** trong báo cáo.
- Bảng đánh giá trong `docs/review/danh-gia-ha-tang-2026-12.md` đang dùng 8 tiêu chí tự đặt. Cần đối chiếu lại theo 6 tiêu chí chính thức ở trên (G5-1).

## 2. Phạm vi Data Platform

Theo trang 8: *xây dựng và duy trì nền tảng — kiến trúc, tài nguyên, triển khai Docker; cấu hình Storage, Catalog, Spark, Trino và kết nối hệ thống; quản lý cấu hình, bảo mật, HA và khả năng sẵn sàng. Đầu ra: platform hoạt động, cấu hình triển khai, tài liệu vận hành.*

### 2.1. File thuộc Platform

| Nhóm | File |
|---|---|
| Triển khai | `docker-compose.yml`, `.env.example`, `.gitignore` |
| Image | `infrastructure/airflow/Dockerfile`, `infrastructure/spark/Dockerfile`, `infrastructure/superset/Dockerfile` |
| Storage | `infrastructure/minio/**` |
| Catalog | service `iceberg-rest` trong Compose |
| Query | `infrastructure/trino/**` (catalog, TLS, xác thực, `rules.json`) |
| Sao lưu | `infrastructure/backup/**` |
| Tài liệu | `docs/xac-thuc-trino.md`, `docs/review/**`, `docs/platform/**` |

### 2.2. File thuộc Platform theo vai trò nhưng người khác đã viết — **cần thống nhất trước khi sửa**

| File | Người đã sửa | Lý do thuộc Platform |
|---|---|---|
| `infrastructure/spark/conf/spark-defaults.conf` | DE (8 lần), DP | Cấu hình Spark/catalog |
| `infrastructure/postgres/init/01-init-databases.sh` | DE | Khởi tạo DB metadata |
| `infrastructure/airflow/config/render_db_conn.py` | DE | Kết nối DB của Airflow |
| `infrastructure/superset/superset_config.py` | DE, DO, DP | Cấu hình hạ tầng Superset (DB, Redis, SMTP, bảo mật). Feature flag cảnh báo là của DO |
| `docs/huong-dan-chay-ha-tang.md`, `docs/docker-compose-guide.md`, `docs/dung-may-moi.md`, `docs/lenh-van-hanh-giam-sat.md`, `README.md` | DE, DP | Tài liệu triển khai/vận hành hạ tầng |
| `docs/architecture/technical-architecture.md` mục 3 (hạ tầng) và 11 (phân quyền) | DE | Kiến trúc hạ tầng |

### 2.3. Không thuộc Platform (không sửa)

- **DE:** `src/**` (gồm `src/config/`, `src/sql/ddl/`), `tests/` (trừ `tests/dataops_*`), `infrastructure/oracle/init/`, `docs/design/`, `data/`.
- **DE/DO:** `infrastructure/airflow/dags/**`, `infrastructure/airflow/plugins/**`.
- **DO:** `infrastructure/superset/ops_dashboard.py`, `infrastructure/superset/setup_alerts_reports.py`, `docs/healthcheck_all.py`, `tests/dataops_*`, `docs/KiemThu_Lakehouse_DataOps.xlsx`.

### 2.4. Phân vùng chốt ngày 06/12/2026

Ngày 06/12, nhánh `ngntrongnam` được đưa về `cc20eda` (bản merge code DE). Sau đó **chỉ các file Platform** được lấy lại từ nhánh `backup/truoc-khi-quay-ve-cc20eda-20261206`. Code DE/DO giữ đúng như ở `cc20eda`.

| Vùng | File / thành phần | Platform được làm gì |
|---|---|---|
| **Platform** | `docker-compose.yml`, `.env.example`, `.gitignore`, `infrastructure/{spark,trino,minio,backup,postgres}/**`, `infrastructure/airflow/Dockerfile`, `infrastructure/airflow/config/render_db_conn.py`, `infrastructure/superset/{Dockerfile,superset_config.py}`, `docs/platform/**`, `docs/review/**`, `docs/xac-thuc-trino.md` | Sửa |
| **DE** | `src/**`, `src/config/*.yaml`, `src/sql/ddl/**`, DAG `*_pipeline.py`, `infrastructure/airflow/plugins/**`, `tests/{common,bronze,silver,gold,jobs}`, `docs/architecture/**`, `docs/design/**`, `docs/tong-hop-loi-va-cach-fix.md` | Chỉ đọc. Hạ tầng phải khớp |
| **DO** | `daily_report_dag.py`, `tests/dataops_*`, `src/common/alerting.py`, `infrastructure/superset/{ops_dashboard,setup_alerts_reports}.py`, `docs/*.xlsx`, `docs/healthcheck_all.py` | Chỉ đọc. Hạ tầng phải khớp |
| **Tài liệu chung** | `README.md`, `docs/lenh-van-hanh-giam-sat.md`, `docs/dung-may-moi.md`, `docs/huong-dan-chay-ha-tang.md`, `docs/docker-compose-guide.md`, `docs/luong-superset-chi-tiet.md` | Không sửa. Phần vận hành của Platform nằm ở `docs/platform/van-hanh-platform.md` |
| **Trạng thái vận hành** | Catalog Iceberg, bucket và user MinIO, chứng chỉ, `password.db`, container | Platform vận hành, không xoá dữ liệu |

**Hợp đồng giao tiếp Platform phải giữ đúng cho code DE/DO:**
1. **Spark:**
   - Spark 3.5.5 và Python 3.12 ở cả driver lẫn executor, Iceberg 1.6.1, ojdbc11.
   - Catalog tên `lakehouse`, cấu hình qua `SPARK_CONF_DIR`.
   - Pool `spark` có 1 slot. Connection `spark_default`.
2. **Catalog:**
   - REST catalog `iceberg-rest`.
   - Bucket `lakehouse`, DB catalog `iceberg_catalog_lakehouse`, đúng như repo. Chốt ngày 06/12; lý do ở `van-hanh-platform.md` mục 1.
   - Sao lưu tự động lấy mọi DB nên không bỏ sót.
3. **Trino:**
   - Có hai catalog: `iceberg` và `oracle`.
   - Superset kết nối HTTPS 8443 bằng `superset_service`.
   - DAG/script đọc Trino qua Connection `trino_default` (HTTPS, `airflow_service`). `trino-proxy` đã gỡ ngày 07/12.
4. **Biến môi trường Airflow:** `ORACLE_APP_USER*`, `AIRFLOW_ALERT_EMAIL_TO`, SMTP Mailpit, `TRINO_CA_CERT`, `AIRFLOW_CONN_TRINO_DEFAULT`.
5. **Superset:** Celery dùng Valkey có mật khẩu (`REDIS_PASSWORD`). Các script Alerts & Reports của DO chạy không cần sửa.

## 3. Đã làm (nhánh `ngntrongnam`, chưa push)

Ngày 06/12, nhánh được đưa về `cc20eda` (code DE/DO). Sau đó chỉ các file Platform được áp lại lên trên:

| Commit | Nội dung | Trạng thái kiểm chứng |
|---|---|---|
| `d7e9df1` | Khôi phục toàn bộ cấu hình Platform từ nhánh backup: Trino `rules.json` + TLS + mật khẩu, `trino-proxy`, Valkey có mật khẩu, user MinIO, jar có sẵn trong image, `mem_limit`, healthcheck, `pg-backup` sao lưu mọi DB | ✅ Đã chạy trên Docker |
| `0e0d93e` | Chốt bucket `lakehouse`; `trino-proxy` tự tra lại IP Trino | ✅ 4 pipeline, DQ, Superset, `daily_report`, thử khởi động lại Trino |

Các commit cũ (`085b1b2` … `0e802d8`) còn ở nhánh `backup/truoc-khi-quay-ve-cc20eda-20261206`; nội dung Platform của chúng đã nằm trong `d7e9df1`.

## 4. Kế hoạch triển khai

Mỗi việc: một commit, có tiêu chí xong và rollback (`git revert <commit>` + `docker compose up -d <service>` nếu không ghi khác).

### G1 — Nghiệm thu runtime (06/12) · checklist 1, 2, 4, 6

| ID | Việc | File | Xong khi |
|---|---|---|---|
| G1-1 | Recreate stack với toàn bộ thay đổi; chạy lại `init-auth.sh` có `airflow_service` | — | `docker compose ps -a` mọi service `healthy`/`Exited (0)` |
| G1-2 | Script nghiệm thu hạ tầng `infrastructure/scripts/platform_check.ps1` (PowerShell, chỉ đọc): health từng service, bucket + versioning, REST `/v1/config`, Spark có worker ALIVE, Trino `SHOW CATALOGS`, phân quyền (`INSERT` vào Oracle bị từ chối), Superset `/health`, bản sao lưu < 36h, chứng chỉ Trino còn hạn > 30 ngày. Bổ sung, không thay `docs/healthcheck_all.py` của DO | file mới | Script in PASS/FAIL, exit 0 khi đạt |
| G1-3 | Diễn tập khôi phục `pg_dump` vào Postgres tạm, ghi biên bản | `docs/platform/` | Biên bản có thời gian khôi phục |
| G1-4 | Chạy `sales_pipeline` để đo RAM thực tế, chỉnh `mem_limit` nếu có OOM | `docker-compose.yml` | Không container nào `OOMKilled=true` |

### G2 — Bảo mật và cấu hình (07–08/12) · tiêu chí "Deploy Docker và cấu hình"

| ID | Việc | Tương thích DE/DO | Rủi ro |
|---|---|---|---|
| G2-1 | MinIO: user ứng dụng riêng + policy chỉ trên bucket `lakehouse`; root chỉ dùng cho console/quản trị. Sửa `init-minio.sh`, `x-s3-env`, `.env.example` | Code DE không đọc key trực tiếp (đi qua `AWS_*`) | Trung bình: giữ root key song song tới khi nghiệm thu xong |
| G2-2 | Pin image: `mailpit` theo tag cố định, ghi digest cho mọi image; ghi rõ image hết hỗ trợ (`bitnamilegacy/minio`, `tabulario/iceberg-rest`, Superset 3.1) vào báo cáo — **không** nâng version trước hạn nộp | Không đổi | Thấp |
| G2-3 | Redis đặt mật khẩu; URL broker/result trong `superset_config.py` đọc từ biến môi trường | Cảnh báo Superset của DO dùng chung Celery: kiểm tra lại sau khi đổi | Thấp, *cần thống nhất file* |
| G2-4 | Superset: dừng khởi động khi `SECRET_KEY` rỗng/mặc định; xác nhận với DO trước khi tắt `ENABLE_TEMPLATE_PROCESSING` | Hỏi DO | Thấp, *cần thống nhất file* |
| G2-5 | Superset (công cụ mở rộng): tự động tạo kết nối Trino (`superset_service` + CA) và role `DE_Custom` / `Analyst_Custom` theo Luồng 2 của `docs/luong-superset-chi-tiet.md`, chạy trong `superset-init` | Bổ sung, không đụng script cảnh báo của DO | Trung bình |
| G2-6 | Tách mạng: `data_net` (Oracle, MinIO, Postgres, REST, Spark, Airflow, Trino) và `bi_net` (Superset, Redis, Mailpit, Trino, Postgres) | Airflow vẫn thấy mọi service nó gọi | Trung bình |
| G2-7 | Kiểm tra hạn chứng chỉ Trino + runbook gia hạn | — | Thấp |

### G3 — Vận hành và khả năng sẵn sàng (08–09/12) · tiêu chí "Vận hành, troubleshooting"

| ID | Việc | Xong khi |
|---|---|---|
| G3-1 | Service dọn log task Airflow cũ hơn 30 ngày (sidecar giống `pg-backup`, không sửa DAG) | Log cũ bị xoá, có healthcheck |
| G3-2 | Spark event log + Spark History Server (xem lại job đã chạy xong khi điều tra lỗi) | UI history mở được, job cũ hiện đủ stage |
| G3-3 | Runbook hạ tầng `docs/platform/runbook-ha-tang.md` theo đúng 4 nhóm lỗi trang 12 (port bị chiếm, thiếu RAM/disk, sai volume/permission, Trino không nối catalog/S3) + khởi động/dừng, đổi mật khẩu, gia hạn chứng chỉ, khôi phục | Mỗi lỗi có triệu chứng → lệnh kiểm tra → cách sửa |
| G3-4 | Bảng sizing tài nguyên (RAM/CPU/disk tối thiểu, đo thực tế) | Có trong runbook và báo cáo |

### G4 — CI/CD (09/12) · khuyến khích trong đề bài

| ID | Việc | Ghi chú |
|---|---|---|
| G4-1 | `.github/workflows/platform-ci.yml` (remote hiện là GitHub): `docker compose config` với `.env.example`, `shellcheck` cho script, `hadolint` cho Dockerfile, build 3 image | Thuộc Platform |
| G4-2 | Job `pytest` chạy test sẵn có của DE (không sửa test) | Hạ tầng CI là Platform, nội dung test là của DE |

### G5 — Tài liệu và vấn đáp (10–11/12) · 30 điểm

| ID | Việc |
|---|---|
| G5-1 | Đối chiếu lại `docs/review/danh-gia-ha-tang-2026-12.md` theo 6 tiêu chí chính thức và checklist 10 mục; tách điểm phần Platform |
| G5-2 | Viết các chương Platform cho báo cáo **docx** chung (dùng skill `docx`): kiến trúc hạ tầng và triển khai; cấu hình dịch vụ; bảo mật; sao lưu/khôi phục; vận hành hạ tầng; hướng dẫn Superset (triển khai, kết nối Trino, RBAC); ranh giới production. Thống nhất mẫu docx với trưởng nhóm |
| G5-3 | Bộ câu hỏi vấn đáp: phần Platform + kiến thức chéo 3 mảng (trang 14: Lake vs Warehouse vs Lakehouse, Bronze/Silver/Gold, Spark vs Trino vs Iceberg, đọc log, chạy lại an toàn) |

### Lịch

| Ngày | Việc |
|---|---|
| 06/12 | G1 |
| 07–08/12 | G2 |
| 08–09/12 | G3, G4 |
| 10–11/12 | G5, gửi phần bàn giao cho DE/DO |
| 12/12 | Nộp docx |

Nếu thiếu thời gian, thứ tự ưu tiên giữ lại: G1 → G5 → G3-3 → G2-1/G2-5 → phần còn lại (G5 chiếm 30 điểm; G1 quyết định checklist 1, 2, 6).

## 5. Ngoài phạm vi (ghi vào báo cáo là hướng production)

HA/scale trên Kubernetes, SSO, KMS, mã hoá at-rest cho MinIO, giám sát bằng Prometheus/Grafana (công cụ của nhóm khác), Ranger, OpenMetadata, nâng cấp Superset/MinIO/REST catalog lên bản còn hỗ trợ.

## 6. Bàn giao cho DE và DO (Platform đã chuẩn bị phần hạ tầng)

| Việc | Chủ | Vì sao | Platform đã cung cấp |
|---|---|---|---|
| **07/12: Platform đã gỡ `trino-proxy`.** `daily_report_dag.py` (đang tắt) vẫn gọi Trino bằng HTTP không mật khẩu nên **sẽ lỗi nếu bật lên**. DO có thể bỏ DAG này (đang viết DAG khác), hoặc DAG mới nào cần đọc Trino thì dùng lối HTTPS. Nhờ DO sửa các comment còn nhắc proxy trong `sales_pipeline.py`, `full_pipeline_dag.py`, `docs/luong-superset-chi-tiet.md` | DO | Bớt một đường HTTP không mật khẩu | Connection `trino_default` (HTTPS 8443, `airflow_service`), CA tại `TRINO_CA_CERT`, thư viện `trino` trong image. Mẫu code: `TRINO_TRONG_CONTAINER` trong `infrastructure/scripts/platform_check.py`; hướng dẫn: `van-hanh-platform.md` mục 4 |
| 3 DAG `dataops_task1` (`bronze_ingestion_test`, …) gọi `--config` và script DE đã xoá. Cả 9 DAG đang tạm dừng | DO (+ trưởng nhóm) | Không chạy theo lịch | Hạ tầng sẵn sàng; bật lại DAG là quyết định của nhóm |
| Bảo trì bảng Iceberg (`expire_snapshots`, `rewrite_data_files`, `rewrite_manifests`) và TBLPROPERTIES dọn metadata | DE | Snapshot và file nhỏ tăng mãi, MinIO đầy dần | Pool `spark`, runtime Spark. Mẫu job + test: commit `236ca55` |
| Nối cảnh báo Telegram/Slack (`common/alerting.py`) vào `DAG_ARGS` | DO | Hiện chỉ có email | SMTP Mailpit |
| MERGE theo khoảng partition, lệch lịch 3 DAG master, `lookback` watermark, theo dõi file CSV đã nạp | DE | Hiệu năng và dữ liệu đúng (báo cáo P2) | — |
| `spark.sql.shuffle.partitions` (200 → 8–16) | DE + DP | File thuộc Platform nhưng ảnh hưởng hiệu năng job DE | Đợi DE đồng ý rồi DP sửa |

## 7. Cần quyết định

1. Xác nhận các file ở mục 2.2 thuộc Platform (hoặc chỉ ra file nào không).
2. CI chạy trên GitHub (remote hiện tại) hay GitLab công ty (trang 10 nhắc GitLab).
3. Ai giữ bản docx chung, Platform gửi chương riêng hay sửa trực tiếp.
4. Bảo trì Iceberg: giao DE (theo trang 8 "tối ưu xử lý") hay để Platform làm dưới dạng vận hành lưu trữ.

<!-- HẾT `docs/platform/pham-vi-va-ke-hoach-data-platform.md` -->

---

<a id="tl-26"></a>

# [26] `docs/platform/runbook-ha-tang.md`

_Sửa lần cuối: ngntrongnam24 2026-12-08_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Runbook sự cố hạ tầng — theo 4 nhóm lỗi trang 12 của đề bài

> Bản đồ toàn bộ hạ tầng: [`ban-do-ha-tang.md`](ban-do-ha-tang.md).
>
> Chủ sở hữu: Data Platform. Lỗi của pipeline và dữ liệu nằm ở `docs/tong-hop-loi-va-cach-fix.md` (DE) và tài liệu DataOps.
>
> **Bước 0 cho mọi sự cố:** chạy `python infrastructure/scripts/platform_check.py`. Mục nào FAIL thì đi thẳng tới phần tương ứng bên dưới.

Cách đọc mỗi lỗi: **Triệu chứng** → **Lệnh kiểm tra** → **Cách sửa**.

---

## 1. Port bị chiếm

Mọi cổng chỉ mở trên `127.0.0.1` của máy:

| Cổng máy | Dịch vụ | Cổng máy | Dịch vụ |
|---|---|---|---|
| 5432 | Postgres (đổi được bằng `POSTGRES_HOST_PORT`) | 8083 | Airflow UI |
| 1521 | Oracle | 8088 | Superset |
| 9000 / 9001 | MinIO API / Console | 8082 | Trino HTTPS |
| 8080 / 8081 | Spark master / worker UI | 8025 / 1025 | Mailpit UI / SMTP |

**Triệu chứng:** `docker compose up` báo `Bind for 127.0.0.1:XXXX failed: port is already allocated`. Service đó không lên.

**Kiểm tra (PowerShell):**
```powershell
Get-NetTCPConnection -LocalPort 5432 -State Listen | Select-Object OwningProcess
Get-Process -Id <OwningProcess>          # chương trình nào đang giữ cổng
```

**Sửa:**
- Tắt chương trình đang giữ cổng, ví dụ Postgres cài sẵn trên Windows.
- Với Postgres: đặt `POSTGRES_HOST_PORT=5433` trong `.env`, rồi chạy `docker compose up -d postgres`.
- Cổng khác: đổi **số bên trái** trong `ports:` của `docker-compose.yml`, ví dụ `"127.0.0.1:18088:8088"`. Không đổi số bên phải, vì các service gọi nhau bằng cổng trong mạng Docker.

---

## 2. Thiếu RAM / disk

**Triệu chứng:**
- Pipeline chậm bất thường.
- Container tự khởi động lại.
- Log Oracle báo `Heavy swapping`.
- Airflow webserver báo `Worker was sent SIGKILL`.
- Task Spark báo `exit code 137`.

**Kiểm tra:**
```bash
docker info --format '{{.MemTotal}}'                     # RAM cấp cho Docker (cần >= 7.5 GB)
docker stats --no-stream                                 # RAM từng container
docker inspect -f '{{.Name}} OOMKilled={{.State.OOMKilled}} Restarts={{.RestartCount}}' $(docker ps -aq)
docker system df                                         # dung lượng image, volume, build cache
```

**Sửa:**
- **RAM của Docker quá ít:** đặt `.wslconfig` theo `van-hanh-platform.md` mục 2.1. Công thức: RAM = tổng RAM máy − 4 GB, tối đa 12 GB; swap 4 GB.
- **Một container bị `OOMKilled=true` lặp lại:**
  1. Tăng `mem_limit` của container đó.
  2. Nếu là JVM, tăng cả heap: Trino ở `jvm.config`, Spark ở `spark-defaults.conf` (phải hỏi DE trước).
- **Máy 12 GB đang chạy pipeline lớn:** tạm dừng Superset bằng `docker compose stop superset superset-worker superset-beat`.
- **Đĩa đầy:**
  - `docker builder prune` xoá build cache (an toàn, chỉ phải build lại lâu hơn).
  - Log Airflow phình (mục 10 của script nghiệm thu FAIL): `docker compose run --rm airflow-log-cleanup`. Lệnh này xoá log cũ hơn 30 ngày; muốn giữ ít hơn thì đặt `AIRFLOW_LOG_RETENTION_DAYS` trong `.env`.
  - Bảng đầy đủ những thứ có thể phình và cách dọn từng thứ: `van-hanh-platform.md` mục 8.
  - **Không** dùng `docker compose down -v`, vì lệnh này xoá luôn dữ liệu.

---

## 3. Sai volume path hoặc permission

**Triệu chứng:**
- Container báo `Permission denied` hoặc `No such file or directory` khi khởi động.
- Trino báo `File does not exist: /etc/trino/rules.json`.
- Airflow không thấy DAG.
- `pg-backup` không ghi được bản sao lưu.

**Kiểm tra:**
```bash
docker compose config | grep -A3 volumes                 # đường dẫn thật đang được gắn
docker inspect <container> -f '{{range .Mounts}}{{.Source}} -> {{.Destination}}{{"\n"}}{{end}}'
docker compose exec <service> ls -la <đường dẫn trong container>
git status                                              # file cấu hình có bị xoá/đổi không
```

**Sửa:**
- Chạy lệnh từ **thư mục gốc repo**, vì đường dẫn `./infrastructure/...` tính từ thư mục chạy lệnh.
- Thiếu file cấu hình sau khi đổi nhánh git: `git checkout <nhánh đúng> -- <file>`, rồi `docker compose up -d --force-recreate <service>`. Container đang chạy vẫn giữ cấu hình cũ cho tới khi được tạo lại.
- **Kiểm tra file override:** nếu `.env` có `COMPOSE_FILE=...` trỏ tới file ngoài repo, file đó có thể thay đè cấu hình (xem `van-hanh-platform.md` mục 1).
- **Quyền log Airflow:** Airflow chạy với uid 50000. Trên Linux: `sudo chown -R 50000:0 infrastructure/airflow/logs`.

---

## 4. Trino không kết nối được catalog / S3

**Triệu chứng:**
- SQL Lab hoặc Trino báo một trong các lỗi: `Access Denied`, `Catalog 'iceberg' not found`, `Failed to connect to iceberg-rest`, `S3 403 Forbidden`, `NoSuchBucket`.

**Kiểm tra theo thứ tự từ trong ra ngoài:**
```bash
docker compose ps minio iceberg-rest trino                           # 1. dịch vụ còn khoẻ?
docker compose exec airflow-scheduler curl -s http://iceberg-rest:8181/v1/config   # 2. catalog trả lời?
docker compose config | grep -E 'CATALOG_URI|CATALOG_WAREHOUSE'      # 3. đúng DB catalog và bucket?
docker compose logs --tail 50 trino | grep -iE 'error|denied'        # 4. Trino báo gì?
```

**Sửa theo lỗi:**

| Lỗi | Nguyên nhân thường gặp | Cách sửa |
|---|---|---|
| `Access Denied` | Đúng thiết kế: tài khoản dịch vụ chỉ được đọc `iceberg` | Xem `infrastructure/trino/etc/rules.json`. Không mở quyền ghi cho `superset_service` |
| `Authentication failed` | Mật khẩu trong `.env` lệch với `password.db` | Làm theo `docs/xac-thuc-trino.md` |
| `S3 403 Forbidden` | User `lakehouse-app` không có quyền trên bucket đang dùng | Thêm bucket vào `MINIO_APP_BUCKETS`, rồi chạy `docker compose up -d minio-init` |
| `NoSuchBucket` hoặc bảng rỗng | Catalog trỏ sai bucket (thường do file override) | Kiểm bước 3. Bucket chuẩn là `lakehouse` |
| `Catalog not found` | Trino khởi động khi chưa có file catalog | `docker compose up -d --force-recreate trino` |

---

## Sau khi sửa

1. Chạy lại `python infrastructure/scripts/platform_check.py`: phải đạt 13/13 PASS (mã thoát 0). Trên máy mới Oracle chưa có dữ liệu, nên mục 13 FAIL là đúng kỳ vọng (xem `docs/dung-may-moi.md` bước 7).
2. Chạy thử một pipeline: `docker compose exec airflow-scheduler airflow dags test customers_pipeline`.
3. Ghi lỗi mới vào `docs/tong-hop-loi-va-cach-fix.md` (báo DE) hoặc vào file này (lỗi hạ tầng).

<!-- HẾT `docs/platform/runbook-ha-tang.md` -->

---

<a id="tl-27"></a>

# [27] `docs/platform/runbook-xu-ly-lai.md`

_Sửa lần cuối: Trang 2026-12-09_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Runbook xử lý lại, lùi dữ liệu và phản ứng cảnh báo

> Dùng khi dữ liệu trong lakehouse **sai** hoặc **thiếu** mà cần sửa lại. Các lệnh vận hành hằng ngày (xem RAM, log, chạy bù) nằm ở [lenh-van-hanh-giam-sat.md](../lenh-van-hanh-giam-sat.md); file này chỉ nói chuyện "có sự cố thì làm gì".

## 0. Tra nhanh: gặp tình huống nào thì làm mục nào

| Tình huống | Làm | Mất dữ liệu? |
|---|---|---|
| Task Silver/Gold **fail** giữa chừng | [Mục 2](#2-pipeline-lỗi-giữa-chừng-không-cần-lùi-gì) — chỉ cần sửa lỗi rồi chạy lại | Không |
| Nguồn **sửa lại** dữ liệu của vài ngày đã nạp | [Mục 3](#3-nguồn-sửa-dữ-liệu-của-một-khoảng-ngày-đã-nạp) — xử lý lại khoảng ngày | Không |
| Một lô đã nạp **SUCCESS** nhưng dữ liệu sai (nguồn gửi nhầm, bug code) | [Mục 4](#4-lùi-một-lô-đã-nạp-sai) — lùi lô đó | Không (các lô sau tự nạp lại) |
| Sửa logic của **1 bảng Silver**, cần tính lại toàn bộ bảng | [Mục 5](#5-dựng-lại-toàn-bộ-một-bảng-silver) — dựng lại bảng | Không |
| Có **dòng lỗi** trong quarantine cần sửa | [Mục 6](#6-xử-lý-dòng-lỗi-trong-quarantine) | Không |
| Nhận **email cảnh báo** từ Superset | [Mục 7](#7-nhận-email-cảnh-báo-thì-làm-gì) | — |

---

## 1. Ba điều phải hiểu trước khi lùi bất cứ thứ gì

**1) Mốc nạp lấy từ chính bảng đích, không có bảng trạng thái riêng.**
Bronze lấy mốc = `max(updated_at)` / `max(_file_date)` trong Bronze; Silver = `max(_ingested_at)` trong Silver **và quarantine**; Gold fact = `max(_silver_updated_at)` trong fact.
→ Xoá hoặc lùi dữ liệu ở một bảng = **mốc của bảng đó tự lùi theo** → lần chạy sau **tự xử lý lại** phần đã bị lùi. Không phải sửa mốc bằng tay.

**2) Bronze chỉ ghi thêm, Silver/Gold thì MERGE.**
- Bronze: mỗi dòng mang `_batch_code` (= run id của Airflow) → **xoá đúng một lô** được, các lô khác không bị ảnh hưởng.
- Silver/Gold: một lô có thể *sửa* dòng cũ (SCD1 ghi đè, SCD2 đóng phiên bản) → không xoá theo lô được, phải **lùi snapshot** về trước lô đó.

**3) Hai cái bẫy khi lùi bằng tay** (pipeline tự rollback thì đã tránh sẵn, xem mục 2):

| Bẫy | Chuyện gì xảy ra | Cách tránh |
|---|---|---|
| **Mốc Silver tính cả quarantine** | Lùi `silver.sales` nhưng quarantine vẫn còn dòng lỗi của lô đó → mốc vẫn ở sau lô → lần chạy sau **bỏ qua** các dòng đúng của lô | Xoá dòng quarantine của đúng các bảng đã lùi, từ thời điểm lô bắt đầu (bước 4.4) |
| **Dim Gold chỉ upsert, không xoá** | Lùi Silver xong, dim Gold vẫn giữ khách/sản phẩm do lô sai tạo ra; fact Gold có mốc ở sau lô nên không nạp lại | Lùi **mọi bảng Gold có snapshot sau lô** về trước lô (bước 4.5) |

---

## Chuẩn bị chung (dùng cho mục 4–6)

**Hai cách chạy SQL** (tên bảng khác nhau tuỳ cách):

| Việc | Công cụ | Tên bảng | Đã kiểm chứng |
|---|---|---|---|
| **Đọc** (đếm, xem lô, xem quarantine) | Superset → SQL Lab, database "Trino - Iceberg" (chỉ đọc) | `iceberg.<namespace>.<bảng>`, lịch sử snapshot: `iceberg.silver."sales$history"` | Có (09/12) |
| **Ghi** (DELETE theo lô, lùi snapshot) | Spark: [chay_spark_sql.py](../../infrastructure/scripts/chay_spark_sql.py) | `lakehouse.<namespace>.<bảng>`, lịch sử snapshot: `lakehouse.silver.sales.history` | Có (diễn tập 09/12) |

Chạy file Spark SQL (các câu ngăn cách bằng dòng `---`; giờ trong Spark là **UTC**):
```powershell
docker cp infrastructure/scripts/chay_spark_sql.py airflow-scheduler:/tmp/chay_spark_sql.py
docker cp lui_lo.sql airflow-scheduler:/tmp/lui_lo.sql
docker exec airflow-scheduler spark-submit --master "local[2]" /tmp/chay_spark_sql.py /tmp/lui_lo.sql
```
Mỗi lần chạy mất khoảng 1–2 phút (khởi động Spark). Ghi bằng Trino (`CALL iceberg.system.rollback_to_snapshot(...)` với tài khoản `hocvien`) cũng được nhưng **chưa kiểm chứng** trên stack này.

**Dừng lịch chạy** trước khi lùi, để không có lượt nào chạy chen vào giữa:
```powershell
docker compose exec airflow-scheduler airflow dags pause full_pipeline_DAG
docker compose exec airflow-scheduler airflow dags list-runs -d full_pipeline_DAG --state running   # phải rỗng
```

**Tìm lô** (`batch_code`) và **thời điểm lô bắt đầu** (gọi là `T`, giờ UTC):
```sql
SELECT batch_code, min(started_at) AS bat_dau, max(ended_at) AS ket_thuc, count(*) AS so_job,
       sum(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS so_job_loi
FROM lakehouse.audit.etl_run_log
GROUP BY batch_code ORDER BY bat_dau DESC LIMIT 10
```
Lô của `full_pipeline_DAG` có `batch_code` = run id của DAG con, dạng `manual__<logical_date>` **kể cả lượt chạy theo lịch** (vd lượt @daily ngày 08/12 là `manual__2026-12-08T00:00:00+00:00`), chung cho cả Bronze, Silver, Gold.

**Bảng nào bị lô làm thay đổi**: bảng có snapshot sau `T`. Bảng SKIPPED (không có gì mới) thì không có snapshot, không cần lùi:
```sql
SELECT target_table, status, rows_written, snapshot_id
FROM lakehouse.audit.etl_run_log
WHERE batch_code = '<batch_code>' AND status = 'SUCCESS' AND rows_written > 0
```

**Snapshot đang dùng ngay trước `T`** của một bảng (vd `silver.sales`), đây là snapshot sẽ lùi về:
```sql
SELECT snapshot_id, made_current_at FROM lakehouse.silver.sales.history
WHERE made_current_at < TIMESTAMP '<T>' AND is_current_ancestor
ORDER BY made_current_at DESC LIMIT 1
```
⚠️ Dùng bảng **`.history`** với `is_current_ancestor`, **không** dùng `.snapshots` lọc theo `committed_at`. Bảng `.snapshots` còn giữ cả snapshot đã bị lùi bỏ trước đó: nếu bảng từng được lùi một lần, câu lọc theo `committed_at` sẽ chọn đúng snapshot của lô sai cũ và lùi về đó là **đưa dữ liệu sai trở lại** (diễn tập 09/12 đã gặp). Kiểm tra chéo: mã tìm được phải bằng `parent_id` của snapshot đầu tiên mà lô tạo ra.

---

## 2. Pipeline lỗi giữa chừng: không cần lùi gì

Silver và Gold **tự trả bảng về snapshot trước khi ghi** khi kiểm tra DQ fail hoặc khi ghi lỗi ([silver_runner.py](../../src/transform/silver_runner.py) bước 6–8, [gold_runner.py](../../src/serving/gold_runner.py)). Quarantine được ghi **sau cùng**, sau khi Silver đã qua kiểm tra, nên bẫy 1 không xảy ra. Bronze ghi một lần duy nhất (Iceberg commit nguyên tử): hoặc đủ, hoặc không có gì.

Việc cần làm:
1. Đọc lỗi: Airflow → task đỏ → Log; hoặc `SELECT target_table, error_message FROM iceberg.audit.etl_run_log WHERE status = 'FAILED' ORDER BY started_at DESC LIMIT 5`.
2. Sửa nguyên nhân (thiếu RAM, mất kết nối, dữ liệu vi phạm DQ-06/07/08…).
3. Airflow → task lỗi → **Clear** (chạy lại từ task đó), hoặc trigger lại `full_pipeline_DAG`. Mốc chưa đổi nên job đọc lại đúng phần chưa nạp.

## 3. Nguồn sửa dữ liệu của một khoảng ngày đã nạp

Đã có quy trình đầy đủ: [lenh-van-hanh-giam-sat.md mục 5](../lenh-van-hanh-giam-sat.md#5-chạy-bù--xử-lý-lại-một-khoảng-ngày-backfill). Tóm tắt: trigger `full_pipeline_DAG` kèm `from_date` / `to_date`; Bronze đọc lại khoảng ngày đó (ghi thêm, `load_mode = 'reload'`), Silver/Gold tự MERGE bản mới hơn.

Dùng mục này khi **dữ liệu mới đúng hơn dữ liệu cũ**. Nếu dữ liệu đã nạp là **rác** (cần xoá đi chứ không phải ghi đè) thì dùng mục 4.

## 4. Lùi một lô đã nạp sai

Vd: một lô nạp nhầm file CSV (sai đơn vị `quantity`, gửi nhầm ngày), hoặc một bug ở Silver làm sai một cột. Diễn tập 09/12 làm đúng kịch bản này với lô `manual__2026-12-09T15:48:33+00:00`.

| Bước | Làm gì | Vì sao |
|---|---|---|
| 4.0 | Dừng lịch chạy, tìm `batch_code` và `T` (phần Chuẩn bị) | Không để lượt khác chạy chen |
| 4.1 | Ghi lại số dòng hiện tại của các bảng sẽ đụng tới | Để so sau khi lùi |
| 4.2 | **Sửa nguồn trước** nếu lỗi nằm ở nguồn: CSV thì sửa / chuyển file sai ra khỏi `data/<bảng>/`; Oracle thì sửa dòng | Lùi xong, lần chạy sau sẽ đọc lại nguồn; nguồn còn sai thì nạp lại sai |
| 4.3 | **Bronze** (chỉ khi dữ liệu Bronze của lô là sai; bug ở Silver/Gold thì bỏ qua bước này): `DELETE FROM lakehouse.bronze.<bảng> WHERE _batch_code = '<batch_code>'` cho từng bảng Bronze có dòng của lô | Xoá đúng lô, mốc Bronze tự lùi về trước lô |
| 4.4 | **Silver**: với từng bảng Silver có snapshot sau `T`: `CALL lakehouse.system.rollback_to_snapshot('silver.<bảng>', <snapshot trước T>)`. **Quarantine**: `DELETE FROM lakehouse.quarantine.silver_rejects WHERE table_rejects IN ('<bảng>', ...) AND _quarantined_at >= TIMESTAMP '<T>'` | Bẫy 1: phải xoá dòng lỗi từ `T` để mốc Silver lùi theo |
| 4.5 | **Gold**: mọi bảng Gold có snapshot sau `T` (lô có dữ liệu master mới thì thường là cả 6 bảng), cùng lệnh `rollback_to_snapshot('gold.<bảng>', ...)` | Bẫy 2 |
| 4.6 | Kiểm tra: số dòng **và mốc** về đúng như trước lô (so với bước 4.1) | |
| 4.7 | Sửa nguyên nhân (code / nguồn), `airflow dags unpause full_pipeline_DAG`, trigger 1 lượt | Bronze đọc lại phần đã xoá, Silver/Gold xử lý lại |
| 4.8 | Sau lượt chạy: mọi task SUCCESS, `dq_check_results` của lô mới PASS, số dòng hợp lý | |

Ví dụ file `lui_lo.sql` đã dùng khi diễn tập (lô chỉ thêm dòng sales CSV, các bảng master SKIPPED):
```sql
DELETE FROM lakehouse.bronze.sales WHERE _batch_code = 'manual__2026-12-09T15:48:33+00:00'
---
CALL lakehouse.system.rollback_to_snapshot('silver.sales', 2227811559560115444)
---
DELETE FROM lakehouse.quarantine.silver_rejects
WHERE table_rejects IN ('sales') AND _quarantined_at >= TIMESTAMP '2026-12-09 15:49:12.119848'
---
CALL lakehouse.system.rollback_to_snapshot('gold.fact_sales', 2759760586113663190)
---
CALL lakehouse.system.rollback_to_snapshot('gold.agg_customer_segment', 603058416361531417)
```

Kiểm tra mốc sau bước 4.5 (phải nhỏ hơn `T`):
```sql
SELECT 'bronze.sales' AS bang, _source_system, max(_ingested_at) AS moc FROM lakehouse.bronze.sales GROUP BY _source_system
UNION ALL SELECT 'silver.sales', _source_system, max(_ingested_at) FROM lakehouse.silver.sales GROUP BY _source_system
UNION ALL SELECT 'quarantine.sales', _source_system, max(_ingested_at) FROM lakehouse.quarantine.silver_rejects WHERE table_rejects = 'sales' GROUP BY _source_system
UNION ALL SELECT 'gold.fact_sales', _source_system, max(_silver_updated_at) FROM lakehouse.gold.fact_sales GROUP BY _source_system
```

Lưu ý:
- **Lô sau lô sai** (nếu có) cũng bị lùi khỏi Silver/Gold, nhưng không mất: Bronze vẫn giữ chúng nên bước 4.7 nạp lại.
- **Không xoá** `audit.etl_run_log` và `audit.dq_check_results`: đó là lịch sử, lô sai vẫn phải còn dấu vết.
- Lùi nhầm thì vẫn cứu được: `rollback_to_snapshot` và `DELETE` chỉ tạo snapshot mới; snapshot cũ còn đến khi bị dọn (expire). Lùi lại về snapshot trước lúc mình lùi.
- Kiểm tra mã snapshot (câu SELECT trên `.history` ở phần Chuẩn bị) **trước** khi chạy `CALL`, đừng gộp chung một file: gõ nhầm mã là lùi nhầm bảng.

## 5. Dựng lại toàn bộ một bảng Silver

Dùng khi sửa logic `transform` / luật DQ của một bảng và muốn tính lại **từ đầu** trên toàn bộ Bronze (vd đổi cách chuẩn hoá `zip_code` của customers).

1. Dừng lịch chạy.
2. Bằng Spark: `DELETE FROM lakehouse.silver.<bảng>` và `DELETE FROM lakehouse.quarantine.silver_rejects WHERE table_rejects = '<bảng>'` → mốc Silver của bảng trống → lần chạy sau đọc **toàn bộ** Bronze của bảng đó. Bảng SCD2 dựng lại đủ lịch sử, vì Bronze giữ mọi phiên bản.
3. Gold:
   - Bảng master (customers / products / stores): `DELETE FROM lakehouse.gold.dim_<bảng>` (và `agg_customer_segment` nếu là customers). Dim chỉ upsert nên dòng cũ sai không tự mất.
   - `sales`: `DELETE FROM lakehouse.gold.fact_sales` và `agg_customer_segment`. Lưu ý BR-05: giá trong fact được chụp lúc dòng nạp lần đầu, dựng lại thì **mọi dòng chụp theo giá hiện tại** của sản phẩm. Chỉ muốn giữ giá cũ thì đừng xoá fact; khi đó fact tự MERGE các dòng Silver mới hơn.
4. Bỏ dừng, trigger `full_pipeline_DAG`. Bronze không có gì mới (SKIPPED), Silver đọc lại toàn bộ bảng đó, Gold dựng lại.
5. Kiểm tra số dòng Silver = số khoá (hoặc số phiên bản) mong đợi; DQ của lô PASS.

Khối lượng: sales khoảng 1 triệu dòng, chạy lại mất khoảng 20 phút; nên tắt Trino/Superset trong lúc chạy để dành RAM.

**Chưa diễn tập** (mục 4 và 6 đã diễn tập, mục này chưa).

## 6. Xử lý dòng lỗi trong quarantine

Dòng lỗi **không cần chạy lại tay**. Sửa ở nguồn thì pipeline tự lấy lại:

| Nguồn | Sửa thế nào | Vì sao pipeline nhận |
|---|---|---|
| Oracle | `UPDATE` dòng sai (kèm `updated_at = SYSTIMESTAMP`) | `updated_at` mới hơn mốc → Bronze nạp lại dòng → Silver xử lý |
| CSV | Thả file sửa mang **ngày mới** vào `data/<bảng>/` | File có ngày mới hơn mốc `_file_date` |

Sau lượt chạy kế tiếp, kiểm tra dòng lỗi **chưa được sửa** (vd sales; khoá của dòng lỗi lưu dạng JSON trong `_source_key`):
```sql
SELECT q._source_system, q._source_key, q._error_code, q._error_reason, q._quarantined_at
FROM iceberg.quarantine.silver_rejects q
WHERE q.table_rejects = 'sales'
  AND NOT EXISTS (
      SELECT 1 FROM iceberg.silver.sales s
      WHERE s._source_system = q._source_system
        AND s.order_number   = json_extract_scalar(q._source_key, '$.order_number')
        AND s.line_item      = CAST(json_extract_scalar(q._source_key, '$.line_item') AS integer)
        AND s._ingested_at   > q._ingested_at)
ORDER BY q._quarantined_at DESC;
```
Dòng đã sửa xong thì **không còn** trong kết quả (đã có bản đúng nạp sau). Cột `_retry_status` trong bảng luôn là `PENDING` (quarantine chỉ ghi thêm, không sửa), nên đừng dựa vào cột này.

## 7. Nhận email cảnh báo thì làm gì

3 cảnh báo chạy **08:00 hằng ngày** trên Superset (pipeline chạy 07:00), gửi email (môi trường hiện tại: Mailpit http://localhost:8025). Đã báo thì 23 giờ sau mới báo lại. SQL của từng cảnh báo ở [infrastructure/superset/canh_bao/](../../infrastructure/superset/canh_bao/), tạo bằng `python infrastructure/scripts/tao_canh_bao_superset.py --env-file .env`. Email có kèm bảng chi tiết (cột `vi_pham = true` là dòng gây báo động).

Vì sao đặt ở Superset mà không làm thêm task trong DAG: nếu Airflow dừng hoặc DAG bị pause thì task cảnh báo cũng không chạy, đúng lúc cần báo nhất. Superset tự chạy theo lịch riêng. Đổi lại, cần `superset`, `superset-worker`, `superset-beat`, `redis`, `trino` đang chạy.

### 7.1 `[DQ] Tỉ lệ dòng lỗi Silver vượt ngưỡng`
Một lô Silver có ≥ 1.000 dòng lỗi, hoặc > 1% với lô ≥ 1.000 dòng.
1. Xem email: bảng nào, lô nào, mã lỗi nào.
2. Phân loại:
   ```sql
   SELECT _error_code, _source_system, count(*) AS so_dong, min(_source_key) AS vd_khoa
   FROM iceberg.quarantine.silver_rejects
   WHERE _batch_code = '<lo_chay>' AND table_rejects = '<bang>'
   GROUP BY 1, 2 ORDER BY so_dong DESC;
   ```
3. Quyết định:
   - **Lỗi rải rác, đúng là dữ liệu sai ở nguồn** → báo bên nguồn sửa → [mục 6](#6-xử-lý-dòng-lỗi-trong-quarantine).
   - **Hầu hết lô dính cùng 1 mã lỗi** (vd toàn bộ DQ-05 vì bảng master chưa nạp, hoặc một luật viết sai) → lỗi hệ thống: sửa nguyên nhân, rồi [mục 4](#4-lùi-một-lô-đã-nạp-sai) (lùi lô) hoặc [mục 5](#5-dựng-lại-toàn-bộ-một-bảng-silver).

### 7.2 `[Freshness] Quá 26 giờ không có dữ liệu sales mới`
1. Pipeline có chạy không? Airflow → `full_pipeline_DAG` có lượt hôm nay không, có bị pause không.
2. Chạy nhưng đọc 0 dòng? `SELECT source_system, status, rows_read, started_at FROM iceberg.audit.etl_run_log WHERE target_table = 'lakehouse.bronze.sales' ORDER BY started_at DESC LIMIT 6`.
3. Nguồn có dữ liệu mới không? CSV: có file ngày mới trong `data/sales/` không. Oracle: `SELECT max("updated_at") FROM LAKEHOUSE.SALES`.
4. Pipeline không chạy → bật lại / chạy bù ([lenh-van-hanh-giam-sat.md mục 5](../lenh-van-hanh-giam-sat.md#5-chạy-bù--xử-lý-lại-một-khoảng-ngày-backfill)). Nguồn không gửi → liên hệ bên nguồn.

Môi trường thử: nguồn không đổ dữ liệu hằng ngày nên cảnh báo này sẽ kêu giữa các lần chạy thử. Tắt alert khi không cần: Superset → Settings → Alerts & reports → gạt Active.

### 7.3 `[Volume] Khối lượng nạp Bronze bất thường`
Lần nạp Bronze gần nhất < 50% hoặc > 200% trung bình 7 lần trước (cần ít nhất 3 lần để so).
- **Ít bất thường**: nguồn gửi thiếu (file cắt ngang, job xuất dữ liệu của nguồn lỗi). Kiểm tra số dòng file CSV / số dòng Oracle theo `updated_at` của ngày đó.
- **Nhiều bất thường**: nguồn gửi trùng hoặc gửi lại lịch sử. Kiểm tra trùng khoá trong lô:
  ```sql
  SELECT order_number, line_item, count(*) FROM iceberg.bronze.sales
  WHERE _batch_code = '<batch_code>' GROUP BY 1, 2 HAVING count(*) > 1 LIMIT 20;
  ```
- Dữ liệu đúng là nhiều / ít (khuyến mãi, ngày lễ) → không làm gì. Dữ liệu sai → [mục 4](#4-lùi-một-lô-đã-nạp-sai).

---

## 8. Diễn tập

**Đã diễn tập 09/12/2026 trên stack chính, đạt.** Biên bản: [bien-ban-dien-tap-xu-ly-lai.md](bien-ban-dien-tap-xu-ly-lai.md). Kịch bản đã làm:

| # | Bước | Kiểm chứng |
|---|---|---|
| 1 | Ghi số dòng các bảng Bronze/Silver/quarantine/Gold | Mốc ban đầu |
| 2 | Tạo lô sai: thả file CSV sales 100 dòng (quantity nhân 100, 2 dòng quantity = 0), chạy `full_pipeline_DAG` | Lô SUCCESS, dữ liệu sai đi tới Gold. Cảnh báo 7.3 chưa kêu vì chưa đủ 3 lần nạp trước để so (đúng thiết kế) |
| 3 | Lùi lô theo mục 4 | Số dòng về đúng mốc ban đầu; mốc < `T` |
| 4 | Sửa file, chạy lại | Số dòng = mốc ban đầu + lô đúng; DQ PASS |
| 5 | Mục 6: thả file CSV ngày mới chứa 2 dòng lỗi đã sửa, chạy lại | 2 dòng đó biến khỏi kết quả câu SQL mục 6 |
| 6 | Dọn dẹp: lùi 2 lô diễn tập cùng lúc theo mục 4 | Lakehouse về đúng mốc ban đầu |

Chưa diễn tập: mục 5 (dựng lại bảng), đường sửa dòng lỗi qua Oracle ở mục 6, và ghi bằng Trino.

<!-- HẾT `docs/platform/runbook-xu-ly-lai.md` -->

---

<a id="tl-28"></a>

# [28] `docs/platform/stack-thu.md`

_Sửa lần cuối: ngntrongnam24 2026-12-08_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Stack thử cô lập (`lakehouse_test`)

Dùng khi cần kiểm thử mà **không được đụng stack chính**: dựng mới từ một commit, chạy pipeline với dữ liệu giả, thử lỗi, thử khôi phục.

## 1. Stack thử tách khỏi stack chính ở đâu

| Thứ | Stack chính | Stack thử | Ai đảm bảo |
|---|---|---|---|
| Thư mục code | `C:\repo\Project_DE` | `C:\repo\Project_DE_test` (git worktree, đúng 1 commit) | `stack_thu.ps1 chuan-bi` |
| Tên project → volume, network | theo `.env` (hiện `projectde_clone_20261127`) | `lakehouse_test` (cố định bằng `name:` + `.env` thử) | `docker-compose.test.yml` |
| Tên container | `oracle-db`, `trino`, … | `t-oracle-db`, `t-trino`, … | `docker-compose.test.yml` |
| Cổng host | 1521, 8080–8088, 9000… | cộng 10000: 11521, 18080–18088, 19000… | `docker-compose.test.yml` (`!override`) |
| Bind mount (`backups/`, `logs/`, `.auth/`, `data/`) | trong thư mục chính | trong thư mục worktree | worktree riêng |
| Mật khẩu, khoá | `.env` thật | `.env` thử, sinh ngẫu nhiên, không in ra | `stack_thu.ps1 chuan-bi` |
| Chứng chỉ + tài khoản Trino | `.auth/` thật | `.auth/` riêng trong worktree | `stack_thu.ps1 chuan-bi` |
| Nơi nhận email | Mailpit chính (:8025) | Mailpit thử (:18025) | tên service `mailpit` trong mạng riêng |
| Dữ liệu nguồn | Oracle + CSV thật | **dữ liệu giả** từ `infrastructure/testdata/sinh_du_lieu_thu.py` | seed Oracle chỉ mount trong file override |

Cổng thử: Airflow http://localhost:18083 · Superset http://localhost:18088 · Trino https://localhost:18082 · Spark http://localhost:18080 · MinIO http://localhost:19001 · Mailpit http://localhost:18025.

## 2. Quy trình

```powershell
# 0. Máy 12 GB (WSL 8 GB) không đủ RAM chạy 2 stack -> dừng stack chính (dữ liệu giữ nguyên)
docker compose stop

# 1. Chuẩn bị: worktree + .env thử + dữ liệu giả + chứng chỉ/tài khoản Trino
.\infrastructure\scripts\stack_thu.ps1 chuan-bi -Commit <ma-commit-ban-giao>

# 2. Bật (build + 19 service). Script tự chặn nếu tên project không phải lakehouse_test
.\infrastructure\scripts\stack_thu.ps1 bat

# 3. Trong C:\repo\Project_DE_test: đăng ký Trino cho Superset, rồi nghiệm thu chỉ-đọc
cd C:\repo\Project_DE_test
python infrastructure\scripts\dang_ky_trino_superset.py --env-file .env
python infrastructure\scripts\platform_check.py --project lakehouse_test --env-file .env

# 4. Chạy pipeline (xem docs/dung-may-moi.md bước 10, nhưng ở cổng 18083), đối soát với
#    infrastructure\testdata\sinh-ra\ky_vong.json

# 5. Phép thử ghi + tiêm lỗi (chỉ chạy được trên project *_test)
python infrastructure\scripts\platform_check_ephemeral.py --project lakehouse_test --env-file .env

# 6. Dọn sạch rồi bật lại stack chính
cd C:\repo\Project_DE
.\infrastructure\scripts\stack_thu.ps1 tat
.\infrastructure\scripts\stack_thu.ps1 go-bo
docker compose start
```

## 3. Bộ dữ liệu giả

`sinh_du_lieu_thu.py` sinh dữ liệu **cố định** (cùng hạt giống ngẫu nhiên), nên số dòng kỳ vọng biết trước:

| Bảng | Oracle: bronze / silver / quarantine | CSV: bronze / silver / quarantine / bị loại do trùng |
|---|---|---|
| customers | 301 / 300 / 1 (DQ-01) | 202 / 200 / 1 (DQ-01) / 1 |
| stores | 21 / 20 / 1 (DQ-02) | 17 / 16 / 1 (DQ-01) / 0 |
| products | 102 / 100 / 2 (DQ-02, DQ-03) | 81 / 80 / 1 (DQ-01) / 0 |
| sales | 3003 / 3000 / 3 (DQ-02, DQ-05 ×2) | 2002 / 2000 / 2 (DQ-01, DQ-05) / 0 |

Tổng `quantity` dòng tốt: Oracle 9.084, CSV 5.997. Đợt 2 (`--dot2`): thêm 200 dòng sales Oracle (`oracle-dot2.sql`, chạy tay bằng sqlplus) và 150 dòng sales CSV (`data/sales/2026-12-02.csv`) để kiểm tra nạp tăng dần.

## 4. Giới hạn

- Chạy trên cùng máy với stack chính, nên **không** chứng minh được việc dựng trên máy thứ hai (khác hệ điều hành, khác bản Docker, mạng tải image).
- Dữ liệu giả nhỏ (~5.000 dòng sales), nên không đo được hiệu năng ở quy mô 1 triệu dòng của stack chính.
- Rollback: `stack_thu.ps1 tat` + `go-bo` xoá mọi thứ của stack thử. Stack chính không phụ thuộc vào file nào ở đây.

<!-- HẾT `docs/platform/stack-thu.md` -->

---

<a id="tl-29"></a>

# [29] `docs/platform/van-hanh-platform.md`

_Sửa lần cuối: Trang 2026-12-09_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Vận hành phần Data Platform

> Bản đồ toàn bộ hạ tầng (mỗi service để làm gì): [`ban-do-ha-tang.md`](ban-do-ha-tang.md). Xử lý lỗi: [`runbook-ha-tang.md`](runbook-ha-tang.md).
>
> Chủ sở hữu: Data Platform. Tài liệu chung `docs/lenh-van-hanh-giam-sat.md` do DE/DO quản lý. File này chỉ gồm thao tác vận hành của các thành phần Platform.

## 1. Bucket và DB catalog Iceberg (chốt 06/12/2026)

**Dùng bucket `lakehouse` với DB catalog `iceberg_catalog_lakehouse`**, đúng như cấu hình trong repo.

| | `lakehouse` (đang dùng) | `warehouse` (dự phòng, chỉ đọc) |
|---|---|---|
| Ai dùng | Repo, máy mọi thành viên, đề bài ("MinIO có bucket lakehouse") | Chỉ máy của Platform, qua file override ngoài repo, từ 27/11 đến 06/12 |
| DB catalog | `iceberg_catalog_lakehouse` | `iceberg_catalog` |
| Dữ liệu | Dựng lại ngày 06/12 bằng 4 pipeline của DE | Bản đúng mô hình mới ngày 05/12, cùng các namespace test |

Vì sao chọn `lakehouse`:
1. Code DE/DO **không ghi tên bucket nào**. Spark chỉ gọi catalog `lakehouse`, còn vị trí lưu do `iceberg-rest` quyết định (`CATALOG_WAREHOUSE`). Đổi bucket vì thế không phải sửa code của họ.
2. Ai clone repo về cũng chạy ra đúng cấu hình này, không phụ thuộc file riêng của một máy.
3. File override cũ còn **thay luôn** `spark-defaults.conf` và `iceberg.properties` của repo bằng bản cũ: ghi cứng mật khẩu root MinIO, tải jar qua Maven lúc chạy, không giới hạn RAM cho driver. Bỏ override thì cấu hình đã chốt của Platform mới thực sự có hiệu lực.

Bucket `warehouse` vẫn được giữ, vì hai lý do:
- `docs/healthcheck_all.py` của DO kiểm tra bucket này có tồn tại.
- Nó là bản dự phòng.

User ứng dụng `lakehouse-app` vẫn có quyền trên cả hai bucket (`MINIO_APP_BUCKETS=warehouse,lakehouse` trong `.env`) để quay lại được khi cần.

**Quay lại `warehouse`:** bỏ dấu `#` trước dòng `COMPOSE_FILE` trong `.env` (bản sao lưu ở `backups/env/`), rồi chạy `docker compose up -d --remove-orphans`.

Trước mọi thao tác sao lưu hoặc khôi phục, kiểm tra cấu hình đang có hiệu lực:

```bash
docker compose config | grep -E 'CATALOG_URI|CATALOG_WAREHOUSE'
```

Trong các lệnh bên dưới, `<DB catalog>` là tên DB lấy từ `CATALOG_URI`.

## 2. RAM: chuẩn theo máy yếu nhất của nhóm (12 GB)

### 2.1. Cấu hình WSL trên từng máy

Docker Desktop chạy trong WSL2. Mặc định WSL chỉ được dùng 50% RAM máy, nên máy 12 GB chỉ còn khoảng 6 GB cho Docker, **không đủ** chạy stack. Mỗi thành viên tạo file `C:\Users\<tên>\.wslconfig` theo quy tắc:

> **RAM cho WSL = tổng RAM máy − 4 GB** (để Windows còn chỗ chạy), **tối đa 12 GB**; swap 4 GB.

| RAM máy | `memory=` | `swap=` |
|---|---|---|
| 12 GB | `8GB` | `4GB` |
| 16 GB | `12GB` | `4GB` |
| 20 GB trở lên | `12GB` | `4GB` |

```ini
[wsl2]
memory=8GB
swap=4GB
```

Áp dụng theo thứ tự:
1. Quit Docker Desktop.
2. Chạy `wsl --shutdown`.
3. Mở lại Docker Desktop.
4. Kiểm tra bằng `docker info --format '{{.MemTotal}}'`.

Rollback: xoá file `.wslconfig`.

### 2.2. Số đo thật trên máy giả lập 12 GB (06/12/2026)

Điều kiện đo:
- WSL giới hạn 8 GB + 4 GB swap.
- Dựng lại **toàn bộ** 4 pipeline từ bảng rỗng: 1 triệu khách hàng, 550 nghìn dòng sales.
- Đo mỗi 5 giây.

| Service | Giới hạn (`mem_limit`) | Đỉnh đo được | Ghi chú |
|---|---|---|---|
| `spark-worker` | 3.5G | 2.8 GB | Executor 2 GB do DE đặt (`spark.executor.memory`), không đổi |
| `oracle-db` | 2.5G | 2.0 GB | Nguồn dữ liệu |
| `airflow-scheduler` | 3G | 1.8 GB | Chứa cả Spark driver 1 GB |
| `minio` | 1G | 0.9 GB | `GOMEMLIMIT=512MiB` |
| `trino` | 1.5G | 0.7 GB | Heap 1 GB (`jvm.config`), mỗi truy vấn tối đa 640 MB |
| `airflow-webserver` | 1.5G | 0.7 GB | 2 gunicorn worker |
| Superset (web, worker, beat) | 1.5G / 1G / 512M | 0.9 GB tổng | |
| `iceberg-rest` | 640M | 0.2 GB | Heap 384 MB |
| `spark-master` | 512M | 0.2 GB | `SPARK_DAEMON_MEMORY=256m` |
| Còn lại (Postgres, Valkey, Mailpit, proxy, backup) | | 0.15 GB | |

Kết quả:
- 4 pipeline `success`, chạy 29 phút (máy WSL 9.6 GB chạy 23 phút).
- Không container nào bị OOM hay khởi động lại.
- Lúc nặng nhất, máy còn 1.1 GB trống và dùng 3 GB swap.

**Máy 12 GB chạy được nhưng sát ngưỡng.** Vì phải dùng swap nên log có cảnh báo thật, không phải nhiễu (đo lại 08/12/2026, WSL 8 GB):
- `oracle-db`: `WARNING: Heavy swapping observed on system in last 5 mins` và `VKTM detected a time stall`.
- `trino`: `RemoteNodeMemory ... has not returned in ...s` (node chậm trả lời vì bị swap).

Lúc rảnh stack đã dùng khoảng 5.6 GB; khi job Spark chạy, executor 2 GB và driver 1 GB đẩy tổng lên quá 8 GB.
Vì vậy **cấu hình khuyến nghị là máy 16 GB trở lên (WSL 12 GB)**: tiêu chí "không cảnh báo" chỉ kiểm trên cấu hình này.
Máy 12 GB vẫn dùng được để học và demo, nhưng chấp nhận hai cảnh báo trên.

Khi chạy pipeline lớn mà không cần Superset, có thể tạm dừng Superset để có thêm khoảng 0.9 GB:

```bash
docker compose stop superset superset-worker superset-beat   # tạm dừng
docker compose start superset superset-worker superset-beat  # bật lại
```

Cảnh báo Alerts & Reports của DO cũng dừng trong thời gian đó.

### 2.3. Khi một service bị kill

Service vượt `mem_limit` thì chỉ service đó bị kill, rồi được `restart: unless-stopped` dựng lại.

```bash
# Container nào vừa bị kill vì vượt mem_limit? (true = OOM)
docker inspect -f '{{.Name}} OOMKilled={{.State.OOMKilled}} Restarts={{.RestartCount}}' $(docker ps -aq)
```

Nếu một service bị OOM lặp lại:
1. Tăng `mem_limit` của service đó. Với JVM thì tăng cả heap: Trino ở `jvm.config`, Spark ở `spark-defaults.conf`.
2. Chạy `docker compose up -d <service>`.

Về log:
- Log Docker tự xoay vòng 5 file × 10MB cho mỗi container (`x-logging`).
- Log task Airflow nằm ở `infrastructure/airflow/logs` và **chưa** tự dọn.

## 3. Tạo lại container an toàn

Spark chạy `deploy-mode client`, nên driver nằm trong `airflow-scheduler`. Tạo lại scheduler (đổi biến môi trường, đổi image) sẽ **giết job Spark đang chạy**. Trước khi tạo lại, kiểm tra không có DAG run nào đang chạy:

```bash
for d in customers_pipeline stores_pipeline products_pipeline sales_pipeline daily_report; do
  docker exec airflow-scheduler airflow dags list-runs -d $d --state running -o plain
done
docker compose up -d --build --remove-orphans
```

## 4. Lối đọc Trino cho DAG và script (HTTPS)

Mọi DAG hoặc script chạy trong Airflow muốn đọc Trino đều đi **một lối duy nhất**: HTTPS cổng 8443, có mật khẩu.
- Tài khoản: Connection `trino_default` (biến `AIRFLOW_CONN_TRINO_DEFAULT`), user `airflow_service`, chỉ đọc `iceberg`, không thấy `oracle`.
- Chứng chỉ để kiểm TLS: file ở đường dẫn `TRINO_CA_CERT`.
- Thư viện `trino` đã có sẵn trong image Airflow.
- Điều kiện: `.env` có `TRINO_AIRFLOW_PASSWORD` khớp mật khẩu `airflow_service` trong `password.db`.
- Mẫu code đang chạy thật: biến `TRINO_TRONG_CONTAINER` trong `infrastructure/scripts/platform_check.py` (mục 5–7 của script dùng lối này).

**Ngày 07/12/2026: đã gỡ `trino-proxy`.** Proxy là cầu nối HTTP không mật khẩu, chỉ phục vụ DAG `daily_report` của DataOps.
- Lý do gỡ: đề bài không yêu cầu báo cáo email tự động; Superset Alerts & Reports đã gửi báo cáo; bớt một đường HTTP không mật khẩu và bớt một nơi giữ mật khẩu `airflow_service`.
- `daily_report` vẫn nằm trong repo và **đang tắt**. Nếu bật lên khi chưa chuyển sang HTTPS thì DAG sẽ lỗi. DataOps có thể bỏ DAG này hoặc chuyển sang lối HTTPS ở trên.
- Rollback: `git revert` commit gỡ proxy, rồi `docker compose up -d`.

## 5. Sao lưu & khôi phục

### Có gì được sao lưu

| Thành phần | Cơ chế | Giữ bao lâu | Ở đâu |
|---|---|---|---|
| Postgres: **mọi database** (catalog Iceberg, `airflow`, `superset`, …) và role | Service `pg-backup` chạy `pg_dump -Fc` mỗi 24h. Đặt `BACKUP_DATABASES` nếu muốn giới hạn | 14 ngày (`BACKUP_RETENTION_DAYS`) | `./backups/postgres/<UTC timestamp>/` trên host; vẫn còn khi chạy `down -v` |
| File dữ liệu và metadata Iceberg trên MinIO | Versioning bucket (`minio-init`) | Bản cũ giữ 7 ngày (ILM) | Trong MinIO |
| Lịch sử bảng | Snapshot Iceberg | Giữ toàn bộ (chưa có job dọn) | Trong bảng |
| **Oracle nguồn (schema `LAKEHOUSE`)** | **Không có sao lưu tự động.** Người giữ dữ liệu thật (DE) tự chạy `expdp`, xem mục "Sao lưu Oracle nguồn" ngay dưới | Tuỳ người giữ | Máy của người giữ dữ liệu |

### Sao lưu Oracle nguồn (Data Pump), làm trên máy đang giữ dữ liệu thật

Nhóm chốt **phương án C** ngày 08/12/2026: dữ liệu Oracle thật chỉ nằm trên máy DE; máy khác dùng dữ liệu mẫu hoặc stack thử (`docs/dung-may-moi.md` bước 9). Volume `oracle_data` mất là mất nguồn, nên phải có bản dump để khôi phục.

Các lệnh dưới đây dùng xác thực hệ điều hành (`/ as sysdba` cùng `ORACLE_PDB_SID=XEPDB1`), nên **không gõ mật khẩu vào lệnh** và mật khẩu không lọt vào lịch sử shell. Đã chạy thử trên stack thử ngày 08/12/2026: xuất 4 bảng, 3.425 dòng, mất 91 giây; nhập lại vào schema tạm đủ cả 4 bảng.

```bash
# 1. Xuất (DB vẫn chạy, chỉ đọc). File nằm trong thư mục DATA_PUMP_DIR của PDB.
docker compose exec -T -e ORACLE_PDB_SID=XEPDB1 oracle-db bash -c \
  'expdp \"/ as sysdba\" schemas=LAKEHOUSE directory=DATA_PUMP_DIR dumpfile=lakehouse_src.dmp logfile=lakehouse_src_exp.log reuse_dumpfiles=yes'
# 2. Chép ra máy, ghi checksum
F=$(docker compose exec -T oracle-db bash -c 'ls /opt/oracle/admin/XE/dpdump/*/lakehouse_src.dmp')
docker compose cp "oracle-db:$F" backups/oracle/lakehouse_src_$(date +%Y%m%d).dmp
sha256sum backups/oracle/lakehouse_src_*.dmp
```

Diễn tập khôi phục, không đụng dữ liệu thật: nhập vào một schema tạm, đếm dòng, rồi xoá schema tạm.

```bash
docker compose exec -T -e ORACLE_PDB_SID=XEPDB1 oracle-db bash -c \
  'impdp \"/ as sysdba\" directory=DATA_PUMP_DIR dumpfile=lakehouse_src.dmp remap_schema=LAKEHOUSE:LAKEHOUSE_KIEMTRA'
# so số dòng "imported" với "exported" của bước xuất, rồi:
docker compose exec -T -e ORACLE_PDB_SID=XEPDB1 oracle-db bash -c 'echo "drop user lakehouse_kiemtra cascade;" | sqlplus -s / as sysdba'
```

Khôi phục thật lên một Oracle **mới, còn trống** (máy khác, hoặc sau khi mất volume): chép file vào thư mục `DATA_PUMP_DIR` bằng `docker compose cp`, rồi chạy lại lệnh `impdp` ở trên nhưng **bỏ** `remap_schema`. User `LAKEHOUSE` đã được image tạo sẵn, nên `impdp` báo `ORA-31684: Object type USER ... already exists`. Lỗi này bỏ qua được.

> File dump chứa toàn bộ dữ liệu nguồn, trong đó có PII của khách hàng. `backups/` nằm trong `.gitignore`. Không chép file dump lên nơi công khai.

```bash
docker compose ps pg-backup            # healthy = có bản sao lưu thành công trong 36h qua
ls backups/postgres                    # thư mục *.partial là bản đang chạy hoặc bị lỗi
docker compose logs --tail 20 pg-backup
```

> File dump chứa dữ liệu và hash mật khẩu role, không được chép lên nơi công khai. `backups/` nằm trong `.gitignore`.

### Diễn tập khôi phục (không đụng DB thật), nên làm hằng tháng

```bash
TS=<thư mục trong backups/postgres>
DB=<DB catalog>
docker compose cp backups/postgres/$TS/$DB.dump postgres:/tmp/restore.dump
docker compose exec -T postgres psql -U postgres -c "DROP DATABASE IF EXISTS restore_drill" -c "CREATE DATABASE restore_drill"
docker compose exec -T postgres pg_restore -U postgres -d restore_drill --no-owner /tmp/restore.dump
docker compose exec -T postgres psql -U postgres -d restore_drill -c "SELECT table_namespace, count(*) FROM iceberg_tables GROUP BY 1"
docker compose exec -T postgres psql -U postgres -c "DROP DATABASE restore_drill"
```

Kết quả đúng: có đủ các namespace `bronze`, `silver`, `quarantine`, `gold`, `audit`, với số bảng như hệ thống đang chạy.

### Khôi phục catalog Iceberg thật (khi DB catalog hỏng hoặc bị xoá)

```bash
# 1. Dừng mọi thứ ghi vào catalog (kiểm tra không có DAG đang chạy, xem mục 3)
docker compose stop airflow-scheduler airflow-webserver trino iceberg-rest superset superset-worker superset-beat
# 2. Nạp lại DB catalog từ bản sao lưu
TS=<thư mục trong backups/postgres>
DB=<DB catalog>
docker compose cp backups/postgres/$TS/$DB.dump postgres:/tmp/restore.dump
docker compose exec -T postgres pg_restore -U postgres -d $DB --clean --if-exists --no-owner --role=iceberg /tmp/restore.dump
# 3. Bật lại
docker compose up -d
```

Sau khi khôi phục:
- Catalog trỏ về trạng thái tại lúc sao lưu.
- Watermark được tính từ chính bảng, nên **trigger lại các pipeline là nạp bù đủ**.
- Nếu file metadata mà bản sao lưu trỏ tới đã bị ghi đè trên MinIO, lấy lại bản cũ bằng `mc ls --versions` và `mc undo` trước khi bật Trino.

DB `airflow` và `superset` khôi phục theo cách tương tự: dừng service tương ứng, rồi thay tên DB.

### Rollback cơ chế sao lưu

- `docker compose stop pg-backup`. Thao tác này không ảnh hưởng dữ liệu.
- Tắt versioning: `mc version suspend local/<bucket>` và `mc ilm rule rm --all --force local/<bucket>`.

## 6. Cảnh báo về namespace legacy

Các bảng theo mô hình dữ liệu cũ được đổi tên (không xoá) để giữ lại:
- Bucket `lakehouse` (đang dùng): `lakehouse.legacy_20261206.<layer>_<bảng>`, gồm 21 bảng, làm ngày 06/12.
- Bucket `lakehouse`: `lakehouse.legacy_20261206b.<layer>_<bảng>`, gồm 14 bảng mô hình mới, cất lại trước lần thử máy 12 GB ngày 06/12.
- Bucket `warehouse` (dự phòng): `legacy_20261205`, làm ngày 05/12.

Các bảng legacy **dùng chung đường dẫn file** với bảng mới trên MinIO.

- **Không chạy `remove_orphan_files`** trên bucket warehouse khi còn giữ các bảng legacy, vì thao tác này sẽ xoá file của bảng kia.
- Khi chắc chắn không cần nữa, dọn bằng `DROP TABLE lakehouse.legacy_20261205.<bảng> PURGE`. Lệnh này chỉ xoá file mà metadata của chính bảng đó tham chiếu.

## 7. Đánh giá image (06/12/2026)

Tiêu chí chọn image:
- Nguồn gốc rõ ràng, còn được vá lỗi bảo mật.
- Đủ tính năng.
- Không ảnh hưởng code DE/DO.

| Image | Tình trạng | Quyết định | Lý do |
|---|---|---|---|
| `bitnamilegacy/minio:2025.4.22` | Không còn được vá | **Giữ, có ghi rủi ro** | MinIO Community Edition đã dừng phát hành image từ 10/2025 và lưu trữ repo từ 04/2026. Thay thế (SeaweedFS, Garage, RustFS, fork `pgsty/silo`) phải chuyển dữ liệu và **làm hỏng `docs/healthcheck_all.py` của DO**, vì script này gọi `mc` trong container `minio`. MinIO chỉ mở cổng trên `127.0.0.1`, đã tách user ứng dụng. Ghi vào báo cáo là việc phải làm khi lên production |
| `tabulario/iceberg-rest:1.6.0` | Không còn cập nhật | **Giữ** | Bản chính thức `apache/iceberg-rest-fixture` là image dùng cho kiểm thử và **không có driver PostgreSQL** (apache/iceberg#14802). Chuyển sang Polaris, Lakekeeper hoặc Nessie phải chuyển catalog, rủi ro cao trước hạn 12/12. Image không mở cổng ra ngoài; khớp client Iceberg 1.6.1 của DE |
| `lakehouse-superset:3.1.0` | Hết hỗ trợ | **Giữ** | Nâng lên 4.x/5.x có thể làm hỏng `setup_alerts_reports.py` và `ops_dashboard.py` của DO |
| `trinodb/trino:455` | Cũ nhưng là image chính thức | Giữ | Hoạt động ổn, đã có TLS, mật khẩu và phân quyền |
| `postgres:16.16-alpine`, `valkey/valkey:8.1.9-alpine`, `nginx:1.28.3-alpine`, `axllent/mailpit:v1.34.1` | Image chính thức, có cố định phiên bản | Giữ | |
| `gvenzl/oracle-xe:21-slim` | Image cộng đồng phổ biến | Giữ | Nguồn dữ liệu của DE |
| `lakehouse-spark`, `lakehouse-airflow` | Tự build, jar kiểm SHA-256 | Giữ | Xem `bo-image-da-chot.md` |

Nguồn tham khảo:
- MinIO: https://vonng.com/en/db/minio-is-dead/ và https://www.stablebuild.com/blog/minio-images-disappeared-from-docker-hub
- Iceberg REST fixture: https://github.com/apache/iceberg/issues/14802

## 8. Chống phình dữ liệu khi dùng lâu dài

| Thứ có thể phình | Cơ chế dọn | Tự động? | Giữ bao lâu |
|---|---|---|---|
| Log task Airflow (`infrastructure/airflow/logs`) | Service `airflow-log-cleanup`: chạy 1 lần rồi thoát, **không tốn RAM** | Mỗi lần `docker compose up -d`; chạy tay: `docker compose run --rm airflow-log-cleanup` | 30 ngày (`AIRFLOW_LOG_RETENTION_DAYS`) |
| Log container Docker | `x-logging` trong compose | Có | 5 file × 10 MB mỗi container |
| Bản sao lưu Postgres | `pg-backup` | Có | 14 ngày |
| Bản cũ của object trên MinIO | Versioning + ILM (`minio-init`) | Có | 7 ngày |
| Thư mục tạm của Spark worker | `spark.worker.cleanup` | Có | 24 giờ |
| Build cache Docker | `docker builder prune` | Không, chạy tay khi đĩa đầy | — |
| Bảng metadata Airflow (lịch sử chạy) | `docker compose exec airflow-scheduler airflow db clean --clean-before-timestamp <ngày> --yes` | Không, chạy tay vài tháng một lần | Tuỳ chọn |
| Snapshot và file nhỏ của bảng Iceberg | `expire_snapshots`, `rewrite_data_files` | **Chưa có**; việc của DE (đã bàn giao) | — |
| Bảng legacy (`legacy_20261206`, `legacy_20261206b`) | `DROP TABLE ... PURGE` (xem mục 6) | Không; chỉ làm khi nhóm chắc chắn không cần | — |

Theo dõi: `python infrastructure/scripts/platform_check.py`, mục 10, báo FAIL khi log Airflow vượt 1 GB.

Log kiểm thử của DataOps (`tests/dataops_task1/logs`) **không** được gắn vào `airflow-log-cleanup`, nên không bao giờ bị xoá.

<!-- HẾT `docs/platform/van-hanh-platform.md` -->

---

<a id="tl-30"></a>

# [30] `docs/review/danh-gia-ha-tang-2026-12.md`

_Sửa lần cuối: ngntrongnam24 2026-12-06_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Đánh giá hạ tầng Lakehouse — 12/2026

> Phạm vi: `docker-compose.yml`, `.env.example`, 3 Dockerfile, `infrastructure/{spark,trino,postgres,superset,airflow}`, DAG + plugin Airflow, code pipeline `src/` (bronze/silver/gold, `common/`), DDL `src/sql/ddl`, test và tài liệu.
> Ngày đánh giá: 05/12/2026, nhánh `ngntrongnam`. Kết quả gồm bảng điểm, các phát hiện kèm vị trí trong code, kịch bản sự cố production và lộ trình sửa. Mỗi mục sửa đều ghi cách rollback.

## 1. Kết luận nhanh

- **Điểm hiện tại: 5.7 / 10.** Hệ thống phù hợp cho lab và môi trường dev. Chưa nên đưa lên production.
- **Điểm sau khi sửa P0 (mục 4): khoảng 6.4 / 10.** Năm mục P0 đã được sửa trong commit `513257f` → `617cd95`. Code và test local đã chạy đúng. Phần chạy thử trên Docker vẫn chờ kiểm chứng, xem mục 7.
- **Điểm sau đợt 2 (P1-2, P1-3, P1-6, P1-7): khoảng 6.8 / 10.** Sửa trong commit `5460201` → `f8b049c`.
- Điểm mạnh: pipeline cấu hình bằng YAML + DDL, có nhật ký chạy (`audit.etl_run_log`) và kết quả DQ (`audit.dq_check_results`). Mỗi job tự rollback snapshot khi lỗi. Port chỉ mở trên `127.0.0.1`. Mật khẩu đã được đưa ra khỏi file config. Trino có TLS và đăng nhập bằng mật khẩu.
- Điểm yếu lớn: chưa có bảo trì bảng Iceberg, chưa có sao lưu, Trino chưa phân quyền (cả 3 mục đã sửa). Còn lại: dùng chung khoá root của MinIO, các service nội bộ (REST, Spark, Redis) không có xác thực, chưa giới hạn tài nguyên, chưa có CI.

## 2. Tiêu chí và thang điểm

Mỗi tiêu chí được chấm từ 1 đến 10, sau đó nhân với trọng số.
Cách quy đổi tổng điểm: **≥ 8.5** sẵn sàng production · **7 – 8.4** dùng production có điều kiện · **5 – 6.9** staging/lab · **< 5** cần làm lại.

| # | Tiêu chí | Trọng số | Câu hỏi kiểm tra | Hiện tại | Sau P0 | Sau đợt 2 |
|---|---|---|---|---|---|---|
| 1 | Bảo mật | 20% | Mật khẩu có nằm ngoài git không? Service có xác thực và phân quyền không? Tài khoản có đúng quyền tối thiểu không? Image còn được vá lỗi không? Mạng có được tách không? | 5.5 | 6.5 | 7.0 |
| 2 | Độ tin cậy & phục hồi | 20% | Có backup và đã thử khôi phục chưa? Job có idempotent và rollback được không? Hệ thống có phụ thuộc bên ngoài lúc chạy không? Có healthcheck không? | 5.0 | 7.0 | 7.5 |
| 3 | Vận hành & quan sát (DataOps) | 15% | Có nhật ký chạy, chỉ số DQ, cảnh báo nhiều kênh, metrics, log có giới hạn kích thước, runbook không? | 6.0 | 6.5 | 7.0 |
| 4 | Hiệu năng & tài nguyên | 15% | Có giới hạn RAM/CPU không? Cấu hình Spark có hợp lý không? Có cắt bớt partition khi MERGE không? Lịch chạy và pool có hợp lý không? | 5.0 | 5.0 | 5.5 |
| 5 | Code & cấu hình sạch | 10% | Có cấu hình bằng file, dễ đọc, tránh code giòn, không có file rác không? | 7.5 | 7.5 | 7.5 |
| 6 | Dữ liệu đúng & idempotent | 10% | Watermark có đúng không? Dữ liệu đến muộn, xoá cứng, dữ liệu trùng, quarantine được xử lý ra sao? | 6.5 | 6.5 | 6.5 |
| 7 | Test & CI/CD | 5% | Có unit/integration test, test import DAG, pipeline CI, quét bảo mật không? | 4.0 | 4.5 | 4.5 |
| 8 | Tài liệu & trải nghiệm DE | 5% | Runbook có khớp với code không? Tài liệu có được theo dõi trong git không? | 7.0 | 7.5 | 7.5 |
| | **Tổng có trọng số** | | | **5.7** | **≈ 6.4** | **≈ 6.8** |

## 3. Điểm làm tốt (giữ nguyên)

- Port chỉ mở trên `127.0.0.1`. Spark master 7077 và Iceberg REST 8181 không được mở ra ngoài (`docker-compose.yml`, commit `f08f6b7`).
- Mật khẩu đọc từ `.env` hoặc `${ENV:...}` (`infrastructure/trino/etc/catalog/*.properties`). Mật khẩu Airflow DB được mã hoá URL (`infrastructure/airflow/config/render_db_conn.py`).
- Trino có TLS, đăng nhập mật khẩu bằng bcrypt cost 10, và shared secret nội bộ (`infrastructure/trino/init-auth.sh`, `etc/config.properties`).
- Watermark tính riêng cho từng nguồn và tính cả bảng Quarantine, nên dòng lỗi không bị đọc lại (`src/common/watermark.py:30`).
- Silver/Gold tự rollback về snapshot cũ khi ghi hoặc kiểm tra DQ thất bại (`src/transform/silver_runner.py:232`). Nhật ký luôn được ghi trong `finally` (`silver_runner.py`, `gold_runner.py`, `bronze_ingestor.py`).
- Pool `spark` chỉ có 1 slot, nên các lần commit Iceberg không chạy chồng lên nhau. `max_active_runs=1`. Hai nguồn của một bảng Bronze ghi nối tiếp nhau.
- Có unit test Spark local trên InMemoryCatalog, không cần Docker.

## 4. Phát hiện và trạng thái

Mức độ: **P0** là nghiêm trọng, sửa ngay. **P1** là bảo mật và vận hành. **P2** là hiệu năng và độ đúng của dữ liệu. **P3** là dọn dẹp và CI.

### P0 — đã sửa trong đợt này

| ID | Phát hiện | Bằng chứng | Đã sửa | Rollback |
|---|---|---|---|---|
| P0-1 | DAG `daily_report` luôn lỗi. DAG gửi SQL tới `http://trino:8080` chỉ kèm `X-Trino-User`. Nhưng Trino bật `authentication.type=PASSWORD` và `allow-insecure-over-http=false`, nên từ chối truy vấn qua HTTP. | `daily_report_dag.py` (bản cũ, dòng 25 và 71). `docs/xac-thuc-trino.md` dòng 104 xác nhận truy vấn qua HTTP bị từ chối. | Commit `513257f`: dùng `trino` client qua `https://trino:8443`. Đăng nhập bằng tài khoản `airflow_service`, mật khẩu lấy từ Connection `trino_default` (biến `TRINO_AIRFLOW_PASSWORD`). Container chỉ mount CA công khai (`.auth/public/ca.crt`), không mount `password.db`. | `git revert 513257f` + `up -d --build airflow-scheduler airflow-webserver` |
| P0-2 | Trino không phân quyền. Mọi tài khoản đăng nhập đều có toàn quyền trên catalog `oracle`, tức là ghi hoặc xoá được bảng của DB nguồn. | Không có `access-control.properties`. | Commit `085b1b2`: thêm `etc/rules.json`. `oracle` chỉ đọc. `superset_service` và `airflow_service` chỉ đọc `iceberg` và không thấy `oracle`. | Xoá `etc/access-control.properties` rồi `restart trino` |
| P0-3 | Không có bảo trì Iceberg (expire, compaction, rewrite manifests). Mỗi lần MERGE sinh thêm snapshot và file nhỏ, nên MinIO đầy dần và truy vấn chậm dần. | Tìm `expire_snapshots`, `rewrite_data_files` trong repo không ra kết quả nào. | Commit `236ca55`: thêm `src/maintenance/iceberg_maintenance.py` và DAG `iceberg_maintenance` (Chủ nhật 03:00 giờ VN, pool spark). Snapshot giữ 7 ngày, tối thiểu 5 bản. DDL thêm `write.metadata.delete-after-commit.enabled` và `previous-versions-max=50`. Có 4 test mới. | Tắt DAG. Gỡ thuộc tính bằng `ALTER TABLE … UNSET TBLPROPERTIES` |
| P0-4 | Không có backup. Một Postgres chứa cả **catalog Iceberg** (mất DB này là mất toàn bộ lakehouse), Airflow và Superset. MinIO không bật versioning. | `docker-compose.yml` không có service backup nào. | Commit `775262b`: service `pg-backup` chạy `pg_dump -Fc` mỗi 24h ra `./backups/postgres` (giữ 14 ngày, báo unhealthy nếu quá 36h). `minio-init` bật versioning + ILM giữ bản cũ 7 ngày. Runbook diễn tập và khôi phục ở `docs/platform/van-hanh-platform.md` mục 5. | `stop pg-backup`. `mc version suspend` |
| P0-5 | Job phụ thuộc Internet lúc chạy. `spark.jars.packages` tải jar từ Maven ở lần submit đầu (đã từng gặp lỗi #5 trong `tong-hop-loi-va-cach-fix.md`). | `spark-defaults.conf` (bản cũ, dòng 22–24) | Commit `617cd95`: tải jar lúc build image Airflow, kiểm tra SHA-256, nạp qua `spark.jars`. Driver tự gửi jar cho executor. | Lấy lại 2 dòng cũ (đã ghi sẵn trong comment `spark-defaults.conf`) rồi rebuild image Airflow |

**Đánh giá ảnh hưởng của thay đổi DDL (CLAUDE.md mục 2):** chỉ thêm TBLPROPERTIES về metadata, không đổi cột hay partition. `common/ddl.py::_sync_properties` sẽ `ALTER` các bảng đã có ở lần chạy kế tiếp. Thao tác này idempotent và không ghi lại dữ liệu. Toàn bộ 41 test đều pass. Ảnh hưởng phụ: time travel và `rollback_to_snapshot` chỉ còn dùng được trong 7 ngày. Các `snapshot_id` cũ hơn ghi trong `audit.etl_run_log` có thể không còn tồn tại.

### P1 — đã sửa trong đợt 2

| ID | Phát hiện | Đã sửa | Rollback |
|---|---|---|---|
| P1-2 | Fernet key mặc định để trống, nên Connection và mật khẩu SMTP nằm dạng rõ trong Postgres (`docker-compose.yml:35`) | Commit `5460201`: `${AIRFLOW__CORE__FERNET_KEY:?…}`, Compose báo lỗi nếu `.env` thiếu khoá. `.env.example`, README, `dung-may-moi.md` hướng dẫn sinh và đổi khoá | `git revert 5460201` |
| P1-3 | Mật khẩu admin Airflow và Superset được Compose chèn nguyên văn vào script `bash -c` của `airflow-init`/`superset-init`. Đoạn `\|\| true` che mất lỗi tạo user | Commit `ef794b7`: mật khẩu đi qua `environment`, script đọc bằng `$$VAR`. `airflow-init` kiểm tra admin đã có thay cho `\|\| true`. Lưu ý: ai có quyền Docker vẫn đọc được biến môi trường qua `docker inspect`. Muốn kín hẳn phải dùng Docker secrets | `git revert ef794b7` |
| P1-6 | Thiếu healthcheck cho `airflow-scheduler`, `spark-*`, `superset`, `redis`. `superset-worker`/`superset-beat` **luôn unhealthy** vì thừa hưởng HEALTHCHECK của image (gọi webserver :8088). `spark-worker` có `depends_on` không có `condition` | Commit `1d13097`: thêm healthcheck (đã chạy thử từng lệnh trong container đang chạy). Celery dùng `inspect ping` và `kill -0` pidfile. `depends_on` chờ `service_healthy`. Trino giữ HEALTHCHECK có sẵn của image | `git revert 1d13097` |
| P1-7 | Không giới hạn RAM, log Docker không xoay vòng | Commit `f8b049c`: `mem_limit` theo mức đo thực tế + dự phòng (scheduler 3G vì chứa Spark driver), `spark.driver.memory=1g`, log `json-file` 10MB × 5. Runbook kiểm tra `OOMKilled`. **Chưa làm:** dọn log task Airflow trong `infrastructure/airflow/logs` (`airflow db clean` + xoá log > 30 ngày), giới hạn CPU | `git revert f8b049c`, hoặc tăng `mem_limit` của service bị OOM |

### P1 — bảo mật & vận hành (lộ trình còn lại)

| ID | Phát hiện | Vị trí | Đề xuất | Rollback |
|---|---|---|---|---|
| P1-1 | Airflow, Spark, Trino và REST đều dùng chung root key của MinIO | `docker-compose.yml:13-16` (`x-s3-env`) | Tạo user và policy riêng: Spark/REST được đọc ghi `lakehouse/*`, Trino chỉ đọc (trừ khi cần xoá bảng qua Trino) | Giữ root key trong `.env` cho đến khi kiểm chứng xong |
| P1-4 | Image: `axllent/mailpit:latest` chưa pin phiên bản. `bitnamilegacy/minio` không còn được vá. `tabulario/iceberg-rest:1.6.0` đã ngừng phát triển. Superset 3.1.0 đã hết hỗ trợ. Redis không có mật khẩu. | `docker-compose.yml:114,210,377,408`, `infrastructure/superset/Dockerfile` | Pin digest cho mọi image. Chuyển sang image MinIO đang được duy trì. Dùng `apache/iceberg-rest-fixture` hoặc Lakekeeper/Polaris (có xác thực). Lên Superset ≥ 4.1. Bật `requirepass` cho Redis. | Đổi lại tag cũ |
| P1-5 | Mạng phẳng. REST catalog và Spark standalone không xác thực, nên ai vào được `lakehouse_net` cũng ghi được mọi bảng | `docker-compose.yml:1-3` | Tách `data_net` (Oracle, MinIO, REST, Spark, Airflow, Trino) và `bi_net` (Superset, Redis, Trino). Bật `spark.authenticate` | revert |
| P1-8 | Thiếu khả năng quan sát Spark. Telegram/Slack (`common/alerting.py`) chưa được nối vào các DAG pipeline (DAG chỉ gửi email). Ghi audit lỗi thì chỉ ghi log rồi bỏ qua. | `plugins/dag_common.py:71`, `src/common/run_audit.py:130` | Bật `spark.eventLog` + Spark History Server. Thêm `notify_task_failure` vào `DAG_ARGS`. Gửi cảnh báo khi flush audit thất bại | revert |
| P1-9 | Chứng chỉ Trino có hạn 365 ngày nhưng chưa có quy trình gia hạn | `infrastructure/trino/init-auth.sh` | Thêm kiểm tra hạn chứng chỉ vào `docs/healthcheck_all.py` (cảnh báo trước 30 ngày) và viết runbook gia hạn | — |
| P1-10 | `superset_config.py` bật `ENABLE_TEMPLATE_PROCESSING` (Jinja trong SQL) và để `SECRET_KEY` mặc định nếu `.env` không đổi | `superset_config.py:6,14` | Dừng khởi động nếu `SECRET_KEY` rỗng hoặc vẫn là `change_me…`. Chỉ bật Jinja nếu thật sự cần | revert |

### P2 — hiệu năng & dữ liệu đúng (lộ trình)

| ID | Phát hiện | Vị trí | Đề xuất |
|---|---|---|---|
| P2-1 | Driver Spark (deploy-mode client) chạy ngay trong container `airflow-scheduler`. Job lớn (silver.sales khoảng 10 triệu dòng) có thể làm hết RAM và kéo sập scheduler theo. | `plugins/dag_common.py:84` | ~~Đặt `spark.driver.memory=1g` và giới hạn RAM container~~ (đã làm ở P1-7). Còn lại: tách worker Airflow hoặc chạy cluster mode |
| P2-2 | `spark.sql.shuffle.partitions` để mặc định 200 trong khi cluster chỉ có 2 core | `spark-defaults.conf` | Đặt 8–16 và giữ AQE `coalescePartitions` |
| P2-3 | MERGE chỉ có `ON key`, không lọc partition, nên quét toàn bộ `silver.sales`/`fact_sales` theo kiểu copy-on-write | `src/common/iceberg_writer.py:68,186` | Thêm điều kiện khoảng `order_date` của batch vào ON. Cân nhắc dùng merge-on-read kết hợp compaction (đã có P0-3) |
| P2-4 | Ba DAG master `@daily` cùng chạy lúc 00:00 trong khi pool chỉ có 1 slot, nên `sales_pipeline` có thể chạm `dagrun_timeout=4h` | `*_pipeline.py:10-11`, `dag_common.py:64` | Cho lịch chạy lệch nhau, hoặc tăng slot khi có thêm worker |
| P2-5 | Watermark Oracle so sánh `>` trên `updated_at`. Giao dịch commit trễ mang `updated_at` cũ hơn mốc sẽ bị bỏ sót vĩnh viễn | `src/common/watermark.py:55` | Thêm `lookback_minutes` để đọc chồng một khoảng. Silver đã dedup nên vẫn idempotent |
| P2-6 | Watermark CSV dựa vào ngày trong tên file. File đến muộn có ngày cũ hơn, hoặc file gửi lại cùng ngày, sẽ bị bỏ qua mà không báo gì | `src/ingestion/bronze_ingestor.py:205-211` | Lưu danh sách file đã nạp (`_source_file` + checksum) |
| P2-7 | Chưa phát hiện được việc xoá cứng ở Oracle (chỉ có cờ `is_deleted`) | `bronze_tables.yaml` | Ghi vào data contract. Định kỳ đối soát khoá nếu cần |
| P2-8 | Nếu driver bị kill sau khi MERGE Silver nhưng trước `write_quarantine`, dòng lỗi có watermark nhỏ hơn max của Silver sẽ không bao giờ vào Quarantine. Rollback chỉ chạy khi lỗi xảy ra trong process | `silver_runner.py:215-232` | Lưu snapshot trước khi chạy vào audit, để lần retry kế tiếp tự rollback (khôi phục ý tưởng `capture_pre_run_snapshots` đã bị xoá) |
| P2-9 | `IngestOperator` nhận biết trạng thái bằng cách so chuỗi `"Error code is: 99"` của provider, sẽ dễ vỡ khi nâng cấp provider | `plugins/ingest_operator.py:14` | Thêm test bảo vệ, hoặc đọc mã thoát từ hook |

### P3 — dọn dẹp & CI (lộ trình)

| ID | Phát hiện | Đề xuất |
|---|---|---|
| P3-1 | `.gitignore` từng có `docs/` (đã gỡ trong commit của báo cáo này) và vẫn có `.claude`, nên CLAUDE.md không nằm trong git | Chỉ ignore `.claude/settings.local.json` |
| P3-2 | CLAUDE.md đã lỗi thời: vẫn nhắc `bronze_ingestion`/`silver_transformation`/`gold_serving`, `silver_ops.py`, `silver_dq_gate`, `bronze_schemas.yaml` | **Đã cập nhật** (đợt 2) theo kiến trúc hiện tại. File vẫn nằm ngoài git cho tới khi xử lý P3-1 |
| P3-3 | Có file rác: `src/__pycache__/pipeline_alerts.cpython-312.pyc`, `ports.txt`, `oracle_lakehouse_table_structures_2.xlsx` ở thư mục gốc | Xoá hoặc chuyển vào `docs/design` |
| P3-4 | `01-init-databases.sh:16` chèn mật khẩu thẳng vào SQL, nên mật khẩu có dấu `'` sẽ làm hỏng câu lệnh | Truyền bằng `psql -v pw=…` và dùng `:'pw'` |
| P3-5 | Không có CI | Thêm GitHub Actions: `pytest`, test import DAG (`DagBag` không lỗi), `docker compose config --quiet`, `ruff`, gitleaks, Trivy |
| P3-6 | `daily_report` dùng `sla`/`sla_miss_callback`, đã bị bỏ trong Airflow 3 | Ghi chú lại khi nâng cấp Airflow |

## 5. Kịch bản sự cố production

| Kịch bản | Trước đợt sửa | Sau P0 | Còn thiếu (lộ trình) |
|---|---|---|---|
| Oracle sập lúc nạp | `bronze_oracle` FAILED. CSV vẫn chạy (`all_done`). Silver không chạy. Có email báo | như trước | Thêm cảnh báo Telegram/Slack (P1-8) |
| Postgres hỏng volume / lỡ chạy `down -v` | Mất catalog Iceberg = mất toàn bộ lakehouse | Khôi phục từ `backups/postgres`, sau đó trigger lại pipeline để nạp bù | Chép `backups/` sang máy khác |
| Xoá nhầm bảng hoặc file trên MinIO | Không cứu được | Khôi phục được trong 7 ngày (versioning) | — |
| MinIO đầy dần, truy vấn chậm dần | Không có gì dọn dẹp | DAG bảo trì chạy hằng tuần | Cảnh báo dung lượng |
| Mất Internet / Maven lỗi | Job đầu tiên trên máy mới, hoặc sau khi xoá volume ivy, bị lỗi | Jar đã có sẵn trong image | — |
| Scheduler restart giữa lúc job đang chạy | Driver chết theo, rollback không chạy | như trước | P2-1, P2-8 |
| Tài khoản BI bị lộ | Có thể ghi hoặc xoá DB Oracle qua Trino | Chỉ đọc được `iceberg` | Tách mạng (P1-5) |
| File CSV đến trễ hoặc được gửi lại | Bị bỏ qua mà không báo | như trước | P2-6 |
| Schema nguồn thay đổi | `map_columns` báo lỗi khi thiếu cột và cảnh báo khi có cột thừa ✔ | như trước | Data contract |
| Chứng chỉ Trino hết hạn | Superset và Airflow mất kết nối | như trước | P1-9 |

## 6. Lộ trình đề xuất

1. **Tuần 1:** kiểm chứng runtime cho P0 (mục 7), sau đó làm P1-2, P1-3, P1-6, P1-7 (**đã làm ở đợt 2**, chờ recreate container để kiểm chứng).
2. **Tuần 2–3:** P1-1 (user MinIO riêng), P1-4 (pin và nâng cấp image), P1-5 (tách mạng), P1-8 (quan sát Spark và cảnh báo).
3. **Tuần 4+:** P2 (hiệu năng, watermark), P3 (CI, dọn repo, cập nhật CLAUDE.md).

## 7. Kiểm chứng

Đã chạy:
- `pytest`: 41 test pass, gồm 4 test mới trong `tests/common/test_iceberg_maintenance.py`.
- `docker compose --env-file .env.example config --quiet` hợp lệ. `sh -n` không báo lỗi cú pháp cho `pg_backup.sh` và `init-minio.sh`. `rules.json` là JSON hợp lệ.
- SHA-256 của 3 jar khớp với file `.sha1` trên Maven Central.

**Chưa chạy, vì Docker Desktop đang tắt lúc đánh giá. Cần làm khi bật stack:**
1. Chạy lại `init-auth.sh` với thêm tài khoản `airflow_service`, rồi ghi mật khẩu vào `TRINO_AIRFLOW_PASSWORD` trong `.env` (xem `docs/xac-thuc-trino.md` bước 1).
2. `docker compose up -d --build` rồi `docker compose ps -a`: `minio-init` và `airflow-init` kết thúc với mã 0, `pg-backup` ở trạng thái healthy sau lần sao lưu đầu.
3. Trigger `customers/stores/products_pipeline`. Kiểm tra `sales_pipeline` tự chạy, sau đó `daily_report` gửi email (xem Mailpit :8025). Log task Spark không còn dòng `:: resolving dependencies ::` của ivy.
4. Chạy 2 lệnh kiểm tra quyền trong `docs/xac-thuc-trino.md` mục 10.
5. Trigger `iceberg_maintenance`, rồi xem `audit.etl_run_log` có `load_mode = 'maintenance'` với status SUCCESS.
6. Làm diễn tập khôi phục theo `docs/platform/van-hanh-platform.md` mục 5.

<!-- HẾT `docs/review/danh-gia-ha-tang-2026-12.md` -->

---

<a id="tl-31"></a>

# [31] `docs/tong-hop-loi-va-cach-fix.md`

_Sửa lần cuối: Trang 2026-12-05_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Tổng hợp lỗi & cách fix — 27–29/11/2026

Các lỗi gặp trong đợt rà soát hạ tầng và chạy pipeline bronze → silver → gold, kèm nguyên nhân, cách fix và trạng thái. Các file cấu hình đã đổi: mục G. Lệnh theo dõi / debug: [lenh-van-hanh-giam-sat.md](lenh-van-hanh-giam-sat.md).

**Nhận xét chung:** phần lớn lỗi bắt nguồn từ 2 thứ — (1) **Iceberg 1.6.1 vectorized reader** (ban đầu nghĩ do executor Java 11, nhưng đã tái hiện cả trên Java 17 — xem #21), (2) **thiếu RAM** so với khối lượng nạp lần đầu. Lỗi hạ tầng (mục A–C) xử lý bằng cấu hình; lỗi gặp khi làm tầng Gold ở mục E. Kết quả chạy lại E2E: mục F.

Ký hiệu: ✅ đã xử lý · ⚠️ còn tồn đọng / cần lưu ý

---

## A. Lỗi làm pipeline thất bại

| # | Lỗi / triệu chứng | Nguyên nhân gốc | Cách fix | Trạng thái |
|---|---|---|---|---|
| 1 | **Job CSV bronze crash** — executor `exit 134`, `Job aborted ... failed 4 times`, task FAILED (26/11, 27/11) | Iceberg 1.6.1 **vectorized (Arrow) reader** làm hỏng bộ nhớ JVM (`hs_err`: SIGSEGV trong GC, `signature.cpp: expecting (`, `free(): invalid pointer`) khi đọc cột chuỗi (`_file_date`) của bảng lớn. Gặp đầu tiên trên executor Java 11, **sau đó tái hiện cả trên Java 17** (#21) → không phải lỗi riêng Java 11 | `spark.sql.iceberg.vectorization.enabled=false` trong `spark-defaults.conf` (đọc row-based) | ✅ Không còn crash 134 |
| 2 | **Airflow kill task "zombie"** — `Detected zombie job`, `State ... externally set ... Terminating` | Executor crash liên tục + máy hết RAM (swap đầy) → process task không gửi được heartbeat | Fix #1; giảm RAM: Trino heap 2G → 1.5G, webserver 4 → 2 worker; tắt Superset/Trino/Oracle khi chạy job nặng | ✅ Không tái diễn |
| 3 | **`silver_sales` vượt timeout 1h** khi nạp lần đầu | Nạp toàn bộ 20M dòng: 3 lần shuffle (dedup window, join FK `silver.customers`, window DQ-09) + 4 SHA-256/dòng + `persist` + `MERGE` phân vùng, trên executor 2 core / 1 GB | DAG silver: `execution_timeout` 1h → **3h**, `dagrun_timeout` 3h → **4h**; tắt service không cần khi nạp | ✅ Nạp 10.5M dòng trong 33 phút |
| 4 | **Executor OOM (`exit 52`)** ở bước MERGE ghi Parquet | Parquet `DictionaryValuesWriter` phình với các cột hash 64 ký tự gần như duy nhất; heap 1 GB chia 2 task + phần giữ cache | `spark.executor.memory=2g` | ⚠️ Pipeline SUCCESS nhưng **vẫn OOM 1 lần** rồi Spark tự hồi phục → còn sát giới hạn. Nạp khối lớn sau này: tăng RAM WSL + `spark.executor.memory=3g` |
| 5 | **Lỗi tải jar** `Downloaded file size (0) doesn't match expected Content Length` (task Oracle) | Cache ivy (volume mới) còn trống; 2 spark-submit cùng tải jar một lúc, một bên đọc file đang ghi dở | Không cần fix — một lần duy nhất, retry tự động SUCCESS | ✅ Chỉ gặp khi volume `airflow_ivy` mới tạo |

## B. Phình ổ đĩa / RAM

| # | Lỗi | Nguyên nhân | Cách fix | Trạng thái |
|---|---|---|---|---|
| 6 | `spark-worker:/opt/spark/work` phình **13 GB** | Mỗi executor copy toàn bộ 430 MB jar; executor crash liên tục → nhân bản; không có cơ chế dọn | Bỏ jar thừa (`hadoop-aws`, `aws-java-sdk-bundle` 368 MB — không dùng `s3a://`) → jar 78 MB; bật `spark.worker.cleanup` (xoá app cũ > 1 ngày); fix #1 | ✅ ~78–155 MB mỗi app |
| 7 | Cache jar 859 MB trong `/tmp`, **tải lại mỗi lần recreate container** | `spark.jars.ivy=/tmp/.ivy2` nằm trong lớp ghi của container | Named volume `airflow_ivy` + `spark.jars.ivy=/opt/airflow/.ivy2` + `mkdir` trong Dockerfile Airflow (để volume thuộc user airflow) | ✅ 154 MB, giữ qua recreate |
| 8 | Rác `/tmp/spark-<uuid>` ~**430 MB** mỗi lần driver bị kill | Driver bị SIGTERM không kịp dọn thư mục tạm | Ngăn driver bị kill (fix #1, #2); phần sót mất khi recreate container | ✅ Chỉ còn khi chủ động dừng tay |
| 9 | RAM sát giới hạn — swap WSL đầy, Windows còn ~0.5 GB trống | WSL mặc định 50% RAM máy (7.4 GB) cho 11 service | Giảm Trino/webserver, tắt service theo nhu cầu | ⚠️ Tồn đọng — hướng xử lý: `C:\Users\<user>\.wslconfig` (`memory=`, `swap=`) |

## C. Lỗi cấu hình hạ tầng

| # | Lỗi | Cách fix | Trạng thái |
|---|---|---|---|
| 10 | `iceberg-rest` không có healthcheck → Trino/Airflow có thể chạy trước khi catalog sẵn sàng | Healthcheck bash `/dev/tcp` gọi `GET /v1/config` (image không có curl/wget); `trino`, `airflow-scheduler` đợi `service_healthy` | ✅ |
| 11 | `superset-init` thiếu `set -e` → lỗi migrate vẫn báo thành công | Thêm `set -e` | ✅ |
| 12 | Catalog Trino `postgresql` dùng **superuser**, trỏ DB trống, không ai dùng | Xoá file catalog + các dòng docs liên quan | ✅ |
| 13 | Comment sai về password Superset (nhắc biến `SUPERSET_DB_PASSWORD_URLENC` không tồn tại) | Đọc code: Superset 3.1 `unquote` URI khi migrate → sửa comment, ghi rõ chỉ dùng `[A-Za-z0-9_.-]` | ✅ |
| 14 | Feature flag `ALERT_REPORTS` của Superset bật nhưng không có Celery worker/beat/Redis | Bổ sung `superset-worker`, `superset-beat`, `redis`, `mailpit` vào `docker-compose.yml` | ✅ |

## D. Bẫy vận hành (không phải bug nhưng dễ vấp)

| # | Tình huống | Cách xử lý |
|---|---|---|
| 15 | Dừng 1 task → **run kế tiếp đang chờ tự chạy ngay** và lại chạy job nặng | Pause DAG trước khi dừng task |
| 16 | Unpause run đã pause lâu → **bị `dagrun_timeout` ngay** vì `start_date` vẫn tính từ lúc đầu | Mark failed → Clear để Airflow reset `start_date` (clear run đang chạy thì `start_date` không đổi) |
| 17 | Chỉ xoá bronze → silver giữ dữ liệu cũ | Xoá bronze thì xoá luôn silver + quarantine (watermark silver lấy từ chính bảng silver) |
| 18 | Git Bash biến `/opt/...` thành `D:/Git/opt/...` khi `docker exec` | `export MSYS_NO_PATHCONV=1` |
| 19 | Trino `unhealthy` ngay sau restart | Đang khởi động (`still initializing`) — đợi ~1 phút |
| 20 | `docker compose down -v` để "xoá dữ liệu" | **Không dùng** — xoá cả volume Postgres = mất metadata Airflow/Superset/Iceberg catalog. Dừng stack: `docker compose stop`; xoá dữ liệu: `DELETE FROM` (xem [lenh-van-hanh-giam-sat.md](lenh-van-hanh-giam-sat.md) mục 4) |
| 23 | `airflow tasks test <dag> <task> <execution_date>` báo `Dependencies not met ... 'Execution Date' FAILED` | Execution date đang ở tương lai (vd 15:30 khi mới 15:16 UTC) → truyền mốc thời gian trong quá khứ |
| 24 | Trino: `SELECT ... "partition" FROM iceberg.gold."fact_sales$files"` báo `Column 'partition' cannot be resolved` | Bản Trino đang dùng không có cột này ở bảng `$files` → dùng `"<bảng>$partitions"` (`file_count`, `record_count` theo partition) |
| 27 | Task chạy "105 phút" dù việc thật ~3 phút (`gold_fact_sales`, 30/11): executor không nhận task nào, log mọi container (scheduler, spark-master) **trống trơn** cùng khoảng 09:00–10:43 | **Laptop vào Modern Standby** (Event Log `Kernel-Power 506/507`: 08:56 → 10:43) → WSL/Docker bị đóng băng, Airflow vẫn tính thời gian. Kiểm tra: `Get-WinEvent -FilterHashtable @{LogName='System'; Id=506,507}`. Khi chạy job dài: tắt sleep (Power settings) hoặc cắm sạc + không gập máy; job sát `execution_timeout` có thể bị kill sau khi máy thức dậy |

## E. Lỗi khi làm tầng Gold (29/11)

| # | Lỗi / triệu chứng | Nguyên nhân gốc | Cách fix | Trạng thái |
|---|---|---|---|---|
| 21 | **Test gold fail**: `gold.dim_date` đọc ra `date_key = 0`, ngay sau đó JVM `fatal error` → mọi test sau `ConnectionRefusedError` (pytest local, **Java 17**) | Cùng lỗi #1: Iceberg vectorized reader làm hỏng dữ liệu khi đọc các cột chuỗi (`year_quarter`, `month_name`...) rồi crash JVM. Kiểm chứng: cùng bảng, `vectorization=false` → 6,940 dòng đúng; `=true` → JVM crash. Job ghi vẫn đúng (đọc lại bằng row-based không có dòng sai) | `tests/testkit.py` thêm `spark.sql.iceberg.vectorization.enabled=false` cho giống `spark-defaults.conf` | ✅ 13/13 test pass |
| 22 | Trino: `count(DISTINCT order_id)` trên `gold.fact_sales` / `silver.sales` báo `Query exceeded per-node memory limit of 900MB` | Hash aggregation trên ~10M chuỗi hash 64 ký tự vượt `query.max-memory-per-node=900MB` (đã giảm ở đợt hạ tầng) | Đối soát: `count(DISTINCT order_number)` tách theo `_source_system` (chuỗi ngắn, tập nhỏ hơn) hoặc `approx_distinct` | ⚠️ Superset truy vấn ad-hoc trên fact 10M dòng sẽ gặp lại → cần mart tổng hợp sẵn (đợt 2 Gold) |

## F. Chạy lại E2E bronze → silver → gold (29/11, 22:22–22:38)

Trigger tay `bronze_ingestion` → `silver_transformation` và `gold_serving` **tự chạy qua Dataset** (`dataset_triggered__...`). Không thay đổi dữ liệu nguồn nên đây là lần chạy incremental không có dữ liệu mới.

| Tầng | Kết quả | Thời gian |
|---|---|---|
| Bronze (8 bảng) | SUCCESS — 8/8 SKIPPED (không có dòng / file mới) | ~2 phút |
| Silver (4 bảng) | SUCCESS — 4/4 SKIPPED | ~6 phút |
| Gold | SUCCESS — 4 dim build lại (ghi đè), `fact_sales` SKIPPED (watermark `_silver_updated_at` giữ nguyên, không sinh snapshot mới) | ~8 phút |

- **Không lỗi:** 13/13 task chạy được ngay lần đầu, 0 executor lost, 0 OOM (`exit 52/134`), 0 zombie.
- Số liệu không đổi: `gold.fact_sales` = `silver.sales` = 10,502,289 dòng. Đối soát lần nạp đầu Gold (15:00): số dòng / số đơn / quantity / doanh thu / giá vốn **khớp tuyệt đối** với `silver.sales × silver.products` theo từng nguồn; 0 FK mồ côi.

Điểm cần lưu ý (không làm pipeline lỗi):

| # | Quan sát | Ảnh hưởng | Hướng xử lý |
|---|---|---|---|
| 25 | Silver ghi `watermark_to = NULL` khi SKIPPED (bronze ghi `to = from`) | Audit không nhất quán giữa 2 tầng | ✅ Đã sửa: `BaseSilver.count_new_rows` ghi `watermark_to` = mốc cũ khi 0 dòng |
| 26 | Không có dữ liệu mới vẫn mất ~16 phút; Gold build lại toàn bộ dim mỗi lần (riêng `dim_customers` ~2.5 phút) | Tốn thời gian / RAM mỗi lần chạy | Một phần đã sửa: dim dùng `write_mode: upsert`, chỉ MERGE dòng thay đổi (không đổi → SKIPPED). Vẫn còn bước tính lại; mỗi spark-submit tốn ~1 phút khởi động |

---

## G. Thay đổi cấu hình hạ tầng (27–29/11)

| File | Thay đổi | Lý do |
|---|---|---|
| `infrastructure/spark/conf/spark-defaults.conf` | `spark.sql.iceberg.vectorization.enabled=false` | Fix crash CSV (#1, #21) |
| | `spark.executor.memory=2g` (mặc định 1g) | Fix OOM khi MERGE ghi Parquet (#4); worker cấp đúng 2G |
| | Bỏ `hadoop-aws` + `aws-java-sdk-bundle` và khối `spark.hadoop.fs.s3a.*` | Iceberg dùng `S3FileIO`, không cần `s3a://`. Jar 430 MB → 78 MB (#6) |
| | `spark.jars.ivy=/opt/airflow/.ivy2` (trước `/tmp/.ivy2`) | Cache jar trong named volume `airflow_ivy` (#7) |
| `infrastructure/airflow/Dockerfile` | `RUN mkdir -p /opt/airflow/.ivy2` | Volume thuộc user `airflow`, spark-submit ghi được |
| DAG silver (nay là `DAG_ARGS` trong `infrastructure/airflow/plugins/dag_common.py`) | `execution_timeout` 1h → 3h, `dagrun_timeout` 3h → 4h | Đủ thời gian cho lần nạp đầu (#3) |
| `docker-compose.yml` | `spark-worker`: `SPARK_WORKER_OPTS=-Dspark.worker.cleanup.enabled=true -Dspark.worker.cleanup.appDataTtl=86400` | Tự xoá thư mục app đã kết thúc > 1 ngày (#6) |
| | `AIRFLOW__WEBSERVER__WORKERS: 2` | Gunicorn 4 worker (~1.2 GB) → ~650–850 MB (#2) |
| | Gom cấu hình lặp vào `x-spark-common`, `x-airflow-common`, `x-superset-common` | Rút gọn file, không đổi hành vi |
| | Healthcheck `iceberg-rest`; `trino`, `airflow-scheduler` đợi `service_healthy`; `superset-init` thêm `set -e` | #10, #11 |
| `infrastructure/trino/etc/catalog/postgresql.properties` | Xoá | #12 |
| `infrastructure/trino/etc/jvm.config`, `config.properties` | `-Xmx2G` → `-Xmx1536M`; `query.max-memory` 2GB → 1GB, `query.max-memory-per-node` 1GB → 900MB | Giảm áp lực RAM (#2, #9); `max-memory-per-node` ≤ heap − 30% |

Rollback: xoá dòng `spark.sql.iceberg.vectorization.enabled=false` / `spark.executor.memory=2g` trong `spark-defaults.conf` (áp dụng cho spark-submit kế tiếp, không cần restart).

---

## Việc còn mở

| Việc | Ghi chú |
|---|---|
| Tăng RAM cho lần nạp lớn (#4, #9) | `.wslconfig` `memory=10GB`, `swap=4GB` → worker `--memory 4G` + `spark.executor.memory=3g` |
| Executor Java 11 vs driver Java 17 | Có thể đổi base image `apache/spark:3.5.5-java17` cho đồng nhất, nhưng **đổi Java một mình không đủ để bật lại vectorization** (#21 crash trên Java 17) — cần nâng Iceberg rồi test lại |
| Trino 900MB/node không đủ cho truy vấn distinct trên fact 10M dòng (#22) | Làm mart tổng hợp (đợt 2 Gold) cho Superset |
| Gold vẫn tính lại dim dù Silver không đổi (#26) | Bỏ qua bước tính khi snapshot nguồn không đổi |
| Dọn Docker ngoài dự án (~20 GB image, volume project cũ 4.4 GB, build cache 1.1 GB) | Sau khi dọn compact `ext4.vhdx` của WSL mới trả dung lượng cho Windows |

<!-- HẾT `docs/tong-hop-loi-va-cach-fix.md` -->

---

<a id="tl-32"></a>

# [32] `docs/xac-thuc-trino.md`

_Sửa lần cuối: ngntrongnam24 2026-12-07_

<!-- BẮT ĐẦU NỘI DUNG GỐC -->

# Cấu hình xác thực Trino bằng tên người dùng và mật khẩu

Hướng dẫn này dùng **Windows PowerShell, Docker Desktop và Trino 455** trong Project DE. Sau khi làm xong, em có thể đăng nhập Trino, chứng minh mật khẩu sai bị từ chối, rồi chạy SQL từ Superset. Trino dùng một tệp mật khẩu trên chính máy lab, nên bài thực hành chỉ cần các dịch vụ sẵn có trong dự án. [Trino 455 · Password file authentication](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/password-file.md)

Để bắt đầu thực hành, [tạo chứng chỉ và hai tài khoản](#3-chuẩn-bị-mật-khẩu-và-chứng-chỉ), [thử đăng nhập](#5-kiểm-tra-trino-bằng-cli-và-trình-duyệt) rồi [nối Superset](#6-nối-superset-sql-lab-với-trino).

## 1. Hiểu Trino bảo vệ điều gì

Giả sử phòng máy của trường có một máy tính chỉ cho người đã đăng ký sử dụng. **Xác thực** là bước kiểm tra em là ai, dựa trên tên và mật khẩu. **Phân quyền** là bước quyết định em được xem hay sửa dữ liệu nào sau khi nhận diện. **TLS** là lớp bảo vệ dữ liệu trên đường truyền. Khi em mở địa chỉ HTTPS, máy khách dùng chứng chỉ để kiểm tra danh tính máy chủ và thiết lập kết nối mã hóa trước khi gửi mật khẩu hoặc SQL. [Trino 455 · Security overview](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/overview.md) · [Trino 455 · TLS and HTTPS](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/tls.md)

Trino lưu mỗi tài khoản theo dạng `ten_nguoi_dung:ma_bam` trong `password.db`. **Mã băm bcrypt** là kết quả của một phép tính một chiều có thêm giá trị ngẫu nhiên gọi là *salt*. Khi nhận mật khẩu, Trino kiểm tra xem mật khẩu có khớp mã băm đã lưu hay không. Tham số *cost* điều chỉnh lượng công việc phải làm để kiểm tra mỗi lần đoán. Bài này dùng cost 10, cao hơn mức tối thiểu 8 của Trino 455. [Trino 455 · Định dạng tệp mật khẩu](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/password-file.md#file-format) · [Apache HTTP Server · htpasswd](https://httpd.apache.org/docs/2.4/programs/htpasswd.html#options)

## 2. Kiến trúc trong Project DE

```mermaid
flowchart LR
    Browser["Trình duyệt trên Windows"] -->|"HTTPS localhost:8082"| T["Trino coordinator<br/>HTTPS :8443"]
    CLI["Trino CLI chạy trong container trino"] -->|"HTTPS localhost:8443"| T
    S["Superset SQL Lab"] -->|"HTTPS trino:8443<br/>superset_service"| T
    T -->|"Kiểm tra mã băm bcrypt"| P["password.db"]
    T -->|"Lên kế hoạch và thực thi SQL"| W["Cùng node Trino"]
    W -->|"Tra metadata và snapshot"| I["Iceberg REST Catalog"]
    W -->|"Đọc tệp dữ liệu"| M["MinIO · lakehouse"]
    W -->|"Truy vấn catalog oracle"| O["Oracle"]
```

1. **Coordinator** là nơi nhận yêu cầu. Sau khi kiểm tra thông tin đăng nhập, nó lập kế hoạch truy vấn. **Worker** thực hiện phần tính toán. Lab có một node kiêm cả hai vai trò vì `node-scheduler.include-coordinator=true`. [Trino 455 · Concepts](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/overview/concepts.md) · [Cấu hình của dự án](../infrastructure/trino/etc/config.properties)
2. **Catalog** là cấu hình để Trino kết nối tới một nguồn dữ liệu. Ví dụ, `iceberg.gold.fact_sales` gồm catalog `iceberg`, schema `gold` và bảng `fact_sales`. Với Iceberg, Trino hỏi catalog REST về bảng rồi đọc các tệp dữ liệu trong MinIO. Tài khoản đăng nhập Trino và thông tin Trino dùng để kết nối nguồn nằm ở các cấu hình riêng. [Trino 455 · Iceberg connector](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/connector/iceberg.md) · [Catalog Iceberg của dự án](../infrastructure/trino/etc/catalog/iceberg.properties)
3. **Cổng phụ thuộc nơi em đang đứng.** Windows gọi `localhost:8082` và Docker chuyển tới cổng `8443` của Trino. Superset ở cùng mạng Docker nên gọi trực tiếp tên dịch vụ `trino:8443`. Trong chính container Trino, CLI gọi `localhost:8443`. Trên máy Windows, cổng `8082` được mở tại địa chỉ loopback `127.0.0.1`. [Docker · Networking in Compose](https://docs.docker.com/compose/how-tos/networking/) · [Docker · Publishing ports](https://docs.docker.com/engine/network/port-publishing/)
4. **Trino xác thực Superset bằng tài khoản dịch vụ.** Người dùng vẫn đăng nhập vào Superset bằng tài khoản Superset của mình. Khi SQL Lab gửi truy vấn, Trino thấy tên `superset_service` vì kết nối dùng chung đặt tên này và tắt tùy chọn mạo danh người dùng. [Superset 3.1.0 · Trino Engine Spec](https://github.com/apache/superset/blob/3.1.0/superset/db_engine_specs/trino.py) · [Superset 3.1.0 · Cách chọn danh tính truy vấn](https://github.com/apache/superset/blob/3.1.0/superset/models/core.py)

## 3. Chuẩn bị mật khẩu và chứng chỉ

Mở Docker Desktop và PowerShell tại thư mục chứa `docker-compose.yml`, ví dụ `Set-Location C:\repo\Project_DE`. Trên máy mới, tạo `.env` theo [hướng dẫn dựng máy Windows](dung-may-moi.md#bước-4-tạo-file-cấu-hình-env). Kiểm tra `docker compose version` trả về phiên bản 2.24.0 trở lên. [Docker · Tệp môi trường tùy chọn](https://docs.docker.com/compose/how-tos/environment-variables/set-environment-variables/)

### Bước 1. Tạo chứng chỉ và hai tài khoản

Dán cả khối vào PowerShell. Script dùng OpenSSL để tạo chứng chỉ và `htpasswd` để tạo tài khoản. Docker tải image Apache nếu máy chưa có sẵn. [Docker Hub · Official httpd image](https://hub.docker.com/_/httpd)

```powershell
$trinoFolder = Join-Path (Get-Location).Path 'infrastructure\trino'
$authFolder = Join-Path $trinoFolder '.auth'
New-Item -ItemType Directory -Force $authFolder | Out-Null
$authMount = "type=bind,source=$authFolder,target=/work"
$scriptMount = "type=bind,source=$trinoFolder\init-auth.sh,target=/init-auth.sh,readonly"

docker run --rm -it --user 1000:1000 --mount $authMount --mount $scriptMount --entrypoint sh httpd:2.4.71 /init-auth.sh hocvien superset_service airflow_service
```

Script hỏi ba mật khẩu theo thứ tự `hocvien` để thực hành, `superset_service` để nối SQL Lab và `airflow_service` cho các DAG Airflow cần đọc Trino (Connection `trino_default`, ví dụ `daily_report` của DataOps). Ghi mật khẩu của `airflow_service` vào biến `TRINO_AIRFLOW_PASSWORD` trong `.env`. Script cũng chép chứng chỉ CA công khai sang `infrastructure/trino/.auth/public/ca.crt` để container Airflow kiểm tra TLS mà không cần thấy `password.db`. Máy đã tạo tài khoản trước đây chỉ cần chạy lại lệnh: tài khoản cũ được giữ, chỉ hỏi mật khẩu cho tài khoản mới. Khi thấy `New password:`, nhập mật khẩu, nhấn Enter rồi nhập lại. Ký tự gõ sẽ được ẩn. Lưu hai mật khẩu ở nơi quản lý mật khẩu của em. Khi thấy `Trino authentication files are ready`, chuyển sang bước 2. Chạy lại lệnh để tiếp tục nếu lần trước dừng giữa chừng. Script giữ các tài khoản và chứng chỉ đã tạo.

Container tạo tệp chạy với mã người dùng và nhóm `1000:1000`, trùng với tài khoản trong image Trino. Git bỏ qua toàn bộ thư mục `.auth`. [Script tạo tệp](../infrastructure/trino/init-auth.sh) · [Docker · Bind mounts](https://docs.docker.com/engine/storage/bind-mounts/)

| Tệp trong `.auth` | Vai trò |
| --- | --- |
| `trino.env` | Chứa khóa ngẫu nhiên để các node Trino xác thực lẫn nhau. |
| `files/password.db` | Chứa tên tài khoản và mã băm bcrypt. |
| `files/tls/ca.crt` | Chứng chỉ công khai của CA lab. Máy khách dùng bản này để kiểm tra chứng chỉ Trino. |
| `files/tls/trino.pem` | Chứa chứng chỉ máy chủ và khóa riêng. Trino giữ khóa riêng để chứng minh mình sở hữu chứng chỉ. |

**CA** là bên ký chứng chỉ. Script tạo một CA riêng cho lab và dùng nó ký chứng chỉ Trino trong 365 ngày. Danh sách tên hợp lệ trong chứng chỉ, gọi là **SAN**, chứa `localhost` và `trino` để Windows và Superset đều kiểm tra được đúng tên máy chủ. Khóa ký của CA chỉ tồn tại tạm trong container tạo chứng chỉ. [OpenSSL · req](https://docs.openssl.org/3.5/man1/openssl-req/) · [OpenSSL · x509](https://docs.openssl.org/3.5/man1/openssl-x509/) · [OpenSSL · Subject Alternative Name](https://docs.openssl.org/3.5/man5/x509v3_config/#subject-alternative-name)

### Bước 2. Khởi động Trino

```powershell
docker compose config --quiet
docker compose up -d --wait --wait-timeout 120 trino
docker compose ps trino
```

Nếu lệnh đầu báo lỗi, xem lại đường dẫn và tệp `.env` trước khi chạy tiếp. Compose sẽ khởi động các dịch vụ phụ thuộc của Trino nếu cần. Kết quả đúng là Trino `healthy` với ánh xạ `127.0.0.1:8082->8443/tcp`. Nếu muốn bật cả Airflow và Superset trên máy mới, tiếp tục theo [hướng dẫn chạy hạ tầng](dung-may-moi.md#bước-6-bật-toàn-bộ-hạ-tầng). [Docker · docker compose up](https://docs.docker.com/reference/cli/docker/compose/up/)

## 4. Đọc từng dòng cấu hình chính

| Tệp và cấu hình | Trino hoặc Docker làm gì |
| --- | --- |
| `config.properties` · `http-server.authentication.type=PASSWORD` | Bật xác thực tên người dùng và mật khẩu ở coordinator. |
| `http-server.https.enabled=true` và `http-server.https.port=8443` | Mở cổng HTTPS 8443 trong container. |
| `http-server.https.keystore.path=/run/trino-auth/tls/trino.pem` | Đọc chứng chỉ và khóa riêng để phục vụ TLS. |
| `http-server.http.enabled=true`, `http-server.http.port=8080` và `discovery.uri=http://localhost:8080` | Giữ listener HTTP cho discovery của node đơn và kiểm tra sức khỏe của image. Compose chỉ công bố cổng HTTPS của Trino ra Windows. |
| `http-server.authentication.allow-insecure-over-http=false` | Từ chối SQL từ client qua HTTP. Cổng HTTP nội bộ vẫn phục vụ endpoint công khai `/v1/info` mà health check dùng. |
| `internal-communication.shared-secret=${ENV:TRINO_INTERNAL_SHARED_SECRET}` | Đọc khóa nội bộ từ môi trường. Trino yêu cầu khóa khi bật xác thực phía client, kể cả lab một node. Nếu thêm worker, các node phải dùng cùng một giá trị. |
| `password-authenticator.properties` · `password-authenticator.name=file` | Chọn bộ xác thực đọc từ tệp. |
| `file.password-file=/run/trino-auth/password.db` | Chỉ đường dẫn của tệp mã băm bên trong container. |
| `docker-compose.yml` · `env_file` và bind mount | Compose đưa shared secret từ `trino.env` vào môi trường của Trino và gắn các thư mục ở chế độ chỉ đọc. Các dịch vụ khác có thể chạy trước bước khởi tạo Trino. |

Người dùng gửi **mật khẩu** để xác thực với coordinator. Trino lưu **mã băm** trong tệp. Máy khách tin **chứng chỉ CA** để kiểm tra máy chủ. Trino giữ **khóa riêng TLS** để thiết lập kết nối. Các node dùng **shared secret** cho xác thực nội bộ. [Cấu hình thực tế](../infrastructure/trino/etc/config.properties) · [Trino 455 · Password file](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/password-file.md) · [Trino 455 · Internal communication](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/internal-communication.md) · [Trino 455 · Secrets](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/secrets.md) · [Trino 455 · Docker health check](https://github.com/trinodb/trino/blob/455/core/docker/bin/health-check)

## 5. Kiểm tra Trino bằng CLI và trình duyệt

### Dùng CLI trong Docker

Chạy lệnh rồi nhập mật khẩu của `hocvien`. CLI đọc `ca.crt` để xác minh máy chủ. Khi thấy `trino>`, dán SQL. Để thoát, gõ `exit`. [Trino 455 · CLI authentication](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/client/cli.md#authentication) · [Trino 455 · Mã nguồn đọc CA dạng PEM](https://github.com/trinodb/trino/blob/455/client/trino-client/src/main/java/io/trino/client/OkHttpUtil.java)

```powershell
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password
```

```sql
SELECT current_user AS tai_khoan;
SHOW CATALOGS;
```

Kết quả đúng là `tai_khoan` bằng `hocvien` và danh sách catalog có `iceberg` và `oracle`. Thoát CLI rồi chạy lại lệnh, lần này nhập sai mật khẩu và thử `SELECT current_user;`. Trino phải từ chối. Cuối cùng chạy thử thiếu mật khẩu và thử SQL qua HTTP nội bộ. Hai lệnh dưới đều phải báo lỗi kết nối hoặc xác thực truy vấn. [Trino 455 · Verify configuration](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/password-file.md#verify-configuration)

```powershell
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --execute 'SELECT 1'
docker compose exec trino trino --server http://localhost:8080 --user hocvien --execute 'SELECT 1'
```

### Kiểm tra bằng tệp mật khẩu mã hóa trên Windows

Nếu máy lab đã được cấp tệp `hocvien.credential.xml`, em có thể dùng tệp này khi gặp lỗi dán mật khẩu. Tệp chỉ mở được bằng tài khoản Windows đã tạo nó trên cùng máy. Với máy mới, dùng mật khẩu em đã đặt ở bước tạo tài khoản. Lệnh bên dưới chuyển tạm mật khẩu vào biến `TRINO_PASSWORD` rồi khôi phục biến sau khi chạy xong. [Trino 455 · CLI authentication](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/client/cli.md#username-and-password-authentication)

```powershell
$credential = Import-Clixml -LiteralPath '.\infrastructure\trino\.auth\hocvien.credential.xml'
$previousTrinoPassword = $env:TRINO_PASSWORD
try {
    $env:TRINO_PASSWORD = $credential.GetNetworkCredential().Password
    docker compose exec -T -e TRINO_PASSWORD trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute 'SELECT current_user AS tai_khoan; SHOW CATALOGS;'
} finally {
    $env:TRINO_PASSWORD = $previousTrinoPassword
}
```

Kết quả đúng là `hocvien`, rồi danh sách `iceberg`, `oracle`, `system`. Dấu nhắc `trino>` của phiên tương tác chỉ cho biết CLI đã sẵn sàng nhận câu lệnh. Kết quả của câu `SELECT current_user` mới xác nhận tài khoản đã đăng nhập thành công.

### Dùng trình duyệt trên Windows

Để Edge hoặc Chrome tin CA do chính em vừa tạo, nhập chứng chỉ công khai vào kho tin cậy của **tài khoản Windows hiện tại**. Nếu Windows hỏi, kiểm tra em đang nhập đúng tệp của lab rồi xác nhận. Lệnh in ra `Thumbprint`, tức mã nhận diện chứng chỉ. Em có thể lưu mã này để gỡ đúng CA trong `certmgr.msc` sau khi kết thúc lab. [Microsoft Learn · Import-Certificate](https://learn.microsoft.com/en-us/powershell/module/pki/import-certificate#example-1)

```powershell
$caPath = (Resolve-Path 'infrastructure/trino/.auth/files/tls/ca.crt').Path
Import-Certificate -FilePath $caPath -CertStoreLocation Cert:\CurrentUser\Root |
    Select-Object Subject, Thumbprint
```

Mở [Trino Web UI](https://localhost:8082/ui/) và thử mật khẩu sai trước. Khi nhập đúng, trang tổng quan hiện tên `hocvien`. Nếu đang đăng nhập sẵn, dùng cửa sổ riêng tư để thử lại hai tình huống. Web UI hiển thị tình trạng của cụm và truy vấn. Dùng CLI hoặc SQL Lab để gõ và chạy SQL. [Trino 455 · Web interface](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/admin/web-interface.md)

## 6. Nối Superset SQL Lab với Trino

1. Mở [Superset](http://localhost:8088) và đăng nhập bằng tài khoản quản trị Superset. Vào **Settings → Database Connections**. Nếu đã có **Trino - Iceberg**, chỉnh sửa kết nối đó để các truy vấn đã lưu tiếp tục trỏ đến cùng mục. Nếu dựng mới, tạo một kết nối Trino bằng SQLAlchemy URI. [Superset · Connecting Through the UI](https://superset.apache.org/docs/databases/#connecting-through-the-ui)
2. Điền **SQLAlchemy URI** là `trino://superset_service@trino:8443/iceberg`. Trong **Advanced → Security**, dán toàn bộ nội dung tệp `infrastructure/trino/.auth/files/tls/ca.crt` vào **Root certificate**, gồm hai dòng `BEGIN CERTIFICATE` và `END CERTIFICATE`. Mở tệp bằng Notepad hoặc lấy nội dung bằng `Get-Content -Raw infrastructure/trino/.auth/files/tls/ca.crt`. Superset dùng CA này để kiểm tra TLS khi gọi `trino:8443`. [Superset 3.1.0 · Root certificate](https://github.com/apache/superset/blob/3.1.0/superset-frontend/src/features/databases/DatabaseModal/ExtraOptions.tsx#L346-L396) · [Superset 3.1.0 · Kiểm tra TLS và xác thực Trino](https://github.com/apache/superset/blob/3.1.0/superset/db_engine_specs/trino.py#L241-L297)
3. Trong **Secure extra**, dán JSON bên dưới và thay `MAT_KHAU_SUPERSET_SERVICE` bằng mật khẩu của tài khoản dịch vụ. Nếu mật khẩu có dấu nháy kép hoặc dấu gạch chéo ngược, nhập theo cú pháp JSON `\"` hoặc `\\`. Nếu kết nối có các khóa cấu hình riêng trong **Secure extra**, giữ chúng và chỉ cập nhật hai khóa xác thực bên dưới. [Superset 3.1.0 · BasicAuthentication cho Trino](https://github.com/apache/superset/blob/3.1.0/superset/db_engine_specs/trino.py#L259-L294)

```json
{
  "auth_method": "basic",
  "auth_params": {
    "username": "superset_service",
    "password": "MAT_KHAU_SUPERSET_SERVICE"
  }
}
```

4. Trong **Advanced → SQL Lab**, bật **Expose database in SQL Lab**. Giữ **Impersonate logged in user** tắt trong **Security**. Lưu kết nối rồi mở **SQL → SQL Lab**, chọn **Trino - Iceberg**, chọn schema `gold` nếu đã có và chạy hai câu dưới đây lần lượt. [Superset 3.1.0 · Tùy chọn kết nối](https://github.com/apache/superset/blob/3.1.0/superset-frontend/src/features/databases/DatabaseModal/ExtraOptions.tsx)

```sql
SELECT current_user AS tai_khoan;
SELECT count(*) AS so_dong FROM iceberg.gold.fact_sales;
```

Câu đầu phải trả về `superset_service`. Câu sau trả số dòng của bảng Gold sau khi pipeline tạo bảng. Trên máy mới chưa có bảng, dùng `SHOW SCHEMAS FROM iceberg;` để kiểm tra kết nối tới catalog trước. [Trino 455 · Iceberg connector](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/connector/iceberg.md)

## 7. Đổi mật khẩu và đọc lỗi

Để đổi mật khẩu, chạy khối lệnh dưới đây tại thư mục repo. Thay `hocvien` bằng `superset_service` nếu đổi mật khẩu của Superset, rồi cập nhật **Secure extra** cùng lúc. Trino đọc lại tệp theo chu kỳ mặc định 5 giây. Thử bằng phiên đăng nhập mới. [Trino 455 · file.refresh-period](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/password-file.md#password-authenticator-configuration)

```powershell
$authFolder = (Resolve-Path 'infrastructure/trino/.auth').Path
$authMount = "type=bind,source=$authFolder,target=/work"
docker run --rm -it --user 1000:1000 --mount $authMount --entrypoint htpasswd httpd:2.4.71 -B -C 10 /work/files/password.db hocvien
```

`-B` chọn bcrypt và `-C 10` đặt cost 10. Dùng lời nhắc nhập mật khẩu của `htpasswd` để tránh đưa mật khẩu lên dòng lệnh. Tùy chọn `-c` tạo lại tệp và xóa các tài khoản đã lưu. [Apache HTTP Server · htpasswd](https://httpd.apache.org/docs/2.4/programs/htpasswd.html#options)

Khi cần thay chứng chỉ lab, chuyển thư mục `.auth/files/tls` sang một tên dự phòng trong `.auth`, rồi chạy lại bước 1 và `docker compose restart trino`. Nhập CA mới vào Windows và Superset như bước kiểm tra HTTPS. Tệp mật khẩu và khóa nội bộ nằm ngoài thư mục `tls`. [Script tạo tệp](../infrastructure/trino/init-auth.sh) · [Trino 455 · Đặt chứng chỉ trên coordinator](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/tls.md#place-the-certificate-file)

| Dấu hiệu | Kiểm tra |
| --- | --- |
| Trino báo thiếu đường dẫn `.auth/files` hoặc thiếu `TRINO_INTERNAL_SHARED_SECRET` | Chạy bước 1 từ thư mục chứa `docker-compose.yml`. |
| Trino chưa `healthy` | Chạy `docker compose logs --tail 100 trino`. Tìm lỗi đầu tiên về đường dẫn, PEM, shared secret hoặc bộ xác thực. |
| Trình duyệt báo lỗi chứng chỉ | Kiểm tra CA của lab đã được nhập, thời hạn chứng chỉ và URL đang dùng tên `localhost`. Với Superset, dùng tên `trino` và nhập CA vào **Root certificate**. |
| `401 Unauthorized` hoặc `Invalid credentials` | Kiểm tra tên tài khoản và mật khẩu. Nếu vừa đổi mật khẩu, chờ vài giây rồi mở kết nối mới. |
| CLI chạy được, SQL Lab lỗi kết nối | Kiểm tra URI nội bộ dùng `trino:8443`, hai trường **Secure extra**, **Root certificate** và trạng thái tùy chọn mạo danh. |
| Đăng nhập được nhưng báo bảng Gold không tồn tại | Kiểm tra schema `gold` và trạng thái Airflow. Xác thực đã qua nếu câu `SELECT current_user` thành công. |

Thiết lập này dành cho lab một node. Trino của dự án dùng quyền hệ thống mặc định, cho phép hầu hết thao tác sau đăng nhập và ngoại lệ gồm mạo danh. Nếu triển khai cho nhiều người trên môi trường dùng chung, cần thiết kế chính sách truy cập bảng, dùng chứng chỉ từ CA được tổ chức tin cậy và đánh giá TLS giữa các node. [Trino 455 · System access control](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/built-in-system-access-control.md) · [Trino 455 · Hạn chế của chứng chỉ tự ký](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/tls.md#limitations-of-self-signed-certificates) · [Trino 455 · Internal TLS](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/internal-communication.md#configure-internal-tls)

## 8. Kết quả nghiệm thu trên lab Project DE

| Phép thử ngày 03/12/2026 | Kết quả |
| --- | --- |
| Trino sau khi tạo lại container | `healthy`, cổng HTTPS công bố tại `127.0.0.1:8082`. |
| Gửi SQL qua HTTPS bằng đúng mật khẩu | API trả `200` và `current_user` là `hocvien`. CLI liệt kê được `iceberg`, `oracle` và `system`. |
| Gửi SQL qua HTTPS với mật khẩu sai hoặc thiếu | API trả `401` trong cả hai trường hợp. |
| Gửi SQL qua HTTP nội bộ cổng `8080` | API trả `403`. |
| Gửi form đăng nhập Web UI qua HTTPS và xác minh bằng CA lab | Mật khẩu sai quay về trang đăng nhập. Mật khẩu đúng mở trang tổng quan và tạo cookie bảo mật. |
| Chạy hai câu SQL qua API của Superset SQL Lab | `current_user` là `superset_service`. Bảng `iceberg.gold.fact_sales` có **547.661 dòng** tại thời điểm thử. |

Khi em thử lại với bộ dữ liệu khác, hãy đối chiếu danh tính và trạng thái chấp nhận hoặc từ chối. Số dòng Gold thay đổi theo dữ liệu của mỗi máy.

## 9. Kiểm thử Cluster Overview và quyền truy cập

### Theo dõi một truy vấn thành công và một truy vấn lỗi

1. Mở [Superset SQL Lab](http://localhost:8088/sqllab/) và chọn **Trino - Iceberg**. Chạy câu đầu tiên. Kết quả đúng là `kiem_thu_sql_lab` và `superset_service`.
2. Mở [Trino Cluster Overview](https://localhost:8082/ui/) bằng tài khoản `hocvien`. Kiểm tra **Active Workers** bằng **1**, rồi bật bộ lọc **Finished** và tìm `kiem_thu_sql_lab` trong **Query Details**. Bấm vào mã truy vấn để xem trạng thái và chi tiết. Truy vấn ngắn có thể hoàn tất trước khi đồng hồ **Running Queries** kịp cập nhật.
3. Quay về SQL Lab và chạy riêng câu thứ hai. Câu này cố ý chuyển chữ thành số nguyên để tạo lỗi. Trong **Query Details**, bật bộ lọc **Failed** cho lỗi người dùng rồi tìm `kiem_thu_that_bai`. Trino báo `INVALID_CAST_ARGUMENT`.

```sql
SELECT 'kiem_thu_sql_lab' AS phep_thu, current_user AS tai_khoan;
SELECT CAST('kiem_thu_that_bai' AS BIGINT);
```

Sau khi thử xong, bấm **Log Out** ở Cluster Overview rồi tải lại `https://localhost:8082/ui/`. Trang phải yêu cầu đăng nhập lại. [Trino 455 · Theo dõi trạng thái truy vấn](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/admin/web-interface.md#user-interface-overview) · [Trino 455 · Đăng xuất Web UI](https://github.com/trinodb/trino/blob/455/core/trino-main/src/main/java/io/trino/server/ui/LoginResource.java#L92-L105)

### Kiểm tra quyền hiện có của `hocvien`

Chạy từng câu sau bằng [CLI đăng nhập với `hocvien`](#dùng-cli-trong-docker). Nếu dùng [tệp mật khẩu mã hóa trên Windows](#kiểm-tra-bằng-tệp-mật-khẩu-mã-hóa-trên-windows), thay đoạn SQL sau `--execute` bằng câu muốn thử.

```sql
SELECT 1 AS kiem_thu_gold FROM iceberg.gold.fact_sales LIMIT 1;
SELECT 1 AS kiem_thu_silver FROM iceberg.silver.customers LIMIT 1;

EXPLAIN (TYPE VALIDATE)
INSERT INTO iceberg.gold.fact_sales
SELECT * FROM iceberg.gold.fact_sales WHERE false;
```

Hai câu đầu kiểm tra được quyền đọc Gold và Silver bằng cách trả về một hằng số. Trên lab, cả hai trả `1`. Câu cuối kiểm tra cú pháp, bảng và quyền ở bước phân tích câu `INSERT`. Kết quả lab là `true`. `EXPLAIN (TYPE VALIDATE)` chỉ xác thực câu lệnh SQL và không thực hiện ghi dữ liệu. [Trino 455 · EXPLAIN TYPE VALIDATE](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/sql/explain.md#explain-type-validate) · [Trino 455 · Kiểm tra quyền INSERT khi phân tích SQL](https://github.com/trinodb/trino/blob/455/core/trino-main/src/main/java/io/trino/sql/analyzer/StatementAnalyzer.java#L560-L570)

Trên lab, `hocvien` cũng xem được chi tiết truy vấn do `superset_service` gửi. Trino từ chối khi `hocvien` yêu cầu chạy SQL dưới tên `superset_service`. Hai kết quả này phù hợp với cấu hình phân quyền mặc định của Trino. Superset hiện chỉ có một tài khoản quản trị hoạt động, nên mục này chưa kiểm tra việc phân quyền giữa hai người dùng Superset. [Trino 455 · Quyền của Web UI](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/admin/web-interface.md#authentication) · [Trino 455 · System access control](https://github.com/trinodb/trino/blob/455/docs/src/main/sphinx/security/built-in-system-access-control.md)

## 10. Phân quyền theo catalog (file `rules.json`)

Trước đây mọi tài khoản đăng nhập được đều có toàn quyền trên cả catalog `oracle`, tức là có thể `INSERT`/`DELETE`/`DROP` thẳng vào DB nguồn qua Trino. Từ bản này Trino bật phân quyền theo file: `infrastructure/trino/etc/access-control.properties` trỏ tới `infrastructure/trino/etc/rules.json`. Trino áp dụng **luật đầu tiên khớp**, đọc từ trên xuống; không khớp luật nào thì bị từ chối. Trino đọc lại file mỗi 60 giây nên sửa quyền không cần restart. [Trino · File-based access control](https://trino.io/docs/current/security/file-system-access-control.html)

| Tài khoản | `iceberg` | `oracle` | `system` |
|---|---|---|---|
| `superset_service`, `airflow_service` | chỉ đọc | không thấy | chỉ đọc |
| Người dùng khác (vd `hocvien`, DE/vận hành) | toàn quyền (xoá/nạp lại bảng, xem `lenh-van-hanh-giam-sat.md` mục 4) | chỉ đọc | chỉ đọc |

Kiểm tra sau khi bật:

```powershell
# superset_service không ghi được vào Gold và không thấy catalog oracle
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user superset_service --password --execute "SHOW CATALOGS; EXPLAIN (TYPE VALIDATE) DELETE FROM iceberg.gold.dim_date WHERE 1 = 0"
# hocvien không ghi được vào Oracle
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "EXPLAIN (TYPE VALIDATE) DELETE FROM oracle.lakehouse.customers WHERE 1 = 0"
```

Kết quả đúng: lệnh đầu chỉ liệt kê `iceberg` và `system` rồi báo `Access Denied` ở câu `DELETE`; lệnh sau báo `Access Denied`.

**Rollback:** xoá `infrastructure/trino/etc/access-control.properties` rồi `docker compose restart trino`. Trino quay về mặc định cho phép tất cả.

<!-- HẾT `docs/xac-thuc-trino.md` -->

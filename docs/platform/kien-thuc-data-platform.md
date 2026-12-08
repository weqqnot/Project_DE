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
    REP[DAG daily_report] --> PROXY[trino-proxy] --> TRINO
    REP --> MAIL[Mailpit<br/>email]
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

Hệ thống có **20 service** (chương trình chạy trong container), chia theo chức năng:

| Lớp | Câu hỏi lớp đó trả lời | Service | Công nghệ | Cổng mở trên máy (`127.0.0.1`) |
|---|---|---|---|---|
| 1. Nguồn | Dữ liệu gốc ở đâu? | `oracle-db` | Oracle XE 21 | 1521 |
| 2. Lưu trữ | File nằm ở đâu? | `minio` | MinIO (S3) | 9000 (API), 9001 (Console) |
| 3. Catalog | Bảng X gồm những file nào? | `iceberg-rest` + `postgres` | Iceberg REST + PostgreSQL 16 | Postgres 5432; REST **không mở** |
| 4. Xử lý | Ai biến đổi dữ liệu? | `spark-master`, `spark-worker` | Apache Spark 3.5.5 | 8080, 8081 (giao diện) |
| 5. Điều phối | Ai ra lệnh chạy, theo thứ tự nào? | `airflow-scheduler`, `airflow-webserver` | Apache Airflow 2.9.3 | 8083 |
| 6. Truy vấn | Ai trả lời câu SQL? | `trino`, `trino-proxy` | Trino 455, nginx | 8082 (HTTPS); proxy **không mở** |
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

### 3.9. trino-proxy (nginx) — cầu nối cho báo cáo
1. Máy chủ nginx đứng giữa, chuyển tiếp yêu cầu.
2. DAG `daily_report` của DO gọi Trino bằng HTTP và không có mật khẩu, nhưng Trino chỉ nhận HTTPS kèm mật khẩu. Platform không được sửa DAG của DO, nên đặt proxy làm "phiên dịch".
3. Lựa chọn khác:
   - Mở HTTP cho Trino: ai cũng giả danh được, nên không chọn.
   - Đợi DO sửa DAG: không kịp.
4. Proxy:
   - Chỉ ở mạng `lakehouse_net`, chạy không root (uid 101), RAM 64 MB.
   - Chỉ cho đường `/v1/statement`.
   - Gọi Trino bằng tài khoản `airflow_service` (chỉ đọc).
5. DO không phải sửa gì.
6. Thêm một mắt xích. Gỡ được khi DO chuyển sang Connection HTTPS `trino_default`.
7. Có `resolver 127.0.0.11`: tự tra lại IP khi Trino được tạo lại (lỗi 502 đã sửa ngày 06/12).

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
| **Container** | Một chiếc máy được lắp từ bản thiết kế đó, đang chạy | 20 service |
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
    REST --> TRINO[trino] --> PROXY[trino-proxy]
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
8. Task `done` phát **Dataset** `lakehouse://customers`. Khi đủ cả 3 bảng chủ, Airflow tự chạy `sales_pipeline`, rồi đến `daily_report`.
9. `daily_report` hỏi **trino-proxy** → **Trino** (HTTPS, `airflow_service`) → Trino đọc mục lục từ iceberg-rest và đọc file từ MinIO → gửi mail qua **Mailpit**.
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
        PROXY[trino-proxy]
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
- iceberg-rest, Spark 7077 và `trino-proxy` không mở cổng ra máy.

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
| Trino đổi IP làm báo cáo lỗi | Proxy tự tra lại DNS | `trino-proxy` |
| Không biết hệ thống có ổn không | `platform_check.py` kiểm 10 mục bằng một lệnh | `infrastructure/scripts/` |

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
| **1. Mạng** | Cổng chỉ mở trên `127.0.0.1`; tách 2 mạng `lakehouse_net` / `bi_net`; catalog, Spark và proxy không mở cổng | Người ngoài không chạm tới; Superset không vòng qua Trino được |
| **2. Xác thực** (bạn là ai?) | Trino HTTPS + mật khẩu (mật khẩu băm bcrypt trong `password.db`); Valkey có mật khẩu; mỗi DB Postgres có mật khẩu riêng | Phải đăng nhập mới dùng được |
| **3. Phân quyền** (bạn được làm gì?) | Trino `rules.json`; MinIO policy `lakehouse-rw`; Superset theo vai trò | Xem Phần 7 |
| **4. Mã hoá** | TLS cho Trino (chứng chỉ còn hạn tới 02/12/2027); Fernet key mã hoá mật khẩu Connection trong DB Airflow | Không ai đọc trộm được trên đường truyền hay trong DB |
| **5. Secret** | Toàn bộ mật khẩu và khoá nằm trong `.env`, file này **không bao giờ commit** (đã kiểm). Compose báo lỗi ngay nếu thiếu biến bắt buộc | Không lộ lên GitHub |
| **6. Container** | `trino-proxy` chạy uid 101, Airflow chạy uid 50000 (không phải root); proxy chỉ có 64 MB | Bị chiếm thì thiệt hại nhỏ |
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
| **Trino** (`rules.json`) | `superset_service`, `airflow_service` | `iceberg`: **chỉ đọc**; `oracle`: **không thấy** | Superset, `daily_report` qua proxy |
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

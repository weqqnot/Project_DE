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

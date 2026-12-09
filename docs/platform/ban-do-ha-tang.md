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
| Sao dùng image Oracle gốc, không tự build? | Oracle chỉ làm nguồn: chỉ cần khởi động, giữ dữ liệu, cho đọc qua 1521. Image tự build trước đây chỉ để tắt cảnh báo log (ORA-00800, ORA-00600), không làm đọc dữ liệu đúng hơn. Các cảnh báo đó nằm trong danh sách chấp nhận. So sánh ứng viên: `bo-image-da-chot.md` mục 3.1. |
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

## 6. Đề xuất dọn

Đã làm 09/12/2026: xoá `ports.txt`, chuyển `db_design_oracle.ipynb` vào `docs/design/`. Phần thuộc DE/DataOps: [bàn giao dọn repo](ban-giao/don-repo-2026-12-09.md).

| Thứ | Thuộc | Đề xuất |
|---|---|---|
| `redis`, `superset-worker`, `superset-beat` | Platform, chờ DataOps | Gỡ nếu DataOps không dùng Alerts & Reports |
| `legacy_20261206`, `legacy_20261206b` | Platform | Xoá sau khi nhóm chắc chắn không cần đối chiếu (là xoá dữ liệu, cần duyệt) |
| `dashboard.md`, `oracle_lakehouse_table_structures_2.xlsx` ở thư mục gốc | DataOps | Đề nghị chủ file chuyển vào `docs/` |

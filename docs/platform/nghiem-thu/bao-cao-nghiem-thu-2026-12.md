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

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
| 9 | Dọn: namespace `legacy_*`, file lẻ ở thư mục gốc; trỏ link từ 2 tài liệu của DE sang bản đồ hạ tầng | Platform / chủ file | [ban-do-ha-tang.md](../ban-do-ha-tang.md) mục 6; [de-2026-12-08.md](de-2026-12-08.md) mục 4; danh sách cụ thể: [don-repo-2026-12-09.md](don-repo-2026-12-09.md) |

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

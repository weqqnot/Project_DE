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

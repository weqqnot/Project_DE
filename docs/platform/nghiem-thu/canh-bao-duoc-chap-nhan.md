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

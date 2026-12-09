# Kiểm thử service Oracle với vai trò nguồn dữ liệu — 09/12/2026

> Người thực hiện: Data Platform. Stack chính `projectde_clone_20261127`, volume `oracle_data` có sẵn dữ liệu thật, không xoá volume. Giờ ghi theo UTC.

## 1. Bối cảnh

Oracle trong dự án **chỉ làm nguồn dữ liệu**: Spark đọc qua JDBC (task `bronze_oracle`), Trino đọc qua catalog `oracle`, không thành phần nào của lakehouse ghi vào Oracle.

Ngày 09/12 service được đơn giản hoá: dùng image gốc `gvenzl/oracle-xe:21.3.0-slim`; bỏ image tự build (setuid `oradism`), `cap_add: SYS_NICE` và script `startdb`. Ba thứ này chỉ để tắt cảnh báo trong alert log. Lý do chọn image: `docs/platform/bo-image-da-chot.md` mục 3.1.

Biên bản này kiểm hai điều:
1. Oracle chạy ổn định trên image gốc.
2. Lakehouse chỉ đọc, không ghi vào Oracle.

## 2. Kết quả

| # | Ca kiểm | Kết quả thật | Đánh giá |
|---|---|---|---|
| O1 | Cấu hình container | `image=gvenzl/oracle-xe:21.3.0-slim`, `healthy`, `mem=2684354560` (2,5 GB), `CapAdd=[]`, cổng `127.0.0.1:1521` (không mở ra mạng ngoài), `StopTimeout=60`, `restart=unless-stopped`, chỉ mount volume `oracle_data` | ĐẠT |
| O2 | User ứng dụng và 4 bảng nguồn | `platform_check` mục 13: "user ung dung dang nhap duoc, du 4 bang nguon". Số dòng: CUSTOMERS 1.000.000, STORES 300, PRODUCTS 20.000, SALES 522.092 | ĐẠT |
| O3 | Khớp schema với cấu hình nạp | Mọi cột được ánh xạ cho nguồn `oracle` trong `src/config/bronze_tables.yaml` đều có trên Oracle: CUSTOMERS 12/12, STORES 7/7, PRODUCTS 12/12, SALES 10/10. Cả 4 bảng có `updated_at TIMESTAMP(6)` và index trên cột này | ĐẠT |
| O4 | Đọc qua Trino, ghi bị chặn | `hocvien`: `SELECT count(*)` trên `customers` = 1.000.000, trên `sales` = 522.092. `INSERT`, `DELETE`, `CREATE TABLE` đều `PERMISSION_DENIED`. `airflow_service`, `superset_service` bị chặn hẳn catalog `oracle` (`platform_check` mục 6, 8) | ĐẠT |
| O5 | **Chỉ là nguồn** | Chạy `airflow tasks test customers_pipeline bronze_oracle 2026-12-09`: Spark đọc qua JDBC (`ojdbc11-23.4`), "LAKEHOUSE.CUSTOMERS: không có dòng mới", task `SKIPPED` (exit 99, đúng thiết kế). So trước và sau: số dòng, `max(updated_at)`, danh sách object và `last_ddl_time` **giống hệt**. Từ lúc Oracle khởi động, `v$segment_statistics` ghi `db block changes = 0` trên cả 4 bảng. User `LAKEHOUSE` chỉ chạy `SELECT` (23 câu, 46 lượt), `DBMS_APPLICATION_INFO.SET_MODULE` (driver gắn nhãn phiên) và truy vấn metadata cột của driver JDBC. Không có giao dịch nào đang mở | ĐẠT |
| O6 | Khởi động lại an toàn | `docker compose restart oracle-db` mất 7 s. Alert log: `ALTER DATABASE CLOSE NORMAL`, `DISMOUNT`, `ORACLE instance shut down.`. Mã thoát 0, `OOMKilled=false`, không phải crash recovery. `healthy` lại. Số dòng, `max(updated_at)`, object giống trước khi restart | ĐẠT |
| O7 | Log Oracle | `quet_log.py --since 2026-12-09T02:13:21`: mọi dòng của `oracle-db` và `alert_XE.log` đều khớp danh sách chấp nhận (ORA-01, 02, 07–10, 17, 18, 20–22), kể cả lần restart | ĐẠT (phần Oracle) |
| — | Toàn hạ tầng | `platform_check.py`: **13/13 PASS** | ĐẠT |

## 3. Ghi chú

- **`ORA_ROWSCN` không dùng làm bằng chứng "không ghi".** `max(ORA_ROWSCN)` của CUSTOMERS đổi giữa các lần đọc (17879523 → 17879601 → 17882147), trong khi số dòng, `max(updated_at)` và `db block changes` không đổi. Bảng không bật `ROWDEPENDENCIES` nên `ORA_ROWSCN` tính theo block. Với block chưa được dọn sau lần nạp lớn ngày 30/11 (delayed block cleanout), Oracle trả một giá trị ước lượng, giá trị này đổi khi đọc. Bằng chứng dùng ở O5 là `db block changes` và danh sách lệnh trong `v$sql`.
- **Cảnh báo mới chấp nhận: ORA-20…22** (`ORA-00800 Set Priority Failed` của VKTM, LGWR). Đây là hệ quả của việc dùng image gốc. Giải thích: `canh-bao-duoc-chap-nhan.md`.
- **Volume chính vẫn giữ 2 tham số trong SPFILE** do script `startdb` cũ đặt (`_disable_image_check=TRUE`, `dispatchers=''`). Hai tham số vô hại nên được giữ lại. Vì thế volume chính không in ORA-11…16, còn volume tạo mới thì in mỗi lần khởi động; cả hai đều đã có luật chấp nhận.
- **Ngoài phạm vi Oracle:** `quet_log` còn 14 dòng lạ của `airflow-task`. Nguyên nhân: `full_pipeline_DAG` của DataOps đang bật lịch, khi stack bật lên scheduler chạy bù lượt 08/12. Task `gold.gold_dim_date` chạy trước khi `spark-master` sẵn sàng (`UnknownHostException: spark-master`) và nhận SIGTERM; lần thử 2 thành công, lượt chạy kết thúc `success`. Đây là vấn đề "2 bộ DAG cùng `@daily`" trong `ban-giao/don-repo-2026-12-09.md` mục 1. Không thêm luật chấp nhận.

## 4. Rủi ro còn lại và việc tiếp theo

| Rủi ro | Bằng chứng | Đề xuất |
|---|---|---|
| User `lakehouse` mà Spark và Trino dùng **vẫn có quyền ghi** trong schema của mình | `session_roles`: `CONNECT`, `RESOURCE`, `SODA_APP`; `session_privs` có `CREATE TABLE`, `CREATE TRIGGER`… Hiện chỉ được chặn ở tầng Trino (`rules.json`) và bằng code chỉ `SELECT` của DE | Tạo user chỉ đọc (`CREATE SESSION` + `SELECT` trên 4 bảng), cho Spark và Trino dùng qua `.env`. Không phải sửa code DE vì code đọc `ORACLE_APP_USER` từ biến môi trường. Làm sau khi nhóm duyệt |
| XE 21c không còn bản vá | Image build 30/09/2024 | Cổng chỉ mở `127.0.0.1`. Lộ trình sau 12/12: `gvenzl/oracle-free:23.26.x-slim` + `ORACLE_DATABASE=XEPDB1` |

## 5. Lệnh để chạy lại

```bash
# O1
docker inspect oracle-db --format '{{.Config.Image}} {{.State.Health.Status}} {{.HostConfig.Memory}} {{.HostConfig.CapAdd}} {{json .HostConfig.PortBindings}}'
# O2, O4 (mục 6, 8), toàn hạ tầng
python infrastructure/scripts/platform_check.py
# O5: chạy đọc thật
docker compose exec -T airflow-scheduler airflow tasks test customers_pipeline bronze_oracle <ngày>
# O5: bằng chứng phía Oracle (đăng nhập SYSTEM; mật khẩu lấy từ biến trong container, không in ra)
#   select statistic_name, value from v$segment_statistics where owner='LAKEHOUSE' and object_type='TABLE' and statistic_name='db block changes';
#   select command_type, count(*), sum(executions) from v$sql where parsing_schema_name='LAKEHOUSE' group by command_type;
# O6
docker compose restart oracle-db
# O7
python infrastructure/scripts/quet_log.py --since <giờ UTC lúc bật stack>
```

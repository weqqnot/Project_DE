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
- Trino: tài khoản trong `password.db` (hash bcrypt); shared secret nội bộ trong `files/shared_secret` (cả hai do service `trino-auth-init` tạo từ `.env`).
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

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

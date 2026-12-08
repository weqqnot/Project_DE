# Ghi chú thiết kế Ops Dashboard trên Superset

> Để dựng dashboard đang được tạo từ code trên máy thành viên, dùng [hướng dẫn dựng Ops Dashboard](ops-dashboard-quickstart.md). Tài liệu này là phần tham khảo nếu muốn tự thiết kế thêm dataset/chart bằng giao diện.

## 1. Dữ liệu hiện có và những điểm còn thiếu

### Có thể làm ngay với kết nối `airflow_db`

- DAG Runs: trạng thái, loại lần chạy, thời điểm bắt đầu/kết thúc và thời lượng từ `public.dag_run`.
- Task Instances: trạng thái, thời lượng, số lần thử từ `public.task_instance`.
- DAG được đăng ký, bật/tắt và tạm dừng: từ `public.dag`.

Các bảng này là metadata nội bộ của Airflow, không phải bảng log văn bản. Cấp cho Superset quyền `SELECT` tối thiểu; không cấp quyền ghi hoặc quyền quản trị Airflow.

### Docker metrics trong dashboard hiện tại

`monitoring/collect_docker.py` đọc Docker Engine API và ghi snapshot vào `airflow.ops.docker_container_metrics`. Script tự tạo schema/bảng nếu chưa có, nhưng hiện chỉ thu thập một lần mỗi khi được gọi; chưa có lịch chạy collector tự động.

Schema `ops` nằm trong PostgreSQL volume local của từng máy. Thành viên khác không nhận được rows từ Git; họ chạy collector trên máy mình để ghi snapshot từ các container local của họ. Chi tiết các bước xem [hướng dẫn dựng Ops Dashboard](ops-dashboard-quickstart.md).

Các bước SQL thủ công bên dưới là lựa chọn thay thế để tự tạo dataset/chart; không cần làm chúng nếu dùng các script dashboard trong repo.

## 2. Phác thảo dashboard và quy tắc width

Superset dùng lưới **12 cột** cho mỗi hàng. `width` là đơn vị lưới, không phải pixel. Tổng width các chart cùng hàng không được vượt 12.

| Bố cục một hàng | Tổng | Dùng khi |
|---|---:|---|
| 4 chart × 3 | 12 | KPI nhỏ, 4 chỉ số cùng mức ưu tiên |
| 3 chart × 4 | 12 | KPI có nhãn dài hơn |
| 2 chart × 6 | 12 | Biểu đồ hoặc bảng cần đọc chi tiết |
| 1 chart × 12 | 12 | Bảng chi tiết dài hoặc biểu đồ xu hướng chính |

Đừng kéo chart bằng mắt đến gần hết chiều ngang rồi xếp chart khác vào cùng hàng. Khi chỉnh dashboard, dùng kích thước/đường biên của chart và kiểm tra tổng width mỗi hàng. Nếu một hàng bị tràn hoặc chart bị ép quá hẹp, đổi thành hai hàng; đừng giảm font hay nhồi thêm chart.

### Thứ tự các hàng đề xuất

1. **KPI vận hành:** 4 thẻ, mỗi thẻ width 3 — tổng DAG đang hoạt động, DAG paused, DAG run failed trong khoảng thời gian chọn, task đang chạy.
2. **Tổng quan pipeline:** trạng thái DAG Runs (width 4) + xu hướng DAG Runs theo thời gian (width 8).
3. **DAG gần đây:** bảng DAG Run gần nhất, width 12.
4. **Task:** task theo trạng thái (width 4) + thời lượng Task theo thời gian (width 8).
5. **Hạ tầng:** bảng trạng thái dịch vụ (width 6) + CPU/RAM container theo thời gian (width 6). Chỉ thêm hàng này khi đã có nguồn metrics tương ứng.
6. **Chi tiết điều tra:** bảng task failed và lỗi gần đây, width 12.

Nên làm dashboard này thành một trang overview, sau đó thêm một dashboard chi tiết Pipeline nếu bảng bắt đầu quá dài. Tránh đặt tất cả storage, Spark, Trino, DQ và incident chart lên trang đầu; chỉ thêm khi đã có nguồn dữ liệu đáng tin cậy.

## 3. Tạo Virtual Dataset cho Airflow

### Bước 1 — Kiểm tra quyền và tên bảng

Trong **SQL → SQL Lab**, chọn database `airflow_db` và chạy:

```sql
-- Xác nhận tài khoản Superset đọc được các bảng metadata Airflow.
SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'public'
  AND table_name IN ('dag', 'dag_run', 'task_instance')
ORDER BY table_name;
```

Nếu thiếu bảng hoặc gặp lỗi quyền, nhờ quản trị PostgreSQL cấp quyền `SELECT` cho đúng user Superset. Không đổi dữ liệu trong các bảng metadata này.

### Bước 2 — Dataset danh sách DAG

Chọn **SQL Lab → Save → Save dataset**, đặt tên `airflow_dags`. Dataset này dùng để đếm DAG active, paused và inactive. Trong Airflow, `active/paused` là trạng thái DAG definition; `running/failed` là trạng thái DAG Run, không gộp chung một biểu đồ trạng thái.

```sql
-- Một dòng tương ứng một DAG đã được ghi nhận trong metadata DB.
SELECT
    dag_id,
    is_active,
    is_paused,
    CASE
        WHEN NOT is_active THEN 'inactive'
        WHEN is_paused THEN 'paused'
        ELSE 'active'
    END AS dag_status
FROM public.dag;
```

Tạo KPI từ dataset này:

- Tổng DAG: `COUNT(dag_id)`.
- Active: lọc `dag_status = 'active'`, metric `COUNT(dag_id)`.
- Paused: lọc `dag_status = 'paused'`, metric `COUNT(dag_id)`.
- Nếu cần hiển thị DAG inactive, tạo thêm KPI hoặc bảng riêng; đừng gộp inactive vào paused.

### Bước 3 — Dataset DAG Runs

Lưu câu SQL sau thành dataset `airflow_dag_runs`. Câu truy vấn giữ một dòng cho mỗi run để Superset tự nhóm theo thời gian, trạng thái hoặc DAG ID.

```sql
-- Một dòng tương ứng một lần chạy DAG.
-- duration_seconds là NULL khi run chưa kết thúc, để không đánh đồng
-- run đang chạy với run hoàn thành có thời lượng bằng 0.
SELECT
    dag_id,
    run_id,
    run_type,
    state AS run_status,
    execution_date,
    start_date,
    end_date,
    CASE
        WHEN start_date IS NOT NULL AND end_date IS NOT NULL
        THEN EXTRACT(EPOCH FROM (end_date - start_date))
        ELSE NULL
    END AS duration_seconds
FROM public.dag_run;
```

Tạo chart:

- **DAG Runs theo trạng thái:** chart Pie/Donut hoặc Bar; dimension `run_status`, metric `COUNT(run_id)`.
- **Xu hướng thành công/thất bại:** Time-series Bar; time column `execution_date`, metric `COUNT(run_id)`, group by `run_status`; lọc các trạng thái cần theo dõi.
- **Bảng DAG Run gần nhất:** Table; các cột `dag_id`, `run_id`, `run_status`, `run_type`, `execution_date`, `start_date`, `end_date`, `duration_seconds`; sort `start_date` giảm dần.
- **DAG failed gần đây:** duplicate chart bảng run, thêm filter `run_status = failed`.
- **Thời lượng DAG:** Big Number/Time-series dựa trên `duration_seconds`; loại bỏ giá trị NULL và chọn khoảng ngày qua native time filter.

`COUNT(run_id)` là số **lượt chạy**, không phải số DAG khác nhau. Đặt tên KPI là “DAG Runs” nếu đang đếm lượt chạy; chỉ dùng “Số DAG” khi đếm `dag_id` duy nhất.

### Bước 4 — Dataset Task Instances

Lưu câu SQL thành dataset `airflow_task_instances`.

```sql
-- Một dòng tương ứng một Task Instance trong một DAG Run.
-- Thời lượng chỉ có giá trị khi task đã có cả thời điểm bắt đầu và kết thúc.
SELECT
    dag_id,
    task_id,
    run_id,
    state AS task_status,
    start_date,
    end_date,
    CASE
        WHEN start_date IS NOT NULL AND end_date IS NOT NULL
        THEN EXTRACT(EPOCH FROM (end_date - start_date))
        ELSE NULL
    END AS duration_seconds,
    try_number,
    max_tries,
    GREATEST(COALESCE(try_number, 1) - 1, 0) AS retry_count
FROM public.task_instance;
```

Tạo chart:

- **Task theo trạng thái:** Bar; dimension `task_status`, metric `COUNT(task_id)`. Dùng native filter theo khoảng thời gian/DAG nếu cần.
- **Task đang chạy:** Big Number; filter `task_status = running`, metric `COUNT(task_id)`.
- **Task failed gần đây:** Table; filter `task_status = failed`, sort `start_date` giảm dần.
- **Thời gian thực thi:** Time-series Line/Bar; time column `start_date`, metric `AVG(duration_seconds)`; bỏ task chưa có `end_date`.
- **Task detail:** Table width 12; gồm `dag_id`, `task_id`, `run_id`, `task_status`, thời điểm, `duration_seconds`, `try_number`, `max_tries`, `retry_count`.

`retry_count` ở đây là ước lượng từ `try_number - 1`; nó không cho biết chính xác từng attempt thất bại. Không dùng số Task failed thay cho số lần retry. Thông báo lỗi đầy đủ thường nằm trong log Task, không nằm trong các cột cơ bản của `task_instance`; cung cấp link/mở log Airflow để điều tra thay vì bịa cột `error_message`.

### Bước 5 — Tạo chart và native filters

Với mỗi dataset vừa lưu:

1. Vào **Charts → + Chart**, chọn dataset và chart phù hợp ở trên.
2. Trong tab **Data**, chọn metric, dimension và cột thời gian đúng tên. Đặt tên chart dễ phân biệt `DAG Run` với `DAG`.
3. Chọn **Save**, lưu chart vào workspace hiện tại.
4. Mở dashboard, bật **Edit dashboard → Add charts** để thêm chart.
5. Bật **Edit filters → Add/Edit filters** và thêm filter thời gian cùng `dag_id`. Chỉ áp dụng filter cho chart dùng dataset có cột tương ứng.
6. Lưu dashboard, đổi sang chế độ xem, chọn một DAG và một khoảng thời gian để kiểm tra các chart có lọc đồng bộ.

Tên menu có thể hơi khác tùy phiên bản Superset. Nếu chart không hiện dữ liệu, mở chart riêng và chạy lại truy vấn trước khi chỉnh bố cục.

## 4. Service health không phải Docker health

Dashboard hiện tại đọc health/resource metrics từ Docker Engine qua `monitoring/collect_docker.py`; repo không dùng `ops.service_health` làm nguồn cho các chart Docker. Nếu sau này cần đo endpoint HTTP/TCP riêng, hãy thiết kế collector và bảng tương ứng riêng, không dùng dữ liệu đó thay cho Docker Healthcheck.

## 5. Bổ sung CPU/RAM/disk và trạng thái Docker

Collector hiện tại lưu `collected_at`, tên/image container, trạng thái Docker, health status, CPU, RAM và writable-layer size. Dataset `mon_docker_containers` trong `monitoring/superset_datasets.py` chọn snapshot mới nhất cho mỗi container từ `ops.docker_container_metrics`; điểm điều phối setup nằm ở `monitoring/superset_dashboard_setup.py`.

Để có snapshot mới, chạy collector trước khi refresh dashboard. `docker stats` không tự lưu lịch sử; nếu muốn chart lịch sử theo thời gian hoặc cập nhật tự động, cần triển khai thêm lịch chạy collector. `disk_size_mb` là dung lượng writable layer, không phải tổng dung lượng host hay Docker volumes. Container không khai báo healthcheck được hiển thị `UNKNOWN`.

## 6. Kiểm tra số liệu trước khi bàn giao

Đối chiếu cùng một khoảng thời gian giữa Superset và Airflow UI:

1. Lọc đúng DAG ID và khoảng thời gian.
2. So sánh một vài `run_id`, `state`, `start_date`, `end_date` với trang DAG Runs trong Airflow.
3. So sánh Task Instance theo `dag_id`, `task_id`, `run_id` với trang task trong Airflow.
4. Đảm bảo run/task đang chạy có duration NULL thay vì duration giả bằng 0.
5. Kiểm tra timestamp/timezone; chọn timezone dashboard phù hợp với Asia/Ho_Chi_Minh.
6. Nếu dùng `ops`, xác nhận `MAX(collected_at)` đang tăng và collector không báo lỗi.
7. Xác nhận chart đếm lượt chạy không bị trình bày thành số DAG duy nhất.

## 7. Thứ tự triển khai đề xuất

Với dashboard đã có trong repo, dùng [hướng dẫn dựng Ops Dashboard](ops-dashboard-quickstart.md): bật stack, cài dependency, chạy collector một lần, rồi chạy `monitoring/draw_dashboard.py`. Chỉ dùng các bước SQL thủ công phía trên nếu muốn tạo một dashboard khác hoặc thay đổi dataset/chart riêng.

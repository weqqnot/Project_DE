# 11. Phát triển: sửa code, thêm bảng, chạy test

Dành cho người sửa pipeline. Kiến trúc tổng thể: [03-kien-truc.md](03-kien-truc.md). Mô hình dữ liệu: [04-mo-hinh-du-lieu.md](04-mo-hinh-du-lieu.md).

---

## 1. Cấu trúc thư mục

```
project-de/
├── .env.example                 Mẫu cấu hình -> copy thành .env (02-cau-hinh-env.md)
├── docker-compose.yml           19 service hạ tầng
├── requirements.txt, pytest.ini Phụ thuộc và cấu hình test
├── data/<bảng>/YYYY-MM-DD.csv   Nguồn CSV (không có trong Git)
├── backups/                     Bản sao lưu Postgres / Oracle (không có trong Git)
├── docs/                        Tài liệu (bộ 01–11) + docs/platform (biên bản diễn tập, bàn giao)
├── infrastructure/
│   ├── airflow/
│   │   ├── dags/                full_pipeline_dag.py, bronze_dag.py, silver_dag.py, gold_dag.py;
│   │   │                        *_pipeline.py (cách cũ theo từng bảng); alert_smoke_test.py
│   │   ├── plugins/             dag_common.py (tạo task, email, tham số chung)
│   │   │                        spark_job_operator.py (mã thoát 99 / 3)
│   │   └── logs/                Log task (không có trong Git)
│   ├── backup/pg_backup.sh      Sao lưu Postgres
│   ├── minio/init-minio.sh      Bucket, versioning, tài khoản ứng dụng
│   ├── postgres/init/           Tạo DB và role cho Airflow, Superset, Iceberg
│   ├── spark/                   Dockerfile + conf/spark-defaults.conf
│   ├── superset/                Dockerfile, superset_config.py, canh_bao/*.sql (SQL cảnh báo)
│   ├── trino/                   etc/ (catalog, rules.json), init-auth.sh, .auth/ (không có trong Git)
│   └── scripts/                 dang_ky_trino_superset.py, tao_canh_bao_superset.py, chay_spark_sql.py
├── monitoring/                  Script thu thập Docker metrics (ngoài luồng pipeline chính)
├── src/                         Code Spark, mount vào /opt/airflow/src
│   ├── config/                  bronze_tables / silver_tables / gold_tables / dq_rules (.yaml)
│   ├── sql/ddl/<namespace>/     DDL từng bảng Iceberg
│   ├── common/                  Dùng chung: Spark session, ghi Iceberg (MERGE, SCD2), DQ, audit, watermark
│   ├── ingestion/               bronze_ingestor.py: Oracle / CSV -> Bronze
│   ├── transform/               silver_runner.py + tables/<bảng>.py: Bronze -> Silver
│   └── serving/                 gold_runner.py + tables/<bảng>.py: Silver -> Gold
└── tests/                       pytest (Spark local + Iceberg catalog trong bộ nhớ)
```

Code trong `src/` và DAG trong `infrastructure/airflow/dags` được mount vào container: sửa xong là lần chạy sau dùng bản mới, không cần build lại image. Sửa `plugins/` thì `docker compose restart airflow-scheduler airflow-webserver`.

---

## 2. Quy ước viết code

- Code để người mới đọc được: mỗi hàm có docstring kèm **ví dụ** đầu vào/đầu ra; hàm dài chia bước đánh số (`# 1. ...`, `# 2. ...`).
- Cấu hình bảng nằm trong `src/config/*.yaml`, không viết cứng trong runner. Thêm bảng không phải sửa runner.
- Silver dùng thuật ngữ bảng master / bảng giao dịch. `dim` / `fact` chỉ dùng ở Gold.
- Silver SCD2 chỉ có 3 cột `valid_from`, `valid_to`, `is_current`; quarantine chỉ ghi thêm.
- Gold ghi copy-on-write + MERGE theo khoá, không ghi đè cả bảng.
- Job thoát bằng mã có nghĩa: `99` không có dữ liệu mới (Bronze), `3` lỗi DQ. Đổi mã thì đổi cả `spark_job_operator.py`.
- Không đưa mật khẩu vào code hoặc log; lấy từ biến môi trường.

---

## 3. Thêm hoặc sửa một bảng

Hướng dẫn chi tiết nằm ở **đầu mỗi file yaml**. Tóm tắt:

| Tầng | Bước |
|---|---|
| Bronze | 1. Khai báo bảng và ánh xạ cột trong `src/config/bronze_tables.yaml`. 2. Tạo `src/sql/ddl/bronze/<bảng>.sql` (cột nghiệp vụ + cột kỹ thuật `_ingested_at`, `_batch_code`, `_batch_id`, `_source_system`, `_source_file`, `_file_date`). 3. Thêm task trong `bronze_dag.py` (`bronze_task(table, source, task_id=...)`) |
| Silver | 1. Khai báo trong `src/config/silver_tables.yaml` (`primary_key`, `natural_keys`, `scd_type`, `tracked_columns`, `depends_on`). 2. Viết class kế thừa `BaseSilver` trong `src/transform/tables/<bảng>.py`: `rules` (luật DQ từng dòng) và `transform` (làm sạch). 3. Tạo `src/sql/ddl/silver/<bảng>.sql`. 4. Thêm `silver_task("<bảng>")` và thứ tự trong `silver_dag.py` |
| Gold | 1. Khai báo trong `src/config/gold_tables.yaml` (`write_mode`, `primary_key`, `reconcile_*`, `depends_on`). 2. Viết class kế thừa `BaseGold` trong `src/serving/tables/<bảng>.py`. 3. Tạo `src/sql/ddl/gold/<bảng>.sql` (copy-on-write). 4. Thêm `gold_task("<bảng>")` và thứ tự trong `gold_dag.py` |

Bảng chưa tồn tại thì job tự tạo từ DDL ở lần chạy đầu. **Đổi cột của bảng đã có** thì DDL không tự áp dụng: phải `ALTER TABLE` bằng Spark ([mục 5](#5-chạy-spark-sql-tay)), rồi mới chạy job.

Thêm luật DQ: mã mới khai báo trong `src/config/dq_rules.yaml`; luật từng dòng viết trong `rules` của bảng (`not_null(...)`, `Rule("DQ-02", "mô tả", điều_kiện_vi_phạm)`). Cập nhật [05-chat-luong-du-lieu.md](05-chat-luong-du-lieu.md).

---

## 4. Chạy một job tay

Chạy khi không có lượt pipeline nào đang chạy (hai job cùng ghi một bảng sẽ xung đột):

```powershell
docker compose exec airflow-scheduler spark-submit --master "local[2]" /opt/airflow/src/ingestion/bronze_ingestor.py --source csv --tables sales
docker compose exec airflow-scheduler spark-submit --master "local[2]" /opt/airflow/src/transform/silver_runner.py --tables customers
docker compose exec airflow-scheduler spark-submit --master "local[2]" /opt/airflow/src/serving/gold_runner.py --tables dim_customers
```

**Đúng khi thấy:** lệnh kết thúc với mã thoát 0 (hoặc 99 nếu Bronze không có gì mới); `audit.etl_run_log` có dòng mới với `dag_id` trống.

Thử một DAG trọn vẹn mà không cần lịch: `docker compose exec airflow-scheduler airflow dags test silver`.

---

## 5. Chạy Spark SQL tay

Lệnh ghi (`ALTER TABLE`, `DELETE`, `CALL ... rollback_to_snapshot`) chạy bằng Spark, vì Superset chỉ đọc. Viết các câu vào một file, cách nhau bằng dòng `---`:

```powershell
docker cp infrastructure/scripts/chay_spark_sql.py airflow-scheduler:/tmp/chay_spark_sql.py
docker cp lenh.sql airflow-scheduler:/tmp/lenh.sql
docker exec airflow-scheduler spark-submit --master "local[2]" /tmp/chay_spark_sql.py /tmp/lenh.sql
```

Trong Spark, bảng có tiền tố `lakehouse.` (vd `lakehouse.silver.sales`); giờ là UTC.

---

## 6. Test

Cần Python 3 và **Java 17** trên máy (PySpark chạy local). Test dùng Iceberg catalog trong bộ nhớ, không cần Docker.

```powershell
pip install -r requirements.txt pytest
python -m pytest
```

**Đúng khi thấy:** dòng cuối `N passed`, không có `failed`.

- Test hiện có: `tests/silver/` (`test_silver_transform.py`, `test_scd2.py`, `test_bronze_to_silver.py`). `tests/gold/` còn trống.
- Tiện ích dùng chung: `tests/testkit.py` (Spark session test, tắt Iceberg vectorized reader giống `spark-defaults.conf`).
- Chỉ chạy một file: `python -m pytest tests/silver/test_scd2.py -v`.

---

## 7. Trước khi gửi thay đổi

1. `python -m pytest` đạt.
2. Chạy thử trên stack: trigger `full_pipeline_DAG`, kiểm tra mọi task xanh và DQ PASS ([05-chat-luong-du-lieu.md mục 4](05-chat-luong-du-lieu.md#4-xem-kết-quả)).
3. Chạy lại lần nữa: số dòng không đổi, Bronze *skipped* (không nhân đôi).
4. Cập nhật tài liệu liên quan trong bộ 01–11. Mỗi thông tin chỉ ghi ở **một** tài liệu, nơi khác dẫn link tới.
5. Không commit `.env`, `data/`, `backups/`, `infrastructure/trino/.auth/`.

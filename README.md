# Project DE — Lakehouse bán lẻ (Bronze → Silver → Gold)

Dữ liệu bán hàng từ Oracle và CSV được Spark nạp qua 3 tầng Bronze → Silver → Gold, lưu dạng bảng Iceberg trên MinIO. Airflow điều phối hằng ngày. Người dùng truy vấn bằng Superset SQL Lab qua Trino.

```mermaid
flowchart LR
    Source[Oracle + CSV] --> Spark
    Airflow -->|gửi job| Spark
    Spark -->|Bronze / Silver / Gold| Iceberg[Iceberg REST]
    Iceberg --> MinIO[MinIO · bucket lakehouse]
    Trino -->|đọc bảng| Iceberg
    SQLLab[Superset SQL Lab] --> Trino
```

## Bắt đầu nhanh

Máy Windows, Docker Desktop (WSL 2, RAM Docker ≥ 8 GB), Git, Python 3. Làm đầy đủ theo **[docs/01-cai-dat.md](docs/01-cai-dat.md)**; tóm tắt:

```powershell
Copy-Item .env.example .env          # rồi điền AIRFLOW__CORE__FERNET_KEY và mật khẩu (docs/02)
# tạo chứng chỉ + tài khoản Trino: docs/01-cai-dat.md bước 5
docker compose up -d --build
python infrastructure/scripts/dang_ky_trino_superset.py --env-file .env
```

Rồi mở Airflow http://localhost:8083, bật `bronze`, `silver`, `gold`, `full_pipeline_DAG` và trigger `full_pipeline_DAG`.

## Tài liệu

| Tài liệu | Dành cho | Nội dung |
|---|---|---|
| [01-cai-dat.md](docs/01-cai-dat.md) | Người dựng máy mới | Cài đặt từng bước, có kết quả để đối chiếu |
| [02-cau-hinh-env.md](docs/02-cau-hinh-env.md) | Người dựng, vận hành | Ý nghĩa từng biến `.env`, đổi mật khẩu sau khi đã chạy |
| [03-kien-truc.md](docs/03-kien-truc.md) | Mọi người | Luồng dữ liệu, watermark, điều phối, 19 service và cổng, RAM |
| [04-mo-hinh-du-lieu.md](docs/04-mo-hinh-du-lieu.md) | DE, người phân tích | Bảng từng tầng, khoá, SCD2, star schema, luật nghiệp vụ BR |
| [05-chat-luong-du-lieu.md](docs/05-chat-luong-du-lieu.md) | DE, vận hành | Luật DQ-01…08, quarantine, kết quả kiểm tra, cảnh báo Superset |
| [06-van-hanh-pipeline.md](docs/06-van-hanh-pipeline.md) | Vận hành | DAG và công tắc, chạy, theo dõi, xử lý lại khoảng ngày (backfill), email |
| [07-xu-ly-su-co.md](docs/07-xu-ly-su-co.md) | Vận hành | Lỗi hạ tầng, job Spark, lùi lô sai, dựng lại bảng, phản ứng cảnh báo |
| [08-sao-luu-khoi-phuc.md](docs/08-sao-luu-khoi-phuc.md) | Vận hành | Sao lưu Postgres / Oracle, khôi phục catalog, snapshot, dọn dẹp |
| [09-tai-khoan-phan-quyen.md](docs/09-tai-khoan-phan-quyen.md) | Quản trị | Tài khoản từng hệ thống, quyền Trino, đổi mật khẩu |
| [10-huong-dan-nguoi-dung.md](docs/10-huong-dan-nguoi-dung.md) | Người dùng dữ liệu | Dùng SQL Lab, bảng Gold, quy ước, câu SQL mẫu |
| [11-phat-trien.md](docs/11-phat-trien.md) | Người sửa code | Cấu trúc repo, thêm bảng, chạy job tay, test |

## Lưu ý

- Mật khẩu chỉ nằm trong `.env` (không đưa lên Git).
- Dừng hệ thống bằng `docker compose stop`. **Không** dùng `docker compose down -v`: lệnh này xoá dữ liệu.

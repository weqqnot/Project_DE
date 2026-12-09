# Stack thử cô lập (`lakehouse_test`)

Dùng khi cần kiểm thử mà **không được đụng stack chính**: dựng mới từ một commit, chạy pipeline với dữ liệu giả, thử lỗi, thử khôi phục.

## 1. Stack thử tách khỏi stack chính ở đâu

| Thứ | Stack chính | Stack thử | Ai đảm bảo |
|---|---|---|---|
| Thư mục code | `C:\repo\Project_DE` | `C:\repo\Project_DE_test` (git worktree, đúng 1 commit) | `stack_thu.ps1 chuan-bi` |
| Tên project → volume, network | theo `.env` (hiện `projectde_clone_20261127`) | `lakehouse_test` (cố định bằng `name:` + `.env` thử) | `docker-compose.test.yml` |
| Tên container | `oracle-db`, `trino`, … | `t-oracle-db`, `t-trino`, … | `docker-compose.test.yml` |
| Cổng host | 1521, 8080–8088, 9000… | cộng 10000: 11521, 18080–18088, 19000… | `docker-compose.test.yml` (`!override`) |
| Bind mount (`backups/`, `logs/`, `.auth/`, `data/`) | trong thư mục chính | trong thư mục worktree | worktree riêng |
| Mật khẩu, khoá | `.env` thật | `.env` thử, sinh ngẫu nhiên, không in ra | `stack_thu.ps1 chuan-bi` |
| Chứng chỉ + tài khoản Trino | `.auth/` thật | `.auth/` riêng trong worktree | `stack_thu.ps1 chuan-bi` |
| Nơi nhận email | Mailpit chính (:8025) | Mailpit thử (:18025) | tên service `mailpit` trong mạng riêng |
| Dữ liệu nguồn | Oracle + CSV thật | **dữ liệu giả** từ `infrastructure/testdata/sinh_du_lieu_thu.py` | seed Oracle chỉ mount trong file override |

Cổng thử: Airflow http://localhost:18083 · Superset http://localhost:18088 · Trino https://localhost:18082 · Spark http://localhost:18080 · MinIO http://localhost:19001 · Mailpit http://localhost:18025.

## 2. Quy trình

```powershell
# 0. Máy 12 GB (WSL 8 GB) không đủ RAM chạy 2 stack -> dừng stack chính (dữ liệu giữ nguyên)
docker compose stop

# 1. Chuẩn bị: worktree + .env thử + dữ liệu giả + chứng chỉ/tài khoản Trino
.\infrastructure\scripts\stack_thu.ps1 chuan-bi -Commit <ma-commit-ban-giao>

# 2. Bật (build + 19 service). Script tự chặn nếu tên project không phải lakehouse_test
.\infrastructure\scripts\stack_thu.ps1 bat

# 3. Trong C:\repo\Project_DE_test: đăng ký Trino cho Superset, rồi nghiệm thu chỉ-đọc
cd C:\repo\Project_DE_test
python infrastructure\scripts\dang_ky_trino_superset.py --env-file .env
python infrastructure\scripts\platform_check.py --project lakehouse_test --env-file .env

# 4. Chạy pipeline (xem docs/dung-may-moi.md bước 10, nhưng ở cổng 18083), đối soát với
#    infrastructure\testdata\sinh-ra\ky_vong.json

# 5. Phép thử ghi + tiêm lỗi (chỉ chạy được trên project *_test)
python infrastructure\scripts\platform_check_ephemeral.py --project lakehouse_test --env-file .env

# 6. Dọn sạch rồi bật lại stack chính
cd C:\repo\Project_DE
.\infrastructure\scripts\stack_thu.ps1 tat
.\infrastructure\scripts\stack_thu.ps1 go-bo
docker compose start
```

## 3. Bộ dữ liệu giả

`sinh_du_lieu_thu.py` sinh dữ liệu **cố định** (cùng hạt giống ngẫu nhiên), nên số dòng kỳ vọng biết trước:

| Bảng | Oracle: bronze / silver / quarantine | CSV: bronze / silver / quarantine / bị loại do trùng |
|---|---|---|
| customers | 301 / 300 / 1 (DQ-01) | 202 / 200 / 1 (DQ-01) / 1 |
| stores | 21 / 20 / 1 (DQ-02) | 17 / 16 / 1 (DQ-01) / 0 |
| products | 102 / 100 / 2 (DQ-02, DQ-03) | 81 / 80 / 1 (DQ-01) / 0 |
| sales | 3003 / 3000 / 3 (DQ-02, DQ-05 ×2) | 2002 / 2000 / 2 (DQ-01, DQ-05) / 0 |

Tổng `quantity` dòng tốt: Oracle 9.084, CSV 5.997. Đợt 2 (`--dot2`): thêm 200 dòng sales Oracle (`oracle-dot2.sql`, chạy tay bằng sqlplus) và 150 dòng sales CSV (`data/sales/2026-12-02.csv`) để kiểm tra nạp tăng dần.

## 4. Giới hạn

- Chạy trên cùng máy với stack chính, nên **không** chứng minh được việc dựng trên máy thứ hai (khác hệ điều hành, khác bản Docker, mạng tải image).
- Dữ liệu giả nhỏ (~5.000 dòng sales), nên không đo được hiệu năng ở quy mô 1 triệu dòng của stack chính.
- Rollback: `stack_thu.ps1 tat` + `go-bo` xoá mọi thứ của stack thử. Stack chính không phụ thuộc vào file nào ở đây.

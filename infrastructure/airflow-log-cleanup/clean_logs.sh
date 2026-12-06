#!/bin/sh
# =====================================================================
# DỌN LOG TASK AIRFLOW CŨ (container airflow-log-cleanup, chạy 1 lần rồi thoát)
# =====================================================================
# Mỗi lần một task Airflow chạy, nó ghi 1 file log vào
#   ./infrastructure/airflow/logs/dag_id=.../run_id=.../task_id=.../attempt=N.log
# Airflow KHÔNG tự xoá các file này -> dùng lâu dài thì ổ đĩa đầy dần.
#
# Khi nào script chạy:
#   - Tự động: mỗi lần `docker compose up -d` (giống minio-init, airflow-init).
#   - Bằng tay: docker compose run --rm airflow-log-cleanup
# Chạy xong thì container dừng (Exited 0) -> không tốn RAM.
#
# Script làm 3 việc:
#   1. Xoá file log cũ hơn RETENTION_DAYS ngày.
#   2. Xoá các thư mục đã trống sau khi xoá file.
#   3. In dung lượng log còn lại.
#
# An toàn:
#   - Container chỉ thấy thư mục log của Airflow (gắn vào /logs).
#   - Log kiểm thử của DataOps (tests/dataops_task1/logs) KHÔNG được gắn
#     vào container này -> không thể bị xoá nhầm.
# =====================================================================

set -u

LOG_DIR="/logs"
RETENTION_DAYS="${AIRFLOW_LOG_RETENTION_DAYS:-30}"   # giữ log bao nhiêu ngày

echo "[log-cleanup] Don log Airflow cu hon $RETENTION_DAYS ngay"

# Bước 1: đếm rồi xoá file log cũ
old_files=$(find "$LOG_DIR" -type f -name '*.log' -mtime +"$RETENTION_DAYS" | wc -l)
find "$LOG_DIR" -type f -name '*.log' -mtime +"$RETENTION_DAYS" -delete

# Bước 2: xoá thư mục trống (không xoá chính thư mục gốc /logs)
find "$LOG_DIR" -mindepth 1 -type d -empty -delete

# Bước 3: báo kết quả
echo "[log-cleanup] Da xoa $old_files file. Dung luong log con lai: $(du -sh "$LOG_DIR" | cut -f1)"

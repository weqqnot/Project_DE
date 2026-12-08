#!/bin/sh
# =====================================================================
# SAO LƯU POSTGRES TỰ ĐỘNG (chạy trong container pg-backup)
# =====================================================================
# Postgres giữ 3 thứ quan trọng:
#   - Catalog Iceberg : "mục lục" chỉ tới mọi bảng dữ liệu trên MinIO.
#                       Mất DB này = không tìm lại được bảng nào.
#   - airflow         : lịch sử chạy pipeline, Connection, Variable.
#   - superset        : kết nối, câu SQL đã lưu, cảnh báo.
#
# Cách làm, lặp lại mỗi ngày:
#   1. Tạo thư mục tạm  /backups/<giờ UTC>.partial
#   2. Dump từng database vào đó (file .dump), thêm danh sách user (globals.sql)
#   3. Xong hết mới đổi tên bỏ đuôi ".partial" -> thư mục nào không có
#      ".partial" chắc chắn là bản đầy đủ.
#   4. Xoá bản cũ hơn RETENTION_DAYS ngày.
#
# /backups được gắn ra thư mục ./backups/postgres trên máy thật,
# nên vẫn còn kể cả khi chạy `docker compose down -v`.
# Khôi phục: docs/platform/van-hanh-platform.md mục 5.
# =====================================================================

# Gặp biến chưa khai báo thì dừng ngay (tránh lỗi gõ sai tên biến)
set -u

# File sao lưu có dữ liệu và mật khẩu đã băm -> chỉ chủ file được đọc
umask 077

# ---------- Cấu hình (đọc từ docker-compose.yml, có giá trị mặc định) ----------
BACKUP_DIR="/backups"
RETENTION_DAYS="${BACKUP_RETENTION_DAYS:-14}"       # giữ bản sao lưu bao nhiêu ngày
INTERVAL_SECONDS="${BACKUP_INTERVAL_SECONDS:-86400}" # bao lâu sao lưu một lần (86400 giây = 1 ngày)
DATABASES_TO_BACKUP="${BACKUP_DATABASES:-}"         # để trống = sao lưu tất cả

# ---------- Bước 1: chọn danh sách database cần sao lưu ----------
# Nếu không chỉ định, lấy MỌI database (trừ DB hệ thống "postgres" và template).
# Lý do: tên DB catalog có thể khác nhau giữa các máy (iceberg_catalog_lakehouse
# hoặc iceberg_catalog khi dùng file override). Lấy tất cả thì không sợ bỏ sót.
list_databases() {
    if [ -n "$DATABASES_TO_BACKUP" ]; then
        echo "$DATABASES_TO_BACKUP"
        return
    fi

    psql --dbname=postgres --no-align --tuples-only --command="
        SELECT datname
        FROM pg_database
        WHERE datistemplate = false
          AND datname <> 'postgres'
        ORDER BY datname"
}

# ---------- Bước 2 + 3: sao lưu một lần ----------
# Trả về 0 nếu thành công, 1 nếu có lỗi.
backup_once() {
    timestamp=$(date -u +%Y%m%dT%H%M%SZ)
    temp_dir="$BACKUP_DIR/$timestamp.partial"
    final_dir="$BACKUP_DIR/$timestamp"

    databases=$(list_databases)
    if [ -z "$databases" ]; then
        echo "[pg_backup] Khong tim thay database nao de sao luu" >&2
        return 1
    fi

    mkdir -p "$temp_dir" || return 1

    for db in $databases; do
        echo "[pg_backup] Dang sao luu database: $db"
        pg_dump --format=custom --file="$temp_dir/$db.dump" "$db" || return 1
    done

    # Danh sách user/role (không có dữ liệu bảng)
    pg_dumpall --globals-only --file="$temp_dir/globals.sql" || return 1

    # Đổi tên = đánh dấu "bản này đã đầy đủ"
    mv "$temp_dir" "$final_dir" || return 1
    echo "[pg_backup] OK $timestamp"
    return 0
}

# ---------- Bước 4: dọn bản cũ ----------
cleanup_old_backups() {
    # Bản dở dang (.partial) của lần lỗi, quá 60 phút
    find "$BACKUP_DIR" -mindepth 1 -maxdepth 1 -type d -name '*.partial' -mmin +60 -exec rm -rf {} \;
    # Bản đầy đủ nhưng cũ hơn RETENTION_DAYS ngày
    find "$BACKUP_DIR" -mindepth 1 -maxdepth 1 -type d -mtime +"$RETENTION_DAYS" -exec rm -rf {} \;
}

# ---------- Vòng lặp chính ----------
# Lần lỗi thì thử lại sau 5 phút thay vì chờ cả ngày.
# Ví dụ: khi Docker khởi động lại, container này có thể chạy trước khi Postgres
# sẵn sàng -> lần đầu lỗi "Connection refused"; 5 phút sau thử lại là được.
RETRY_SECONDS=300

# Dung em khi `docker compose stop`: script chay o PID 1 nen KHONG co trap thi bo qua tin hieu va bi SIGKILL.
# sleep chay nen + wait de tin hieu ngat duoc ngay ca luc dang cho (sleep chay truoc thi trap phai doi het gio ngu).
# Dang pg_dump do thi sh doi lenh xong moi chay trap -> ban sao luu khong bi cat giua chung (stop_grace_period 30s).
trap 'echo "[pg_backup] Nhan tin hieu dung, thoat"; exit 0' INT TERM

while true; do
    if backup_once; then
        # Healthcheck trong docker-compose.yml nhìn ngày sửa của file này:
        # quá 36 giờ chưa được cập nhật -> container báo "unhealthy".
        touch "$BACKUP_DIR/.last_success"
        cleanup_old_backups
        sleep "$INTERVAL_SECONDS" & wait $!
    else
        echo "[pg_backup] THAT BAI, thu lai sau $RETRY_SECONDS giay" >&2
        sleep "$RETRY_SECONDS" & wait $!
    fi
done

#!/bin/sh

set -u

umask 077

BACKUP_DIR="/backups"
RETENTION_DAYS="${BACKUP_RETENTION_DAYS:-14}"
INTERVAL_SECONDS="${BACKUP_INTERVAL_SECONDS:-86400}"
DATABASES_TO_BACKUP="${BACKUP_DATABASES:-}"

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

    pg_dumpall --globals-only --file="$temp_dir/globals.sql" || return 1

    mv "$temp_dir" "$final_dir" || return 1
    echo "[pg_backup] OK $timestamp"
    return 0
}

cleanup_old_backups() {
    find "$BACKUP_DIR" -mindepth 1 -maxdepth 1 -type d -name '*.partial' -mmin +60 -exec rm -rf {} \;
    find "$BACKUP_DIR" -mindepth 1 -maxdepth 1 -type d -mtime +"$RETENTION_DAYS" -exec rm -rf {} \;
}

RETRY_SECONDS=300

trap 'echo "[pg_backup] Nhan tin hieu dung, thoat"; exit 0' INT TERM

while true; do
    if backup_once; then
        touch "$BACKUP_DIR/.last_success"
        cleanup_old_backups
        sleep "$INTERVAL_SECONDS" & wait $!
    else
        echo "[pg_backup] THAT BAI, thu lai sau $RETRY_SECONDS giay" >&2
        sleep "$RETRY_SECONDS" & wait $!
    fi
done

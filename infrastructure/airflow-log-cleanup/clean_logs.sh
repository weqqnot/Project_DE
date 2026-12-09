#!/bin/sh

set -u

LOG_DIR="/logs"
RETENTION_DAYS="${AIRFLOW_LOG_RETENTION_DAYS:-30}"

echo "[log-cleanup] Don log Airflow cu hon $RETENTION_DAYS ngay"

old_files=$(find "$LOG_DIR" -type f -name '*.log' -mtime +"$RETENTION_DAYS" | wc -l)
find "$LOG_DIR" -type f -name '*.log' -mtime +"$RETENTION_DAYS" -delete

find "$LOG_DIR" -mindepth 1 -type d -empty -delete

echo "[log-cleanup] Da xoa $old_files file. Dung luong log con lai: $(du -sh "$LOG_DIR" | cut -f1)"

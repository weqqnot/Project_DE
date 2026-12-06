#!/bin/sh
# Dien thong tin xac thuc airflow_service vao cau hinh nginx (file trong /tmp, quyen 600) roi chay nginx khong root.
set -eu
umask 077
: "${TRINO_AIRFLOW_PASSWORD:?Thieu TRINO_AIRFLOW_PASSWORD}"
TRINO_BASIC_AUTH=$(printf '%s:%s' airflow_service "$TRINO_AIRFLOW_PASSWORD" | base64 | tr -d '\n')
export TRINO_BASIC_AUTH
envsubst '${TRINO_BASIC_AUTH}' < /etc/nginx/trino-proxy.conf.template > /tmp/nginx.conf
unset TRINO_BASIC_AUTH TRINO_AIRFLOW_PASSWORD
exec nginx -c /tmp/nginx.conf -g 'daemon off;'

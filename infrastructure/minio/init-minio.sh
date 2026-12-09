#!/bin/sh
# Chay 1 lan moi khi `docker compose up` (service minio-init, dung root key):
#   1. Voi moi bucket trong MINIO_APP_BUCKETS (mac dinh "lakehouse"; may dang dung bucket khac, vd "warehouse,lakehouse",
#      khai bao trong .env): tao bucket, bat versioning + luat tu xoa ban cu sau 7 ngay.
#      Versioning giup khoi phuc file Iceberg bi xoa/ghi de nham (vd xoa nham bang, khoi phuc catalog tu pg_dump cu).
#   2. Tao user ung dung MINIO_APP_ACCESS_KEY voi policy lakehouse-rw: chi doc/ghi/xoa object trong cac bucket tren,
#      khong tao/xoa bucket, khong quan tri IAM. Spark, Trino, REST catalog dung user nay (x-s3-env), root chi de quan tri.
# Idempotent: chay lai chi cap nhat lai cung cau hinh / mat khau / danh sach bucket.
# Rollback: dat lai x-s3-env ve MINIO_ROOT_* trong docker-compose.yml; `mc admin user remove local <key>`;
#           `mc version suspend local/<bucket>` + `mc ilm rule rm --all --force local/<bucket>`.
set -eu
MC="mc --config-dir /tmp/mc"
BUCKETS=$(echo "${MINIO_APP_BUCKETS:-lakehouse}" | tr ',' ' ')

# Entrypoint Bitnami bat MinIO tam de tao bucket, tat, roi moi khoi dong that: healthcheck co the "healthy"
# trong pha tam -> moi lenh deu thu lai toi da 20 lan x 3 giay thay vi that bai ngay.
retry() {
  # Loi cua cac lan thu chua cuoi (vd "connection refused" khi MinIO dang o pha tam) la du kien
  # -> giu vao file, chi in ra khi het 20 lan. Lan thanh cong van in stderr cua no (canh bao that).
  # Khong in "$*": lenh `alias set` chua mat khau root; chi in ten lenh ($1, va lenh con mc $4 $5).
  n=1
  until "$@" 2>/tmp/retry.err; do
    if [ "$n" -ge 20 ]; then
      echo "That bai sau $n lan: $1 $4 $5" >&2
      cat /tmp/retry.err >&2
      return 1
    fi
    n=$((n + 1)); sleep 3
  done
  cat /tmp/retry.err >&2
}

retry $MC alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
retry $MC ready local >/dev/null

# Ban cu (noncurrent) giu 7 ngay de cuu file bi xoa/ghi de nham; don delete marker het han
cat > /tmp/ilm.json <<'JSON'
{"Rules": [{"ID": "expire-noncurrent-7d", "Status": "Enabled", "Filter": {"Prefix": ""},
  "NoncurrentVersionExpiration": {"NoncurrentDays": 7},
  "Expiration": {"ExpiredObjectDeleteMarker": true}}]}
JSON
ilm_import() { $MC ilm import "local/$1" < /tmp/ilm.json; }

BUCKET_ARNS=""
OBJECT_ARNS=""
for b in $BUCKETS; do
  retry $MC mb --ignore-existing "local/$b"
  retry $MC version enable "local/$b"
  retry ilm_import "$b"
  BUCKET_ARNS="${BUCKET_ARNS:+$BUCKET_ARNS, }\"arn:aws:s3:::$b\""
  OBJECT_ARNS="${OBJECT_ARNS:+$OBJECT_ARNS, }\"arn:aws:s3:::$b/*\""
done

# Quyen toi thieu cho Iceberg (S3FileIO, Trino native S3): liet ke bucket, doc/ghi/xoa object, multipart upload
cat > /tmp/lakehouse-rw.json <<JSON
{"Version": "2012-10-17", "Statement": [
  {"Effect": "Allow",
   "Action": ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"],
   "Resource": [$BUCKET_ARNS]},
  {"Effect": "Allow",
   "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
   "Resource": [$OBJECT_ARNS]}]}
JSON
retry $MC admin policy create local lakehouse-rw /tmp/lakehouse-rw.json >/dev/null
retry $MC admin user add local "$MINIO_APP_ACCESS_KEY" "$MINIO_APP_SECRET_KEY" >/dev/null
user_has_policy() { $MC admin user info local "$MINIO_APP_ACCESS_KEY" | grep -q "lakehouse-rw"; }
if ! user_has_policy; then
  retry $MC admin policy attach local lakehouse-rw --user "$MINIO_APP_ACCESS_KEY" >/dev/null
fi
echo "MinIO: bucket [$BUCKETS] (versioning + ILM) va user ung dung $MINIO_APP_ACCESS_KEY (lakehouse-rw) da san sang"

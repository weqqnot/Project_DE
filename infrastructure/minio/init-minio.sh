#!/bin/sh
set -eu
MC="mc --config-dir /tmp/mc"
BUCKETS=$(echo "${MINIO_APP_BUCKETS:-lakehouse}" | tr ',' ' ')

retry() {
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

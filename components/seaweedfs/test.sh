#!/usr/bin/env bash
# Smoke test: boot alone, then exercise the S3 API with curl SigV4 (no extra tools):
# write/read/list, anonymous and wrong-credential refusal, multipart upload, persistence over a restart.
set -euo pipefail
cd "$(dirname "$0")"
KEY=${S3_ACCESS_KEY:-hqs-access-key}; SECRET=${S3_SECRET_KEY:-hqs-secret-key}; BUCKET=${S3_BUCKET:-warehouse}
URL=http://localhost:8333/$BUCKET
P=hqs-seaweedfs
s3() { curl -fsS --aws-sigv4 "aws:amz:us-east-1:s3" --user "$KEY:$SECRET" "$@"; }
status() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
fail() { echo "FAIL: $*"; exit 1; }

TMP=$(mktemp -d)
trap 'docker compose -p $P down -v >/dev/null 2>&1; rm -rf "$TMP"' EXIT
docker compose -p $P up -d --wait

# 1. write, read back, list
echo "hello iceberg" | s3 -X PUT --data-binary @- "$URL/smoke/hello.txt"
[ "$(s3 "$URL/smoke/hello.txt")" = "hello iceberg" ] || fail "read-back differs"
s3 "$URL?list-type=2&prefix=smoke/" | grep -q "smoke/hello.txt" || fail "object not listed"

# 2. refusals, while the object exists
[ "$(status "$URL/smoke/hello.txt")" = 403 ] || fail "anonymous read allowed"
[ "$(status --aws-sigv4 "aws:amz:us-east-1:s3" --user "$KEY:wrong-secret" "$URL/smoke/hello.txt")" = 403 ] || fail "wrong secret accepted"

# 3. multipart upload (5 MiB + 1 MiB), as large Parquet files would be written
head -c 5242880 /dev/urandom > "$TMP/p1"; head -c 1048576 /dev/urandom > "$TMP/p2"; cat "$TMP/p1" "$TMP/p2" > "$TMP/whole"
ID=$(s3 -X POST "$URL/smoke/big.bin?uploads" | sed -n 's:.*<UploadId>\(.*\)</UploadId>.*:\1:p')
[ -n "$ID" ] || fail "multipart: no upload id"
BODY="<CompleteMultipartUpload>"
for n in 1 2; do
  ETAG=$(s3 -D - -o /dev/null -X PUT --data-binary @"$TMP/p$n" "$URL/smoke/big.bin?partNumber=$n&uploadId=$ID" | tr -d '\r' | sed -n 's/^[Ee][Tt]ag: *//p')
  [ -n "$ETAG" ] || fail "multipart: no etag for part $n"
  BODY+="<Part><PartNumber>$n</PartNumber><ETag>$ETAG</ETag></Part>"
done
s3 -X POST -d "$BODY</CompleteMultipartUpload>" "$URL/smoke/big.bin?uploadId=$ID" >/dev/null
s3 "$URL/smoke/big.bin" | cmp - "$TMP/whole" || fail "multipart object differs"

# 4. persistence: data survives a restart
docker compose -p $P restart >/dev/null 2>&1
docker compose -p $P up -d --wait >/dev/null 2>&1
[ "$(s3 "$URL/smoke/hello.txt")" = "hello iceberg" ] || fail "object lost after restart"
s3 "$URL/smoke/big.bin" | cmp - "$TMP/whole" || fail "multipart object lost after restart"

# 5. delete
s3 -X DELETE "$URL/smoke/hello.txt"
s3 -X DELETE "$URL/smoke/big.bin"
echo "ok: seaweedfs S3 write/read/list, refusals, multipart, restart persistence, delete"

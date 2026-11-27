#!/usr/bin/env bash
# Smoke test: boot Trino with Polaris and the object store, then with SQL: the catalog and the layer
# namespaces are visible, a table can be created, written, read and (the real check) its data file lands in S3,
# and the table survives a Trino restart.
set -euo pipefail
cd "$(dirname "$0")"
KEY=${S3_ACCESS_KEY:-hqs-access-key}; SECRET=${S3_SECRET_KEY:-hqs-secret-key}
fail() { echo "FAIL: $*"; exit 1; }

DC=(docker compose -p hqs-trino -f test.compose.yaml)
trap '"${DC[@]}" down -v >/dev/null 2>&1' EXIT
"${DC[@]}" up -d --wait
sql() { "${DC[@]}" exec -T trino trino --output-format=CSV_UNQUOTED --execute "$1"; }

# 1. the Polaris namespaces are visible as schemas
SCHEMAS=$(sql "SHOW SCHEMAS FROM lakehouse")
for s in raw curated; do echo "$SCHEMAS" | grep -qx "$s" || fail "schema $s not visible: $SCHEMAS"; done

# 2. create, write, read through Trino (Trino -> Polaris REST -> S3)
sql "CREATE TABLE lakehouse.raw.smoke (id bigint, metric varchar, event_ts timestamp(6) with time zone)" >/dev/null
sql "INSERT INTO lakehouse.raw.smoke VALUES (1, 'heart_rate', TIMESTAMP '2026-10-01 08:00:00 UTC'), (2, 'steps', TIMESTAMP '2026-10-01 08:05:00 UTC')" >/dev/null
[ "$(sql "SELECT count(*) FROM lakehouse.raw.smoke")" = 2 ] || fail "row count after insert is not 2"
[ "$(sql "SELECT metric FROM lakehouse.raw.smoke WHERE id = 2")" = steps ] || fail "wrong row read back"

# 3. the data file is really in the object store (path from Iceberg's own $files table, read with our S3 keys)
FILE=$(sql 'SELECT file_path FROM lakehouse.raw."smoke$files" LIMIT 1')
[ -n "$FILE" ] || fail "no data file listed"
SIZE=$(curl -fsS --aws-sigv4 "aws:amz:us-east-1:s3" --user "$KEY:$SECRET" "http://localhost:8333/${FILE#s3://}" | wc -c) \
  || fail "data file not readable in S3: $FILE"
[ "$SIZE" -gt 0 ] || fail "empty data file: $FILE"

# 4. still there after a Trino restart (state is in Polaris and S3, not in Trino)
"${DC[@]}" restart trino >/dev/null 2>&1; "${DC[@]}" up -d --wait >/dev/null 2>&1
[ "$(sql "SELECT count(*) FROM lakehouse.raw.smoke")" = 2 ] || fail "table lost after a Trino restart"

sql "DROP TABLE lakehouse.raw.smoke" >/dev/null
echo "ok: trino sees raw+curated, wrote and read an Iceberg table, data file in S3 ($FILE), survives restart"

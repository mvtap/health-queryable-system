#!/usr/bin/env bash
# Smoke test: boot Polaris (Postgres-backed) with its object store, then through the REST API: token,
# catalog and layer namespaces (raw, curated, quarantine) exist, create a namespace and a table, check the table metadata is really in S3, and that the
# catalog survives a Polaris restart and a full down/up.
set -euo pipefail
cd "$(dirname "$0")"
CID=${POLARIS_CLIENT_ID:-root}; CSEC=${POLARIS_CLIENT_SECRET:-hqs-polaris-secret}; CAT=${POLARIS_CATALOG:-lakehouse}
KEY=${S3_ACCESS_KEY:-hqs-access-key}; SECRET=${S3_SECRET_KEY:-hqs-secret-key}
API=http://localhost:8181/api
P=hqs-polaris
fail() { echo "FAIL: $*"; exit 1; }
status() { curl -s -o /dev/null -w '%{http_code}' "$@"; }
token() { curl -s -X POST "$API/catalog/v1/oauth/tokens" -d "grant_type=client_credentials&client_id=$CID&client_secret=$1&scope=PRINCIPAL_ROLE:ALL"; }

DC=(docker compose -p $P -f compose.yaml -f ../seaweedfs/compose.yaml)
trap '"${DC[@]}" down -v >/dev/null 2>&1' EXIT
"${DC[@]}" up -d --wait

# 1. authentication: right secret works, wrong secret and no token are refused
get_token() { token "$CSEC" | sed -n 's/.*"access_token" *: *"\([^"]*\)".*/\1/p'; }
TOKEN=$(get_token)
[ -n "$TOKEN" ] || fail "no token with the right secret"
[ -z "$(token wrong-secret | sed -n 's/.*"access_token".*/x/p')" ] || fail "token issued for a wrong secret"
[ "$(status "$API/catalog/v1/$CAT/namespaces")" = 401 ] || fail "unauthenticated request not refused"
set_auth() { auth=(-H "Authorization: Bearer $TOKEN" -H "Polaris-Realm: POLARIS"); }
set_auth

# 2. the catalog created by the setup exists
curl -fsS "${auth[@]}" "$API/management/v1/catalogs" | grep -q "\"$CAT\"" || fail "catalog $CAT missing"

# 2b. the layer namespaces created by the setup exist
for NS in raw curated quarantine; do
  [ "$(status "${auth[@]}" "$API/catalog/v1/$CAT/namespaces/$NS")" = 200 ] || fail "namespace $NS missing"
done

# 3. namespace + table; Polaris writes the table metadata to S3 with its own credentials
curl -fsS "${auth[@]}" -H 'Content-Type: application/json' -X POST "$API/catalog/v1/$CAT/namespaces" \
  -d '{"namespace":["smoke"],"properties":{}}' >/dev/null
RESP=$(curl -fsS "${auth[@]}" -H 'Content-Type: application/json' -X POST "$API/catalog/v1/$CAT/namespaces/smoke/tables" \
  -d '{"name":"t","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}}')
LOC=$(echo "$RESP" | sed -n 's/.*"metadata-location" *: *"\([^"]*\)".*/\1/p')
[ -n "$LOC" ] || fail "no metadata-location in the create-table response"

# 4. the metadata file really is in the object store (read with our own S3 keys, from the host)
META=$(curl -fsS --aws-sigv4 "aws:amz:us-east-1:s3" --user "$KEY:$SECRET" "http://localhost:8333/${LOC#s3://}") \
  || fail "metadata file not readable in S3: $LOC"
echo "$META" | grep -q '"format-version"' || fail "metadata file is not Iceberg metadata"

# 5. persistence: catalog and table survive a Polaris restart, then a full down/up (volumes kept)
still_there() {
  TOKEN=$(get_token); [ -n "$TOKEN" ] || fail "no token after $1"; set_auth
  curl -fsS "${auth[@]}" "$API/management/v1/catalogs" | grep -q "\"$CAT\"" || fail "catalog lost after $1"
  [ "$(status "${auth[@]}" "$API/catalog/v1/$CAT/namespaces/smoke/tables/t")" = 200 ] || fail "table lost after $1"
}
"${DC[@]}" restart polaris >/dev/null 2>&1; "${DC[@]}" up -d --wait >/dev/null 2>&1
still_there "a polaris restart"
"${DC[@]}" down >/dev/null 2>&1; "${DC[@]}" up -d --wait >/dev/null 2>&1
still_there "a full down/up"

# 5b. a catalog left with old settings (an older run) is brought up to date when the setup runs again
VER=$(curl -fsS "${auth[@]}" "$API/management/v1/catalogs/$CAT" | sed -n 's/.*"entityVersion" *: *\([0-9]*\).*/\1/p')
curl -fsS "${auth[@]}" -H 'Content-Type: application/json' -X PUT "$API/management/v1/catalogs/$CAT" -d "{\"currentEntityVersion\": $VER,
  \"properties\": {\"default-base-location\": \"s3://${S3_BUCKET:-warehouse}\"}, \"storageConfigInfo\": {\"storageType\": \"S3\",
  \"allowedLocations\": [\"s3://${S3_BUCKET:-warehouse}\"], \"endpoint\": \"http://localhost:8333\", \"stsUnavailable\": true}}" >/dev/null
"${DC[@]}" restart polaris-setup >/dev/null 2>&1; "${DC[@]}" up -d --wait >/dev/null 2>&1
CATJ=$(curl -fsS "${auth[@]}" "$API/management/v1/catalogs/$CAT")
echo "$CATJ" | grep -q 'drop-with-purge' || fail "setup did not restore the catalog properties"
echo "$CATJ" | grep -q '"endpoint":"http://seaweedfs:8333"' || fail "setup did not restore the S3 endpoint: $CATJ"

# 6. clean up what the test created (the layer namespaces stay)
for U in smoke/tables/t smoke; do
  [ "$(status "${auth[@]}" -X DELETE "$API/catalog/v1/$CAT/namespaces/$U")" = 204 ] || fail "could not delete $U"
done

echo "ok: polaris auth, catalog '$CAT', namespaces raw+curated+quarantine, table created, metadata in S3, state survives restart and down/up, old catalog settings updated ($LOC)"

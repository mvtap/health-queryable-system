#!/bin/sh
# Creates the Iceberg catalog on the object store (DROP TABLE may delete files: Trino always asks for a purge), its layer namespaces (raw, curated, quarantine), and grants the root principal's catalog_admin
# role the right to manage content. Safe to run again: an existing catalog is updated to the current settings.
set -eu
API=http://polaris:8181/api

TOKEN=""
N=0
while [ -z "$TOKEN" ] && [ $N -lt 30 ]; do # Polaris may answer a moment after its healthcheck passes
  N=$((N + 1))
  TOKEN=$(curl -fsS -X POST "$API/catalog/v1/oauth/tokens" \
    -d "grant_type=client_credentials&client_id=$CLIENT_ID&client_secret=$CLIENT_SECRET&scope=PRINCIPAL_ROLE:ALL" \
    | sed -n 's/.*"access_token" *: *"\([^"]*\)".*/\1/p') || true
  [ -n "$TOKEN" ] || sleep 2
done
[ -n "$TOKEN" ] || { echo "setup: could not get a token" >&2; exit 1; }
H1="Authorization: Bearer $TOKEN"; H2="Polaris-Realm: POLARIS"; H3="Content-Type: application/json"

PROPS="{\"default-base-location\": \"s3://$S3_BUCKET\", \"polaris.config.drop-with-purge.enabled\": \"true\"}"
STORAGE="{
  \"storageType\": \"S3\", \"allowedLocations\": [\"s3://$S3_BUCKET\"],
  \"endpoint\": \"$S3_ENDPOINT\", \"endpointInternal\": \"$S3_ENDPOINT_INTERNAL\",
  \"pathStyleAccess\": true, \"stsUnavailable\": true, \"region\": \"us-east-1\"
}"
CODE=$(curl -s -o /tmp/out -w '%{http_code}' -X POST "$API/management/v1/catalogs" -H "$H1" -H "$H2" -H "$H3" \
  -d "{\"catalog\": {\"name\": \"$CATALOG_NAME\", \"type\": \"INTERNAL\", \"readOnly\": false, \"properties\": $PROPS, \"storageConfigInfo\": $STORAGE}}")
case "$CODE" in
  201) ;;
  409) # exists (a previous run, possibly with older settings): bring its settings up to date
    VER=$(curl -fsS "$API/management/v1/catalogs/$CATALOG_NAME" -H "$H1" -H "$H2" | sed -n 's/.*"entityVersion" *: *\([0-9]*\).*/\1/p')
    [ -n "$VER" ] || { echo "setup: cannot read the catalog version" >&2; exit 1; }
    CODE=$(curl -s -o /tmp/out -w '%{http_code}' -X PUT "$API/management/v1/catalogs/$CATALOG_NAME" -H "$H1" -H "$H2" -H "$H3" \
      -d "{\"currentEntityVersion\": $VER, \"properties\": $PROPS, \"storageConfigInfo\": $STORAGE}")
    [ "$CODE" = 200 ] || { echo "setup: update catalog failed ($CODE)" >&2; cat /tmp/out >&2; exit 1; } ;;
  *) echo "setup: create catalog failed ($CODE)" >&2; cat /tmp/out >&2; exit 1 ;;
esac

curl -fsS -X PUT "$API/management/v1/catalogs/$CATALOG_NAME/catalog-roles/catalog_admin/grants" \
  -H "$H1" -H "$H2" -H "$H3" -d '{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}'

# Layer namespaces: raw = as received, curated = validated + cleaned, quarantine = rows the contract's rules rejected. Tables are created by their writers.
for NS in raw curated quarantine; do
  CODE=$(curl -s -o /tmp/out -w '%{http_code}' -X POST "$API/catalog/v1/$CATALOG_NAME/namespaces" \
    -H "$H1" -H "$H2" -H "$H3" -d "{\"namespace\":[\"$NS\"],\"properties\":{}}")
  case "$CODE" in 200 | 409) ;; *) echo "setup: create namespace $NS failed ($CODE)" >&2; cat /tmp/out >&2; exit 1 ;; esac
done

echo "setup: catalog '$CATALOG_NAME' ready on s3://$S3_BUCKET, namespaces raw, curated and quarantine"
touch /tmp/polaris-setup-done
exec tail -f /dev/null

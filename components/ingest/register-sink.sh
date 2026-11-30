#!/bin/sh
# Registers (or updates) the Iceberg sink connector: topic -> raw.<metric> tables, routed by the `metric` field.
# PUT /connectors/<name>/config is create-or-update, so it is safe to run again.
set -eu
CONNECT=http://connect:8083
TABLES=raw.heart_rate,raw.steps,raw.sleep_stage,raw.workout
ROUTES=""
for t in heart_rate steps sleep_stage workout; do ROUTES="$ROUTES\"iceberg.table.raw.$t.route-regex\": \"^$t\$\","; done
# The body goes through a file so the credentials never show up in a process list.
umask 077
cat > /tmp/body.json <<JSON
{
  "connector.class": "org.apache.iceberg.connect.IcebergSinkConnector",
  "tasks.max": "2",
  "topics": "$KAFKA_TOPIC",
  "iceberg.control.topic": "$CONTROL_TOPIC",
  "iceberg.control.commit.interval-ms": "$COMMIT_INTERVAL_MS",
  "iceberg.tables": "$TABLES",
  "iceberg.tables.route-field": "metric",
  $ROUTES
  "iceberg.tables.auto-create-enabled": "false",
  "iceberg.tables.evolve-schema-enabled": "false",
  "iceberg.catalog.type": "rest",
  "iceberg.catalog.uri": "http://polaris:8181/api/catalog",
  "iceberg.catalog.warehouse": "$POLARIS_CATALOG",
  "iceberg.catalog.credential": "$POLARIS_CLIENT_ID:$POLARIS_CLIENT_SECRET",
  "iceberg.catalog.scope": "PRINCIPAL_ROLE:ALL",
  "iceberg.catalog.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
  "iceberg.catalog.s3.endpoint": "http://seaweedfs:8333",
  "iceberg.catalog.s3.path-style-access": "true",
  "iceberg.catalog.s3.access-key-id": "$S3_ACCESS_KEY",
  "iceberg.catalog.s3.secret-access-key": "$S3_SECRET_KEY",
  "iceberg.catalog.client.region": "us-east-1",
  "errors.tolerance": "all",
  "errors.log.enable": "true",
  "errors.log.include.messages": "false"
}
JSON
# ponytail: errors.tolerance=all in the config above skips and logs a malformed record instead of failing the task; a dead-letter queue is roadmap.
# Connect may answer a moment after its healthcheck passes: retry up to 30 times, 2 s apart.
CODE=000; N=0
while [ $N -lt 30 ]; do
  N=$((N + 1))
  CODE=$(curl -s -o /tmp/out -w '%{http_code}' -X PUT "$CONNECT/connectors/iceberg-raw/config" -H 'Content-Type: application/json' -d @/tmp/body.json || true)
  case "$CODE" in 200 | 201) break ;; esac
  sleep 2
done
rm -f /tmp/body.json
case "$CODE" in 200 | 201) echo "sink registered ($CODE)" ;; *) echo "register failed ($CODE)" >&2; cat /tmp/out >&2; exit 1 ;; esac
touch /tmp/sink-registered
# A sink task that hits an unrecoverable error stays FAILED for good; restart it (it resumes from the committed offsets).
while true; do
  sleep 20
  if curl -s "$CONNECT/connectors/iceberg-raw/status" | grep -q '"state":"FAILED"'; then
    echo "sink task failed, restarting it"
    curl -s -X POST "$CONNECT/connectors/iceberg-raw/restart?includeTasks=true&onlyFailed=true" >/dev/null || true
  fi
done

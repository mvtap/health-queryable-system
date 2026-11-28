#!/usr/bin/env bash
# End-to-end test of the raw layer: generator -> Kafka -> Iceberg sink (Connect) -> raw.* tables, read back with
# Trino. Checks every event arrived (duplicates included: raw is "as received"), routed to the right table.
# First run builds the connector image (several minutes).
set -euo pipefail
cd "$(dirname "$0")"
fail() { echo "FAIL: $*"; exit 1; }
export COMMIT_INTERVAL_MS=10000   # test only: commit often so the test is quick
DC=(docker compose -p hqs-ingest -f test.compose.yaml)
trap '"${DC[@]}" down -v >/dev/null 2>&1' EXIT
"${DC[@]}" up -d   # no --wait: it treats the finished one-shot containers (topics, tables) as failures
sql() { "${DC[@]}" exec -T trino trino --output-format=CSV_UNQUOTED --execute "$1" 2>/dev/null; }

# 1. the connector and its tasks are running (wait up to 5 min for the whole stack)
for i in $(seq 1 60); do
  STATE=$(curl -s localhost:8083/connectors/iceberg-raw/status || true)
  echo "$STATE" | grep -q '"state":"RUNNING"' && break
  sleep 5
done
echo "$STATE" | grep -q '"state":"FAILED"' && fail "connector or task FAILED: $STATE"
echo "$STATE" | grep -q '"state":"RUNNING"' || fail "connector not running: $STATE"

# 2. replay generated events into the topic, keyed by user_id (same user -> same partition -> same order)
python3 ../../generator/generate.py --users 5 --days 3 --out - > /tmp/hqs-events.ndjson 2>/dev/null
EXPECTED=$(python3 - <<'PY'
import json, collections
c = collections.Counter(json.loads(l)["metric"] for l in open("/tmp/hqs-events.ndjson"))
print(" ".join(f"{k}={v}" for k, v in sorted(c.items())))
PY
)
sed -E 's/.*"user_id": ?"([^"]*)".*/\1\t&/' /tmp/hqs-events.ndjson | "${DC[@]}" exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic health-events \
  --property parse.key=true >/dev/null

# 3. wait for the sink to commit (up to 3 min), then compare counts per table with what was sent
for i in $(seq 1 36); do
  GOT=""
  for m in heart_rate sleep_stage steps workout; do
    GOT="$GOT $m=$(sql "SELECT count(*) FROM lakehouse.raw.$m" || echo 0)"
  done
  GOT=$(echo $GOT | tr ' ' '\n' | sort | tr '\n' ' ' | sed 's/ $//')
  [ "$GOT" = "$EXPECTED" ] && break
  sleep 5
done
[ "$GOT" = "$EXPECTED" ] || fail "counts differ. sent: $EXPECTED / in tables: $GOT"

# 4a. raw is partitioned by arrival day, so late events never touch a closed partition
for m in heart_rate sleep_stage steps workout; do
  sql "SHOW CREATE TABLE lakehouse.raw.$m" | grep -q "day(ingest_ts)" || fail "raw.$m is not partitioned by day(ingest_ts)"
done

# 4. routing: each table holds only its own metric, and nested attrs came through typed
for m in heart_rate sleep_stage steps workout; do
  [ "$(sql "SELECT count(*) FROM lakehouse.raw.$m WHERE metric <> '$m'")" = 0 ] || fail "raw.$m has events of another metric"
done
[ "$(sql "SELECT count(*) FROM lakehouse.raw.workout WHERE attrs.type IS NULL")" = 0 ] || fail "workout attrs not populated"

echo "ok: generator -> kafka -> iceberg sink -> raw tables, counts match ($EXPECTED)"

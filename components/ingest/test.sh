#!/usr/bin/env bash
# End-to-end test of the raw layer: replay service (generator) -> Kafka -> Iceberg sink (Connect) -> raw.* tables, read back with
# Trino. Checks every event arrived (duplicates included: raw is "as received"), routed to the right table.
# First run builds the connector image (several minutes).
set -euo pipefail
cd "$(dirname "$0")"
fail() { echo "FAIL: $*"; exit 1; }
export COMMIT_INTERVAL_MS=10000 GEN_USERS=5 GEN_DAYS=3   # test only: commit often and keep the data small
# other host ports than the defaults, so this test also runs while the main stack is up
export SEAWEEDFS_PORT=28333 POLARIS_PORT=28181 TRINO_PORT=28080 CONNECT_PORT=28083 KAFKA_PORT=29094
DC=(docker compose -p hqs-ingest -f test.compose.yaml)
trap '"${DC[@]}" down -v >/dev/null 2>&1' EXIT
"${DC[@]}" up -d --build   # no --wait: it treats the finished one-shot containers (topics, tables) as failures
sql() { "${DC[@]}" exec -T trino trino --output-format=CSV_UNQUOTED --execute "$1" 2>/dev/null; }

# 1. the connector and its tasks are running (wait up to 5 min for the whole stack)
for i in $(seq 1 60); do
  STATE=$(curl -s localhost:28083/connectors/iceberg-raw/status || true)
  echo "$STATE" | grep -q '"state":"RUNNING"' && break
  sleep 5
done
echo "$STATE" | grep -q '"state":"FAILED"' && fail "connector or task FAILED: $STATE"
echo "$STATE" | grep -q '"state":"RUNNING"' || fail "connector not running: $STATE"

# 2. the replay service sends the generated events to the topic (once), keyed by user_id; it reports what it sent
for _ in $(seq 1 60); do
  [ "$("${DC[@]}" ps -a replay --format '{{.State}}')" = exited ] && break
  sleep 5
done
[ "$("${DC[@]}" ps -a replay --format '{{.ExitCode}}')" = 0 ] || fail "replay did not finish cleanly: $("${DC[@]}" logs replay 2>&1 | tail -3)"
EXPECTED=$("${DC[@]}" logs replay 2>/dev/null | sed -n 's/.*REPLAY_DONE //p' | tail -1)
[ -n "$EXPECTED" ] || fail "replay reported no counts"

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

# 5. replay runs once per data volume: a second run skips, and nothing is sent twice
AGAIN=$("${DC[@]}" run --rm replay 2>&1)
echo "$AGAIN" | grep -q "skipping" || fail "second replay did not skip: $AGAIN"
echo "$AGAIN" | grep -q "REPLAY_DONE $EXPECTED" || fail "second replay reported other counts"

# 6. a stop and start that keeps the data: the replay does not send again, the sink does not write anything twice
"${DC[@]}" down >/dev/null 2>&1
"${DC[@]}" up -d >/dev/null 2>&1
for _ in $(seq 1 60); do
  [ "$("${DC[@]}" ps -a replay --format '{{.State}}' 2>/dev/null)" = exited ] && break
  sleep 5
done
"${DC[@]}" logs replay 2>&1 | grep -q "skipping" || fail "after down and up the replay sent again instead of skipping"
sleep 40   # a few commit intervals of the sink, in case it were to write the topic again
AFTER=""
for m in heart_rate sleep_stage steps workout; do AFTER="$AFTER $m=$(sql "SELECT count(*) FROM lakehouse.raw.$m" || echo 0)"; done
AFTER=$(echo $AFTER | tr ' ' '\n' | sort | tr '\n' ' ' | sed 's/ $//')
[ "$AFTER" = "$EXPECTED" ] || fail "counts changed after down and up (replay or sink wrote again). expected: $EXPECTED / got: $AFTER"

echo "ok: generator -> kafka -> iceberg sink -> raw tables, counts match ($EXPECTED), nothing written twice after down and up"

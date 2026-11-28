#!/usr/bin/env bash
# Brings the whole stack up, replays generated events into Kafka, and tells you when the Iceberg sink has
# landed every one of them in the raw tables. The stack is left running for you to query.
#   scripts/demo.sh [--users N] [--days N] [--start YYYY-MM-DD] [--seed N] [--fresh]
#   --fresh  wipes all data first (docker compose down -v)
# Needs only Docker. Running it again adds the same events again: raw keeps everything as received.
set -euo pipefail
cd "$(dirname "$0")/.."
USERS=20; DAYS=14; START=2026-10-01; SEED=42; FRESH=0
while [ $# -gt 0 ]; do
  case "$1" in
    --users) USERS=$2; shift 2 ;; --days) DAYS=$2; shift 2 ;; --start) START=$2; shift 2 ;;
    --seed) SEED=$2; shift 2 ;; --fresh) FRESH=1; shift ;;
    *) echo "usage: $0 [--users N] [--days N] [--start YYYY-MM-DD] [--seed N] [--fresh]"; exit 2 ;;
  esac
done
METRICS="heart_rate steps sleep_stage workout"
TOPIC=${KAFKA_TOPIC:-health-events}
T0=$(date +%s)
say() { printf '[%3ss] %s\n' $(( $(date +%s) - T0 )) "$*"; }
fail() { say "FAIL: $*"; exit 1; }
counts() { # prints "heart_rate=N steps=N sleep_stage=N workout=N"
  local q="" m
  for m in $METRICS; do q="$q${q:+ UNION ALL }SELECT '$m', count(*) FROM lakehouse.raw.$m"; done
  docker compose exec -T trino trino --output-format=CSV_UNQUOTED --execute "$q" 2>/dev/null | sort | sed 's/,/=/' | tr '\n' ' ' | sed 's/ $//'
}

[ "$FRESH" = 1 ] && { say "wiping data (down -v)"; docker compose down -v >/dev/null 2>&1; }
say "starting the stack (first run builds the connector image: several minutes)"
docker compose up -d --build >/dev/null 2>&1 || fail "docker compose up failed (docker compose ps -a, docker compose logs)"

# Re-run the catalog setup and restart the sink, so a stack left over from an older run gets the current settings.
docker compose up -d --no-deps --force-recreate polaris-setup >/dev/null 2>&1 || fail "polaris-setup failed"
docker compose restart connect >/dev/null 2>&1
say "waiting for the sink connector"
for _ in $(seq 1 120); do
  S=$(curl -s localhost:8083/connectors/iceberg-raw/status || true)
  echo "$S" | grep -q '"state":"FAILED"' && fail "connector failed: $S"
  [ "$(echo "$S" | grep -o '"state":"RUNNING"' | wc -l)" -ge 3 ] && break   # connector + 2 tasks
  sleep 3
done
echo "$S" | grep -q '"state":"RUNNING"' || fail "connector not running: $S"
until [ -n "$(counts)" ]; do sleep 3; done   # Trino answers and the raw tables exist
BEFORE=$(counts)

say "generating events ($USERS users, $DAYS days from $START, seed $SEED)"
docker build -q -t hqs-generator generator >/dev/null
TMP=$(mktemp); trap 'rm -f "$TMP"' EXIT
docker run --rm hqs-generator --users "$USERS" --days "$DAYS" --start "$START" --seed "$SEED" --out - 2>/dev/null > "$TMP"
TOTAL=$(wc -l < "$TMP")
declare -A SENT; for m in $METRICS; do SENT[$m]=$(grep -cE "\"metric\": ?\"$m\"" "$TMP" || true); done
say "sending $TOTAL events to Kafka topic '$TOPIC'"
sed -E 's/.*"user_id": ?"([^"]*)".*/\1\t&/' "$TMP" | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$TOPIC" \
  --property parse.key=true >/dev/null

# expected = what was there before + what we sent (raw keeps duplicates)
declare -A B; for p in $BEFORE; do B[${p%%=*}]=${p##*=}; done
EXPECTED=""; for m in $(echo $METRICS | tr ' ' '\n' | sort); do EXPECTED="$EXPECTED $m=$(( ${B[$m]:-0} + ${SENT[$m]} ))"; done
EXPECTED=${EXPECTED# }
say "sent. waiting for the sink to commit (it commits every ${COMMIT_INTERVAL_MS:-60000} ms)"
for _ in $(seq 1 120); do
  NOW=$(counts)
  [ "$NOW" = "$EXPECTED" ] && break
  say "in tables: $NOW  (expecting: $EXPECTED)"
  sleep 10
done
[ "$NOW" = "$EXPECTED" ] || fail "sink did not finish in time. In tables: $NOW. Expected: $EXPECTED. See: docker compose logs connect"

say "DONE: the sink has landed all $TOTAL events. Raw tables: $NOW"
echo "Endpoint:    curl -s -X POST localhost:8000/query -H 'Content-Type: application/json' \\"
echo "               -d '{\"metric\":\"heart_rate\",\"agg\":\"avg\",\"group_by\":[\"day\"],\"from\":\"2026-10-01\",\"to\":\"2026-10-03\"}'   (docs: localhost:8000/docs)"
echo "Query them:  docker compose exec trino trino   (SHOW TABLES FROM lakehouse.raw)"
echo "         or: DBeaver, jdbc:trino://localhost:8080/lakehouse?SSL=false, any user, no password"

#!/usr/bin/env bash
# Brings the whole stack up (the replay service sends the generated events to Kafka by itself) and tells you
# when the Iceberg sink has landed every one of them in the raw tables. The stack is left running to query.
# `docker compose up` alone does the same loading; this script adds the waiting and the report.
#   scripts/demo.sh [--users N] [--days N] [--start YYYY-MM-DD] [--seed N] [--fresh]
#   --fresh  wipes all data first (docker compose down -v)
# Needs only Docker. The events are generated and sent once per data volume: running this again does not add more
# (the options only take effect on a fresh volume, so use --fresh to change them).
set -euo pipefail
cd "$(dirname "$0")/.."
# Preflight: the compose files use `include:` (Compose 2.20+); the stack needs about 8 GB of memory.
CV=$(docker compose version --short 2>/dev/null || true); CV=${CV#v}
[ -n "$CV" ] && [ "$(printf '%s\n2.20\n' "$CV" | sort -V | head -1)" = 2.20 ] \
  || { echo "ERROR: Docker Compose 2.20 or newer is required (found: ${CV:-none}). Update Docker." >&2; exit 1; }
MEM=$(docker info --format '{{.MemTotal}}' 2>/dev/null || echo 0)
[ "${MEM:-0}" -ge 7000000000 ] || echo "WARNING: Docker has $(( ${MEM:-0} / 1000000000 )) GB of memory. Raise Docker Desktop's memory to at least 8 GB (Settings > Resources), or services may be killed." >&2
USERS=20; DAYS=14; START=2026-10-01; SEED=42; FRESH=0
while [ $# -gt 0 ]; do
  case "$1" in
    --users) USERS=$2; shift 2 ;; --days) DAYS=$2; shift 2 ;; --start) START=$2; shift 2 ;;
    --seed) SEED=$2; shift 2 ;; --fresh) FRESH=1; shift ;;
    *) echo "usage: $0 [--users N] [--days N] [--start YYYY-MM-DD] [--seed N] [--fresh]"; exit 2 ;;
  esac
done
METRICS="heart_rate steps sleep_stage workout"
export GEN_USERS=$USERS GEN_DAYS=$DAYS GEN_START=$START GEN_SEED=$SEED
T0=$(date +%s)
say() { printf '[%3ss] %s\n' $(( $(date +%s) - T0 )) "$*"; }
fail() { say "FAIL: $*"; exit 1; }
counts() { # prints "heart_rate=N sleep_stage=N steps=N workout=N"
  local q="" m
  for m in $METRICS; do q="$q${q:+ UNION ALL }SELECT '$m', count(*) FROM lakehouse.raw.$m"; done
  docker compose exec -T trino trino --output-format=CSV_UNQUOTED --execute "$q" 2>/dev/null | sort | sed 's/,/=/' | tr '\n' ' ' | sed 's/ $//'
}

[ "$FRESH" = 1 ] && { say "wiping data (down -v)"; docker compose down -v >/dev/null 2>&1; }
say "starting the stack (first run builds the images: several minutes)"
docker compose up -d --build >/dev/null 2>&1 || fail "docker compose up failed (docker compose ps -a, docker compose logs)"

# Re-run the catalog setup and restart the sink, so a stack left over from an older run gets the current settings.
docker compose up -d --no-deps --force-recreate polaris-setup >/dev/null 2>&1 || fail "polaris-setup failed"
docker compose restart connect >/dev/null 2>&1
say "waiting for the sink connector"
for _ in $(seq 1 120); do
  S=$(curl -s localhost:${CONNECT_PORT:-8083}/connectors/iceberg-raw/status || true)
  echo "$S" | grep -q '"state":"FAILED"' && fail "connector failed: $S"
  [ "$(echo "$S" | grep -o '"state":"RUNNING"' | wc -l)" -ge 3 ] && break   # connector + 2 tasks
  sleep 3
done
echo "$S" | grep -q '"state":"RUNNING"' || fail "connector not running: $S"

say "waiting for the replay service to send the events ($USERS users, $DAYS days from $START, seed $SEED)"
for _ in $(seq 1 120); do
  [ "$(docker compose ps -a replay --format '{{.State}}')" = exited ] && break
  sleep 3
done
[ "$(docker compose ps -a replay --format '{{.ExitCode}}')" = 0 ] || fail "replay did not finish cleanly: docker compose logs replay"
EXPECTED=$(docker compose logs replay 2>/dev/null | sed -n 's/.*REPLAY_DONE //p' | tail -1)
[ -n "$EXPECTED" ] || fail "replay reported no counts"
TOTAL=0; for p in $EXPECTED; do TOTAL=$(( TOTAL + ${p##*=} )); done
say "replay sent $TOTAL events. waiting for the sink to commit (every ${COMMIT_INTERVAL_MS:-60000} ms)"
for _ in $(seq 1 120); do
  NOW=$(counts)
  [ "$NOW" = "$EXPECTED" ] && break
  say "in tables: ${NOW:-tables not ready}  (expecting: $EXPECTED)"
  sleep 10
done
[ "$NOW" = "$EXPECTED" ] || fail "sink did not finish in time. In tables: $NOW. Expected: $EXPECTED. See: docker compose logs connect"

# curated + quarantine (Flink) hold one row per distinct event between them: wait until they caught up with raw
curated() { local q="" m; for m in $METRICS; do q="$q${q:+ UNION ALL }SELECT '$m', (SELECT count(*) FROM lakehouse.curated.$m) + (SELECT count(*) FROM lakehouse.quarantine.$m)"; done
  docker compose exec -T trino trino --output-format=CSV_UNQUOTED --execute "$q" 2>/dev/null | sort | sed 's/,/=/' | tr '\n' ' ' | sed 's/ $//'; }
distinct_raw() { local q="" m; for m in $METRICS; do q="$q${q:+ UNION ALL }SELECT '$m', count(DISTINCT event_id) FROM lakehouse.raw.$m"; done
  docker compose exec -T trino trino --output-format=CSV_UNQUOTED --execute "$q" 2>/dev/null | sort | sed 's/,/=/' | tr '\n' ' ' | sed 's/ $//'; }
say "raw has all events. waiting for curated and quarantine (Flink commits every ${CURATE_COMMIT_INTERVAL:-60s})"
WANT=$(distinct_raw)
for _ in $(seq 1 120); do
  CUR=$(curated)
  [ "$CUR" = "$WANT" ] && break
  say "curated: ${CUR:-not ready}  (expecting: $WANT)"
  sleep 10
done
[ "$CUR" = "$WANT" ] || fail "curated layer did not catch up. Curated: $CUR. Expected: $WANT. See: docker compose logs flink-curate flink-taskmanager"

Q=$(docker compose exec -T trino trino --output-format=CSV_UNQUOTED --execute "SELECT count(*) FROM (SELECT 1 FROM lakehouse.quarantine.heart_rate UNION ALL SELECT 1 FROM lakehouse.quarantine.steps UNION ALL SELECT 1 FROM lakehouse.quarantine.sleep_stage UNION ALL SELECT 1 FROM lakehouse.quarantine.workout)" 2>/dev/null | tail -1)
say "DONE: all $TOTAL events are in raw ($NOW). Curated and quarantine hold one row per distinct event ($CUR; $Q in quarantine)"
echo "Endpoint:    curl -s -X POST localhost:8000/query -H 'Content-Type: application/json' \\"
echo "               -d '{\"metric\":\"heart_rate\",\"agg\":\"avg\",\"group_by\":[\"day\"],\"from\":\"2026-10-01\",\"to\":\"2026-10-03\"}'   (docs: localhost:8000/docs)"
echo "Query them:  docker compose exec trino trino   (SHOW TABLES FROM lakehouse.raw)"
echo "         or: DBeaver, jdbc:trino://localhost:8080/lakehouse?SSL=false, any user, no password"

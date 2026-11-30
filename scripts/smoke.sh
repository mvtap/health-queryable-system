#!/usr/bin/env bash
# Smoke test of the documented path: `docker compose up` on the root compose file, defaults, a small data set. It checks
# that the pieces are wired together: replay -> Kafka -> Iceberg sink (raw) and Flink (curated, quarantine) -> Trino ->
# API, and that the endpoint agrees with the tables. Own project name and ports, so it can run beside another stack;
# removes everything when done. Takes a few minutes (commits every 60 s) and, the first time, builds the images.
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME=hqs-smoke GEN_USERS=${GEN_USERS:-3} GEN_DAYS=${GEN_DAYS:-2}   # small by default; GEN_USERS=20 GEN_DAYS=14 is the compose default
export SEAWEEDFS_PORT=58333 POLARIS_PORT=58181 TRINO_PORT=58080 CONNECT_PORT=58083 KAFKA_PORT=59094 API_PORT=58000 FLINK_PORT=58081
T0=$(date +%s)
say() { printf '[%3ss] %s\n' $(( $(date +%s) - T0 )) "$*"; }
fail() { say "FAIL: $*"; docker compose ps -a --format '{{.Service}} {{.Status}}' 2>/dev/null | sed 's/^/        /'; exit 1; }
trap 'docker compose down -v >/dev/null 2>&1' EXIT
t() { docker compose exec -T trino trino --output-format=CSV_UNQUOTED --execute "$1" 2>/dev/null | tail -1; }
api() { curl -s -X POST "localhost:$API_PORT/query" -H 'Content-Type: application/json' -d "$1"; }
field() { python3 -c "import json,sys; d=json.load(sys.stdin); print(eval('d$1'))"; }
expect() { [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"; }

! grep -n "TBD" README.md >/dev/null || fail "README.md still has TBD markers: $(grep -n TBD README.md | head -3)"

docker compose down -v >/dev/null 2>&1 || true
say "docker compose up (plain, no extra steps); the first run builds the images"
docker compose up -d --build >/dev/null 2>&1 || fail "docker compose up failed"

for _ in $(seq 1 120); do
  [ "$(docker compose ps -a replay --format '{{.State}}' 2>/dev/null)" = exited ] && break
  sleep 5
done
[ "$(docker compose ps -a replay --format '{{.ExitCode}}')" = 0 ] || fail "the replay did not finish cleanly: $(docker compose logs replay 2>&1 | tail -3)"
EXPECTED=$(docker compose logs replay 2>/dev/null | sed -n 's/.*REPLAY_DONE //p' | tail -1)
[ -n "$EXPECTED" ] || fail "the replay reported no counts"
say "replay sent: $EXPECTED"

METRICS="heart_rate sleep_stage steps workout"
landed=0
for _ in $(seq 1 80); do
  landed=1
  for m in $METRICS; do
    want=$(echo "$EXPECTED" | tr ' ' '\n' | sed -n "s/^$m=//p")
    raw=$(t "SELECT count(*) FROM lakehouse.raw.$m"); distinct=$(t "SELECT count(DISTINCT event_id) FROM lakehouse.raw.$m")
    both=$(t "SELECT (SELECT count(*) FROM lakehouse.curated.$m) + (SELECT count(*) FROM lakehouse.quarantine.$m)")
    [ "$raw" = "$want" ] && [ "$both" = "$distinct" ] || landed=0
  done
  [ $landed = 1 ] && break
  sleep 15
done
[ $landed = 1 ] || fail "not everything landed: raw rows must equal what was sent, curated + quarantine the distinct events"
say "raw has everything sent; curated + quarantine hold one row per distinct event"

# the pieces are running
S=$(curl -s "localhost:$CONNECT_PORT/connectors/iceberg-raw/status")
expect "$(echo "$S" | grep -o '"state":"RUNNING"' | wc -l | tr -d ' ')" 3 "sink connector and its two tasks running"
curl -s "localhost:$FLINK_PORT/jobs/overview" | grep -q '"state":"RUNNING"' || fail "the Flink curation job is not running"
expect "$(curl -s "localhost:$API_PORT/health" | field '["status"]')" ok "API health"
# the MCP server answers a real MCP client (the SDK's, inside its own container): its tools, and the data range it reports
expect "$(docker compose exec -T mcp python - <<'PY'
import asyncio, json
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client
async def main():
    async with streamablehttp_client("http://localhost:8001/mcp") as (r, w, _):
        async with ClientSession(r, w) as s:
            await s.initialize()
            tools = " ".join(sorted(t.name for t in (await s.list_tools()).tools))
            first = json.loads((await s.call_tool("data_range", {})).content[0].text)["first_day"]
            print(tools, first)
asyncio.run(main())
PY
)" "data_range describe_metric list_metrics query_metric $(t "SELECT min(CAST(local_ts AS date)) FROM lakehouse.curated.heart_rate")" "MCP tools and the first day of data"

# the endpoint agrees with the tables, for every metric and layer
for m in $METRICS; do
  cur=$(t "SELECT count(*) FROM lakehouse.curated.$m"); qua=$(t "SELECT count(*) FROM lakehouse.quarantine.$m")
  expect "$(api "{\"metric\":\"$m\",\"agg\":\"count\",\"layer\":\"curated\"}" | field '["rows"][0]["value"]')" "$cur" "API count of curated $m"
  expect "$(api "{\"metric\":\"$m\",\"agg\":\"count\",\"layer\":\"all\"}" | field '["rows"][0]["value"]')" "$((cur + qua))" "API count of curated + quarantine $m"
done
# a governed metric against SQL written by hand from the same definition (disrupted night: 5 awakenings of 2 min or more, or over
# 60 min awake, or efficiency under 85%, or under 6 h asleep; nights under 4 h asleep left out)
HAND=$(t "WITH s AS (SELECT user_id, attrs.session_id sid, count_if(attrs.stage = 'awake' AND value_clean >= 120) w, sum(IF(attrs.stage = 'awake', value_clean, 0)) aw, sum(IF(attrs.stage <> 'awake', value_clean, 0)) sl FROM lakehouse.curated.sleep_stage GROUP BY 1, 2) SELECT concat(CAST(count(*) AS varchar), ' ', CAST(count_if(w >= 5 OR aw > 3600 OR 1.0 * sl / (sl + aw) < 0.85 OR sl < 21600) AS varchar)) FROM s WHERE sl >= 14400")
GOT=$(curl -s -X POST "localhost:$API_PORT/metrics/disrupted_night/query" -H 'Content-Type: application/json' -d '{"agg":"sum"}' | python3 -c "import json,sys; d=json.load(sys.stdin); print(d['values_used'], d['rows'][0]['value'])")
expect "$GOT" "$HAND" "governed metric disrupted_night (nights, disrupted) against hand-written SQL"
# what curated promises: nothing impossible, nothing broken, nothing flagged by the device
expect "$(t "SELECT count(*) FROM lakehouse.curated.heart_rate WHERE value_raw NOT BETWEEN 30 AND 220 OR quality <> 'ok'")" 0 "curated heart rate is within 30-220 and not device-flagged"
expect "$(t "SELECT (SELECT count(*) FROM lakehouse.curated.sleep_stage WHERE attrs.end_ts <= event_ts) + (SELECT count(*) FROM lakehouse.curated.workout WHERE attrs.end_ts <= event_ts OR attrs.max_hr < attrs.avg_hr)")" 0 "curated has no broken interval or heart-rate order"
# every column is classified, every row carries the contract version
expect "$(t "SELECT count(*) FROM lakehouse.information_schema.columns WHERE table_schema IN ('raw', 'curated', 'quarantine') AND (comment IS NULL OR comment NOT LIKE 'classification=%')")" 0 "every column carries its classification"
VER=$(sed -n 's/^version: *//p' contracts/health_events.odcs.yaml | head -1)
expect "$(t "SELECT count(*) FROM lakehouse.curated.heart_rate WHERE contract_version <> '$VER'")" 0 "curated rows carry contract version $VER"

# a new device sends more data to the running stack, one event at a time (scripts/device.sh): it reaches raw, curated and the endpoint
scripts/device.sh --rate 0 --days 1 > /tmp/device.out 2>&1 || fail "scripts/device.sh failed: $(tail -3 /tmp/device.out)"
NEW=$(sed -n 's/^new device \(u[0-9]*\).*/\1/p' /tmp/device.out)
HRSENT=$(sed -n 's/.*REPLAY_DONE .*heart_rate=\([0-9]*\).*/\1/p' /tmp/device.out | tail -1)
[ -n "$NEW" ] && [ -n "$HRSENT" ] || fail "could not read the device run: $(cat /tmp/device.out)"
for _ in $(seq 1 60); do
  RAW=$(t "SELECT count(*) FROM lakehouse.raw.heart_rate WHERE user_id = '$NEW'")
  DIST=$(t "SELECT count(DISTINCT event_id) FROM lakehouse.raw.heart_rate WHERE user_id = '$NEW'")
  CUR=$(t "SELECT count(*) FROM lakehouse.curated.heart_rate WHERE user_id = '$NEW'")
  QUA=$(t "SELECT count(*) FROM lakehouse.quarantine.heart_rate WHERE user_id = '$NEW'")
  [ "$RAW" = "$HRSENT" ] && [ "$((CUR + QUA))" = "$DIST" ] && break
  sleep 5
done
expect "$RAW $((CUR + QUA))" "$HRSENT $DIST" "device $NEW: every heart-rate event in raw, each distinct one in curated or quarantine"
expect "$(api "{\"metric\":\"heart_rate\",\"agg\":\"count\",\"users\":[\"$NEW\"]}" | field '["rows"][0]["value"]')" "$CUR" "the endpoint agrees with the tables for the new device"

# evidence for the README: memory at rest, and one real answer (abridged)
say "memory at rest (docker stats):"
docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' | grep "^$COMPOSE_PROJECT_NAME-" | sed "s/^$COMPOSE_PROJECT_NAME-//; s/ \/ .*//" | sort | sed 's/^/        /'
TOTAL=$(docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' | grep "^$COMPOSE_PROJECT_NAME-" | awk '{v=$2; if (v ~ /GiB/) {sub("GiB","",v); m+=v*1024} else if (v ~ /MiB/) {sub("MiB","",v); m+=v} else if (v ~ /KiB/) {sub("KiB","",v); m+=v/1024}} END {printf "%.1f", m/1024}')
say "total: about $TOTAL GiB"
say "a sample answer (the sql is abridged):"
api '{"metric":"heart_rate","agg":"avg","group_by":["day"],"from":"2026-10-01","to":"2026-10-02"}' \
  | python3 -c "import json,sys; d=json.load(sys.stdin); d['sql']=d['sql'][:110]+' ...'; print(json.dumps(d, indent=2))" | sed 's/^/        /'

say "OK: docker compose up -> data in raw, curated and quarantine -> the endpoint agrees with the tables"

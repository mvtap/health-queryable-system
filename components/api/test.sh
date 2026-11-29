#!/usr/bin/env bash
# Endpoint test with known curated and quarantine rows (inserted through Trino, no Kafka): exact answers for averages, suspect
# readings, local-day grouping, truncation, "no data" and bad input.
set -euo pipefail
cd "$(dirname "$0")"
fail() { echo "FAIL: $*"; "${DC[@]}" logs api 2>&1 | tail -5 | cut -c1-400; exit 1; }
# other host ports than the defaults, so this test also runs while the main stack is up
export SEAWEEDFS_PORT=18333 POLARIS_PORT=18181 TRINO_PORT=18080 API_PORT=18000
DC=(docker compose -p hqs-api -f test.compose.yaml)
trap '"${DC[@]}" down -v >/dev/null 2>&1' EXIT
"${DC[@]}" up -d --build --wait --wait-timeout 300 >/dev/null 2>&1 || "${DC[@]}" up -d --build --wait --wait-timeout 300
sql() { "${DC[@]}" exec -T trino trino --execute "$1" >/dev/null 2>&1 || fail "trino: $1"; }
row() { echo "('1','$1','$2','d1','heart_rate',TIMESTAMP '$3 UTC',$4,date_add('minute',$4,CAST(TIMESTAMP '$3' AS timestamp(6))),$5,$6,'bpm','$7',TIMESTAMP '$8 UTC',$9)"; }
# rows as the Flink job writes them: curated has only valid readings, quarantine the rejected ones (value_clean null)
sql "INSERT INTO lakehouse.curated.heart_rate VALUES
$(row e1 u0001 '2026-10-01 10:00:00' 120 60 60 ok '2026-10-01 10:00:10' 'CAST(ARRAY[] AS array(varchar))'),
$(row e2 u0001 '2026-10-01 11:00:00' 120 70 70 ok '2026-10-01 11:00:10' 'CAST(ARRAY[] AS array(varchar))'),
$(row e5 u0002 '2026-10-02 09:00:00' 60 80 80 ok '2026-10-02 09:00:10' "ARRAY['late']"),
$(row e6 u0003 '2026-10-01 23:30:00' 120 90 90 ok '2026-10-01 23:30:10' 'CAST(ARRAY[] AS array(varchar))')"
sql "INSERT INTO lakehouse.quarantine.heart_rate VALUES
$(row e3 u0001 '2026-10-01 12:00:00' 120 0 NULL suspect '2026-10-01 12:00:10' "ARRAY['device_suspect','out_of_range']"),
$(row e4 u0001 '2026-10-01 13:00:00' 120 255 NULL ok '2026-10-01 13:00:10' "ARRAY['out_of_range']")"

post() { curl -s -o /tmp/hqs-api.json -w '%{http_code}' -X POST localhost:18000/query -H 'Content-Type: application/json' -d "$1"; }
field() { python3 -c "import json; d=json.load(open('/tmp/hqs-api.json')); print(eval('d$1'))"; }
expect() { [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"; }

# 1. quarantined readings are not in the answer: (60 + 70) / 2
expect "$(post '{"metric":"heart_rate","agg":"avg","users":["u0001"],"from":"2026-10-01","to":"2026-10-01"}')" 200 "status"
expect "$(field '["rows"][0]["value"]')" 65.0 "avg"
expect "$(field '["readings_used"]')" 2 "readings used"
expect "$(field '["columns"][-1]["unit"]')" bpm "unit"
python3 -c "import json; d=json.load(open('/tmp/hqs-api.json')); assert 'SELECT' in d['sql'] and d['definition']['rules'] and d['time_range']['first_reading']" || fail "response lacks sql, rules or time range"

# 2. asking for the quarantined ones too, values as received: 60, 70, 0, 255
post '{"metric":"heart_rate","agg":"avg","users":["u0001"],"layer":"all"}' >/dev/null
expect "$(field '["rows"][0]["value"]')" 96.25 "avg over curated and quarantine"
expect "$(field '["readings_used"]')" 4 "readings used with layer all"

# 2b. the quarantine alone, and why: one row per reason (a reading with two reasons counts under each)
post '{"metric":"heart_rate","agg":"count","layer":"quarantine","group_by":["reason"]}' >/dev/null
expect "$(field '["rows"]' | tr -d ' ')" "[{'reason':'device_suspect','value':1},{'reason':'out_of_range','value':2}]" "quarantine by reason"
expect "$(field '["readings_used"]')" 2 "quarantined readings"

# 2c. reason on the other layers: curated has one reading with a flag (late) and three with none; all adds the quarantine,
# where a reading with two reasons is counted under each (7 rows for 6 readings)
post '{"metric":"heart_rate","agg":"count","layer":"curated","group_by":["reason"]}' >/dev/null
expect "$(field '["rows"]' | tr -d ' ')" "[{'reason':'late','value':1},{'reason':'none','value':3}]" "curated by reason"
expect "$(field '["readings_used"]')" 4 "curated readings"
post '{"metric":"heart_rate","agg":"count","layer":"all","group_by":["reason"]}' >/dev/null
expect "$(field '["rows"]' | tr -d ' ')" "[{'reason':'device_suspect','value':1},{'reason':'late','value':1},{'reason':'none','value':3},{'reason':'out_of_range','value':2}]" "all by reason"
expect "$(field '["readings_used"]')" 6 "readings under layer all (a reading is not counted once per reason here)"

# 3. local day: u0003's reading at 23:30 UTC with offset +120 belongs to 2026-10-02
post '{"metric":"heart_rate","agg":"count","group_by":["day"],"from":"2026-10-01","to":"2026-10-02"}' >/dev/null
expect "$(field '["rows"]' | tr -d ' ')" "[{'day':'2026-10-01','value':2},{'day':'2026-10-02','value':2}]" "count by local day"

# 4. truncation is flagged
post '{"metric":"heart_rate","agg":"count","group_by":["user"],"limit":1}' >/dev/null
expect "$(field '["truncated"]')-$(field '["row_count"]')" True-1 "truncation"

# 5. no readings in range is told apart from a result
post '{"metric":"heart_rate","from":"2026-11-01","to":"2026-11-02"}' >/dev/null
expect "$(field '["status"]')" no_data_in_range "empty range"

# 6. bad input is a 4xx with no stack trace; filters that do not fit the metric too
for body in '{"metric":"heart_rate","layer":"raw"}' '{"metric":"heart_rate","include_suspect":true}' '{"metric":"heart_rate","layer":"nope"}' '{"metric":"heart_rate","agg":"median"}' '{"metric":"nope"}' '{"metric":"heart_rate","from":"2026-10-05","to":"2026-10-01"}' \
            '{"metric":"heart_rate","workout_type":"run"}' '{"metric":"heart_rate","limit":100000}'; do
  expect "$(post "$body")" 422 "bad input $body"
  grep -q "Traceback" /tmp/hqs-api.json && fail "stack trace leaked"
done

# 7. the published specification is the one the service serves (docs/api/openapi.json, no need to boot anything to read it)
curl -s localhost:18000/openapi.json | python3 -c "import json,sys; print(json.dumps(json.load(sys.stdin), indent=2, sort_keys=True))" \
  | diff -q - ../../docs/api/openapi.json >/dev/null || fail "docs/api/openapi.json is out of date: run scripts/export-openapi.sh"
[ "$(curl -s -o /dev/null -w '%{http_code}' localhost:18000/docs)" = 200 ] || fail "/docs not served"

echo "ok: endpoint answers exactly: dedup, suspect excluded, local days, truncation flag, no-data status, 422 on bad input, OpenAPI spec up to date"

#!/usr/bin/env bash
# Endpoint test with known curated and quarantine rows (inserted through Trino, no Kafka): exact answers for averages, suspect
# readings, local-day grouping, truncation, "no data" and bad input.
set -euo pipefail
cd "$(dirname "$0")"
fail() { echo "FAIL: $*"; "${DC[@]}" logs api 2>&1 | tail -5 | cut -c1-400; exit 1; }
# other host ports than the defaults, so this test also runs while the main stack is up
export SEAWEEDFS_PORT=18333 POLARIS_PORT=18181 TRINO_PORT=18080 API_PORT=18000 MCP_PORT=18001
DC=(docker compose -p hqs-api --profile mcp -f test.compose.yaml)
trap '"${DC[@]}" down -v >/dev/null 2>&1' EXIT
"${DC[@]}" up -d --build --wait --wait-timeout 300 >/dev/null 2>&1 || "${DC[@]}" up -d --build --wait --wait-timeout 300
sql() { "${DC[@]}" exec -T trino trino --execute "$1" >/dev/null 2>&1 || fail "trino: $1"; }
row() { echo "('1','$1','$2','d1','heart_rate',TIMESTAMP '$3 UTC',$4,date_add('minute',$4,CAST(TIMESTAMP '$3' AS timestamp(6))),$5,$6,'bpm','$7',TIMESTAMP '$8 UTC',$9,'1.4.0',TIMESTAMP '2026-10-20 00:00:00 UTC')"; }
# rows as the Flink job writes them: curated has only valid readings, quarantine the rejected ones (value_clean null)
sql "INSERT INTO lakehouse.curated.heart_rate VALUES
$(row e1 u0001 '2026-10-01 10:00:00' 120 60 60 ok '2026-10-01 10:00:10' 'CAST(ARRAY[] AS array(varchar))'),
$(row e2 u0001 '2026-10-01 11:00:00' 120 70 70 ok '2026-10-01 11:00:10' 'CAST(ARRAY[] AS array(varchar))'),
$(row e5 u0002 '2026-10-02 09:00:00' 60 80 80 ok '2026-10-02 09:00:10' "ARRAY['late']"),
$(row e6 u0003 '2026-10-01 23:30:00' 120 90 90 ok '2026-10-01 23:30:10' 'CAST(ARRAY[] AS array(varchar))')"
sql "INSERT INTO lakehouse.quarantine.heart_rate VALUES
$(row e3 u0001 '2026-10-01 12:00:00' 120 0 NULL suspect '2026-10-01 12:00:10' "ARRAY['device_suspect','out_of_range']"),
$(row e4 u0001 '2026-10-01 13:00:00' 120 255 NULL ok '2026-10-01 13:00:10' "ARRAY['out_of_range']")"

# one curated row for the other metrics: other_row <table> <id> <user> <event_ts UTC> <offset min> <value> <attrs sql>
other_row() { echo "('1','$2','$3','d1','$1',TIMESTAMP '$4 UTC',$5,date_add('minute',$5,CAST(TIMESTAMP '$4' AS timestamp(6))),$6,$6,'x','ok',TIMESTAMP '$4 UTC',CAST(ARRAY[] AS array(varchar)),'1.4.0',TIMESTAMP '2026-10-20 00:00:00 UTC',$7)"; }
st() { other_row steps "$@" "CAST(ROW(300) AS row(interval_s integer))"; }
sl() { other_row sleep_stage "${@:1:5}" "CAST(ROW('$6',TIMESTAMP '2026-12-31 00:00:00 UTC','s1') AS row(stage varchar, end_ts timestamp(6) with time zone, session_id varchar))"; }
wo() { other_row workout "${@:1:5}" "CAST(ROW('$6',TIMESTAMP '2026-12-31 00:00:00 UTC',1,1,1,1) AS row(type varchar, end_ts timestamp(6) with time zone, avg_hr integer, max_hr integer, kcal integer, distance_m integer))"; }
# steps: s1 is 23:30 UTC with offset +120 (local day 10-02), s2 is 00:30 UTC with offset -120 (local day 10-01): both sit across a UTC day boundary
sql "INSERT INTO lakehouse.curated.steps VALUES
$(st s1 u0001 '2026-10-01 23:30:00' 120 100),
$(st s2 u0001 '2026-10-02 00:30:00' -120 50),
$(st s3 u0002 '2026-10-01 12:00:00' 0 25)"
# sleep: 10-04 is a Sunday, so the two deep segments fall in different weeks (Monday start); the light one is filtered out
sql "INSERT INTO lakehouse.curated.sleep_stage VALUES
$(sl z1 u0001 '2026-10-04 22:00:00' 0 3600 deep),
$(sl z2 u0001 '2026-10-05 22:00:00' 0 1800 deep),
$(sl z3 u0001 '2026-10-05 23:00:00' 0 900 light)"
sql "INSERT INTO lakehouse.curated.workout VALUES
$(wo w1 u0001 '2026-10-10 08:00:00' 0 1800 run),
$(wo w2 u0001 '2026-11-05 08:00:00' 0 3600 run),
$(wo w3 u0001 '2026-10-12 08:00:00' 0 999 cycle)"

OUT=$(mktemp)
trap '"${DC[@]}" down -v >/dev/null 2>&1; rm -f "$OUT"' EXIT
post() { curl -s -o "$OUT" -w '%{http_code}' -X POST localhost:18000/query -H 'Content-Type: application/json' -d "$1"; }
field() { python3 -c "import json; d=json.load(open('$OUT')); print(eval('d$1'))"; }
expect() { [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"; }

# 1. quarantined readings are not in the answer: (60 + 70) / 2
expect "$(post '{"metric":"heart_rate","agg":"avg","users":["u0001"],"from":"2026-10-01","to":"2026-10-01"}')" 200 "status"
expect "$(field '["rows"][0]["value"]')" 65.0 "avg"
expect "$(field '["readings_used"]')" 2 "readings used"
expect "$(field '["columns"][-1]["unit"]')" bpm "unit"
python3 -c "import json; d=json.load(open('$OUT')); assert 'SELECT' in d['sql'] and d['definition']['rules'] and d['time_range']['first_reading']" || fail "response lacks sql, rules or time range"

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

# 4b. day boundary: the +120 reading counts on the next local day and the -120 one on the previous, with and without bounds
post '{"metric":"steps","agg":"sum","group_by":["day"]}' >/dev/null
expect "$(field '["rows"]' | tr -d ' ')" "[{'day':'2026-10-01','value':75},{'day':'2026-10-02','value':100}]" "steps by local day"
post '{"metric":"steps","agg":"sum","from":"2026-10-02","to":"2026-10-02"}' >/dev/null
expect "$(field '["rows"][0]["value"]')-$(field '["readings_used"]')" 100-1 "steps on 10-02 (+120 reading, 23:30 UTC the day before)"
post '{"metric":"steps","agg":"sum","from":"2026-10-01","to":"2026-10-01"}' >/dev/null
expect "$(field '["rows"][0]["value"]')-$(field '["readings_used"]')" 75-2 "steps on 10-01 (-120 reading, 00:30 UTC the day after)"

# 4c. other metrics and aggregations, exact numbers
post '{"metric":"steps","agg":"sum"}' >/dev/null
expect "$(field '["rows"][0]["value"]')" 175 "steps sum"
post '{"metric":"steps","agg":"sum","users":["u0001","u0002"]}' >/dev/null
expect "$(field '["rows"][0]["value"]')-$(field '["readings_used"]')" 175-3 "two users"
post '{"metric":"steps","agg":"sum","users":["u0002"]}' >/dev/null
expect "$(field '["rows"][0]["value"]')" 25 "one user"
post '{"metric":"sleep_stage","sleep_stage":"deep","agg":"sum","group_by":["week"]}' >/dev/null
expect "$(field '["rows"]' | tr -d ' ')" "[{'week':'2026-09-28','value':3600},{'week':'2026-10-05','value':1800}]" "deep sleep by week"
expect "$(field '["columns"][-1]["unit"]')" s "sleep unit"
post '{"metric":"workout","workout_type":"run","agg":"sum","group_by":["month"]}' >/dev/null
expect "$(field '["rows"]' | tr -d ' ')" "[{'month':'2026-10-01','value':1800},{'month':'2026-11-01','value':3600}]" "runs by month"
# values 60 70 80 90: approx_percentile picks the upper middle value for p50
for a in 'min 60' 'max 90' 'p50 80.0' 'p95 90.0'; do
  post "{\"metric\":\"heart_rate\",\"agg\":\"${a% *}\"}" >/dev/null
  expect "$(field '["rows"][0]["value"]')" "${a#* }" "heart_rate ${a% *}"
done

# 5. no readings in range is told apart from a result
post '{"metric":"heart_rate","from":"2026-11-01","to":"2026-11-02"}' >/dev/null
expect "$(field '["status"]')" no_data_in_range "empty range"

# 6. bad input is a 4xx with no stack trace; filters that do not fit the metric too
for body in '{"metric":"heart_rate","users":[]}' '{"metric":"heart_rate","users":["u 1"]}' '{"metric":"heart_rate","users":["u1;drop"]}' \
            '{"metric":"heart_rate","to":"9999-12-31"}' '{"metric":"heart_rate","from":"1969-12-31"}' '{"metric":"heart_rate","layer":"raw"}' '{"metric":"heart_rate","include_suspect":true}' '{"metric":"heart_rate","layer":"nope"}' '{"metric":"heart_rate","agg":"median"}' '{"metric":"nope"}' '{"metric":"heart_rate","from":"2026-10-05","to":"2026-10-01"}' \
            '{"metric":"heart_rate","workout_type":"run"}' '{"metric":"heart_rate","limit":100000}'; do
  expect "$(post "$body")" 422 "bad input $body"
  grep -q "Traceback" "$OUT" && fail "stack trace leaked"
done

# 6b. governed metrics (the semantic layer), exact numbers from known rows. Local day 2026-10-20, offset 0.
# u0090: heart rate every 15 min from 00:00 to 19:45 (80 rows). 27 of them fall in a sleep session (value 40), 4 in a workout
# (value 150), the other 49 are 60: resting heart rate 60 on 49 samples, coverage 20 of 24 hours, steps 5000+4000.
# u0091: the same steps but heart rate in 3 hours only, so the step-goal day is left out for lack of wear time.
# Sleep: u0090 has 6 awakenings (disrupted), u0092 one (not), u0093 only 10,000 s asleep (left out).
python3 - > "$OUT.sql" <<'EOF'
import itertools
n = itertools.count()
def ts(minutes): return "date_add('minute', %d, TIMESTAMP '2026-10-20 00:00:00 UTC')" % minutes
def row(table, user, minutes, value, attrs=None, metric=None):
    t = ts(minutes)
    a = "," + attrs if attrs else ""
    return f"('1','m{next(n)}','{user}','d1','{metric or table}',{t},0,CAST({t} AS timestamp(6)),{value},{value},'x','ok',{t},CAST(ARRAY[] AS array(varchar)),'1.4.0',TIMESTAMP '2026-10-21 00:00:00 UTC'{a})"
hr = [row("heart_rate", "u0090", 15 * i, 40 if i < 27 else 150 if 40 <= i < 44 else 60) for i in range(80)]
hr += [row("heart_rate", "u0091", 60 * h, 60) for h in (1, 2, 3)]
print("INSERT INTO lakehouse.curated.heart_rate VALUES " + ",".join(hr) + ";")
st = lambda u, m, v: row("steps", u, m, v, "CAST(ROW(300) AS row(interval_s integer))")
print("INSERT INTO lakehouse.curated.steps VALUES " + ",".join([st("u0090", 600, 5000), st("u0090", 700, 4000), st("u0091", 600, 5000), st("u0091", 700, 4000)]) + ";")
print("INSERT INTO lakehouse.curated.workout VALUES " + row("workout", "u0090", 600, 2700, "CAST(ROW('run',date_add('minute',660,TIMESTAMP '2026-10-20 00:00:00 UTC'),1,1,1,1) AS row(type varchar, end_ts timestamp(6) with time zone, avg_hr integer, max_hr integer, kcal integer, distance_m integer))") + ";")
def seg(user, start, secs, stage, sid):  # start is minutes from 2026-10-20 00:00 UTC (negative: the evening before)
    end = f"date_add('second', {secs}, date_add('minute', {start}, TIMESTAMP '2026-10-20 00:00:00 UTC'))"
    return row("sleep_stage", user, start, secs, f"CAST(ROW('{stage}',{end},'{sid}') AS row(stage varchar, end_ts timestamp(6) with time zone, session_id varchar))")
def night(user, awake_n, asleep_s):  # awake segments of 300 s, then one light segment; ends 2026-10-20 06:40 for u0090
    total = awake_n * 300 + asleep_s
    start = 400 - total // 60  # minutes
    segs, t = [], start
    for _ in range(awake_n):
        segs.append(seg(user, t, 300, "awake", user + "s")); t += 5
    segs.append(seg(user, t, asleep_s, "light", user + "s"))
    return segs
rows = night("u0090", 6, 25800) + night("u0092", 1, 28000) + night("u0093", 1, 10000)
print("INSERT INTO lakehouse.curated.sleep_stage VALUES " + ",".join(rows) + ";")
EOF
python3 - "$OUT.sql" <<'EOF' || fail "could not run the metric fixture"
import subprocess, sys
for stmt in open(sys.argv[1]).read().split(";\n"):
    if stmt.strip():
        subprocess.run(["docker", "compose", "-p", "hqs-api", "-f", "test.compose.yaml", "exec", "-T", "trino", "trino", "--execute", stmt], check=True, capture_output=True)
EOF
mq() { curl -s -o "$OUT" -w '%{http_code}' -X POST "localhost:18000/metrics/$1/query" -H 'Content-Type: application/json' -d "$2"; }
close() { python3 -c "import sys; sys.exit(0 if abs(float('$1')-float('$2'))<1e-6 else 1)" || fail "$3: expected $2, got $1"; }
U='"from":"2026-10-20","to":"2026-10-20"'
expect "$(curl -s localhost:18000/metrics | python3 -c "import json,sys; print(' '.join(m['name'] for m in json.load(sys.stdin)))")" "resting_hr disrupted_night night_wakeups coverage step_goal_day" "metric list"
expect "$(mq resting_hr "{\"users\":[\"u0090\"],$U}")" 200 "resting_hr status"
close "$(field '["rows"][0]["value"]')" 60 "resting heart rate (sleep and workout samples left out)"
expect "$(field '["values_used"]')" 1 "resting_hr values used"
expect "$(mq resting_hr "{\"users\":[\"u0091\"],$U}")-$(field '["status"]')" 200-no_data_in_range "resting_hr needs 30 samples"
close "$(mq coverage "{\"users\":[\"u0090\"],$U}" >/dev/null; field '["rows"][0]["value"]')" 0.8333333333 "coverage 20 of 24 hours"
mq coverage "{\"users\":[\"u0091\"],$U}" >/dev/null; close "$(field '["rows"][0]["value"]')" 0.125 "coverage 3 of 24 hours"
mq step_goal_day "{\"agg\":\"sum\",\"users\":[\"u0090\",\"u0091\"],$U}" >/dev/null
expect "$(field '["rows"][0]["value"]')-$(field '["values_used"]')" 1-1 "step-goal day: u0091 lacks wear time"
mq disrupted_night "{\"agg\":\"sum\",\"group_by\":[\"user\"],\"users\":[\"u0090\",\"u0092\",\"u0093\"],$U}" >/dev/null
expect "$(field '["rows"]' | tr -d ' ')" "[{'user_id':'u0090','value':1},{'user_id':'u0092','value':0}]" "disrupted nights (u0093 under 4 h asleep left out)"
mq night_wakeups "{\"agg\":\"avg\",\"users\":[\"u0090\",\"u0092\"],$U}" >/dev/null
close "$(field '["rows"][0]["value"]')" 3.5 "mean awakenings per night"
expect "$(mq nope '{}')" 404 "unknown metric"
expect "$(mq resting_hr '{"group_by":["reason"]}')" 422 "metric group_by reason"
expect "$(mq resting_hr '{"layer":"all"}')" 422 "metric query takes no layer"
expect "$(curl -s -o /dev/null -w '%{http_code}' localhost:18000/metrics/nope)" 404 "describe unknown metric"
rm -f "$OUT.sql"

# 6c. the MCP server, called by a real MCP client (the SDK's) over streamable HTTP: it lists its four tools and serves its guide and a question
# asked through it gives the endpoint's number; a bad metric is a tool error, not a crash.
"${DC[@]}" exec -T mcp python - <<'EOF' || fail "mcp check"
import asyncio, json
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client
async def main():
    async with streamablehttp_client("http://localhost:8001/mcp") as (r, w, _):
        async with ClientSession(r, w) as s:
            await s.initialize()
            assert sorted(t.name for t in (await s.list_tools()).tools) == ["data_range", "describe_metric", "list_metrics", "query_metric"]
            dr = json.loads((await s.call_tool("data_range", {})).content[0].text)
            assert dr["first_day"] == "2026-10-01" and dr["last_day"] == "2026-10-20", dr
            guide = (await s.read_resource("guide://health-metrics")).contents[0].text
            assert "data_range" in guide and "not medical advice" in guide.lower(), guide[:200]
            d = json.loads((await s.call_tool("query_metric", {"metric": "resting_hr", "users": ["u0090"], "from_day": "2026-10-20", "to_day": "2026-10-20"})).content[0].text)
            assert d["rows"][0]["value"] == 60 and d["values_used"] == 1 and d["sql"] and d["definition"]["rules"], d
            bad = await s.call_tool("query_metric", {"metric": "nope"})
            assert bad.isError and "no metric" in bad.content[0].text, bad
asyncio.run(main())
EOF

# 7. the published specification is the one the service serves (docs/api/openapi.json, no need to boot anything to read it)
curl -s localhost:18000/openapi.json | python3 -c "import json,sys; print(json.dumps(json.load(sys.stdin), indent=2, sort_keys=True))" \
  | diff -q - ../../docs/api/openapi.json >/dev/null || fail "docs/api/openapi.json is out of date: run scripts/export-openapi.sh"
[ "$(curl -s -o /dev/null -w '%{http_code}' localhost:18000/docs)" = 200 ] || fail "/docs not served"

# 8. the data store is down: 503 "unavailable", no stack trace. Last step: it stops Trino.
# Not tested: the 504 path (EXCEEDED_TIME_LIMIT) needs a query slower than QUERY_TIMEOUT_S.
"${DC[@]}" stop trino >/dev/null 2>&1
expect "$(post '{"metric":"heart_rate"}')" 503 "trino stopped"
grep -q '"error":"unavailable"' "$OUT" || fail "503 body lacks error unavailable: $(cat "$OUT")"
grep -q "Traceback" "$OUT" && fail "stack trace leaked"

echo "ok: endpoint answers exactly, governed metrics included: dedup, suspect excluded, local days, truncation flag, no-data status, 422 on bad input, OpenAPI spec up to date"

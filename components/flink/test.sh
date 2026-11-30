#!/usr/bin/env bash
# Pipeline test with known events: Kafka -> Flink -> curated and quarantine Iceberg tables, read back through Trino.
# Checks the contract rules one by one: first copy kept; rows a rule rejects (impossible value, device-flagged,
# an end before the start) go to quarantine and not to curated; errors derivable from the row are corrected (duration
# recomputed, swapped peak and average heart rate put back) and flagged; an in-range jump is kept; late is flagged but
# kept; local time; typed nested attrs for steps, sleep and workouts.
set -euo pipefail
cd "$(dirname "$0")"
fail() { echo "FAIL: $*"; exit 1; }
export CURATE_COMMIT_INTERVAL=10s   # test only: commit often
# other host ports than the defaults, so this test also runs while the main stack is up
export SEAWEEDFS_PORT=48333 POLARIS_PORT=48181 TRINO_PORT=48080 KAFKA_PORT=49094 FLINK_PORT=48081
DC=(docker compose -p hqs-flink -f test.compose.yaml)
trap '"${DC[@]}" down -v >/dev/null 2>&1' EXIT
"${DC[@]}" up -d --build >/dev/null 2>&1 || fail "docker compose up"
for _ in $(seq 1 90); do
  [ "$("${DC[@]}" ps -a flink-curate --format '{{.Health}}')" = healthy ] && break
  "${DC[@]}" logs flink-curate 2>&1 | grep -q "Could not execute SQL statement" && fail "the job SQL was rejected: $("${DC[@]}" logs flink-curate 2>&1 | grep -A2 'Could not execute' | head -3)"
  sleep 4
done
[ "$("${DC[@]}" ps -a flink-curate --format '{{.Health}}')" = healthy ] || fail "curation job not submitted: $("${DC[@]}" logs flink-curate 2>&1 | tail -3)"
sql() { "${DC[@]}" exec -T trino trino --output-format=CSV_UNQUOTED --execute "$1" 2>/dev/null; }

# ev <metric> <id> <user> <event_ts> <offset> <value> <unit> <ingest_ts> <attrs json>   (QUAL=suspect for a device-flagged one)
ev() { echo "{\"schema_version\":\"1\",\"event_id\":\"$2\",\"user_id\":\"$3\",\"device_id\":\"d1\",\"metric\":\"$1\",\"event_ts\":\"$4\",\"tz_offset_min\":$5,\"value\":$6,\"unit\":\"$7\",\"quality\":\"${QUAL:-ok}\",\"ingest_ts\":\"$8\",\"attrs\":$9}"; }
hr() { ev heart_rate "$1" "$2" "$3" "$4" "$5" bpm "$6" '{}'; }
{
  hr e1 u0001 2026-10-01T10:00:00Z 120 60 2026-10-01T10:00:10Z
  hr e1 u0001 2026-10-01T10:00:00Z 120 60 2026-10-01T12:00:00Z          # re-sent copy
  hr e2 u0001 2026-10-01T11:00:00Z 120 255 2026-10-01T11:00:05Z        # impossible value
  QUAL=suspect hr sus1 u0001 2026-10-01T11:30:00Z 120 70 2026-10-01T11:30:05Z   # the device flagged it
  hr l1 u0001 2026-10-01T09:00:00Z 120 70 2026-10-01T13:30:00Z         # arrives 4.5 h late
  hr lc1 u0003 2026-10-01T23:30:00Z 120 80 2026-10-01T23:30:05Z        # local day is the next one
  for i in 1 2 3 4 5; do v=$((58 + i * 2)); [ $i = 4 ] && v=150; hr s$i u0002 2026-10-02T10:0${i}:00Z 60 $v 2026-10-02T10:0${i}:05Z; done
  ev steps st1 u0001 2026-10-01T08:00:00Z 120 13 count 2026-10-01T08:01:00Z '{"interval_s":300}'
  ev sleep_stage sl1 u0001 2026-10-01T01:00:00Z 120 1800 s 2026-10-01T01:31:00Z '{"stage":"deep","end_ts":"2026-10-01T01:30:00Z","session_id":"u0001-2026-10-01"}'
  ev sleep_stage sl1 u0001 2026-10-01T01:00:00Z 120 1800 s 2026-10-01T05:00:00Z '{"stage":"deep","end_ts":"2026-10-01T01:30:00Z","session_id":"u0001-2026-10-01"}'   # re-sent copy, hours later
  ev sleep_stage sl2 u0001 2026-10-01T02:00:00Z 120 999 s 2026-10-01T02:31:00Z '{"stage":"light","end_ts":"2026-10-01T02:30:00Z","session_id":"u0001-2026-10-01"}'   # 999 s is not 1800 s: corrected
  ev sleep_stage sl3 u0001 2026-10-01T03:00:00Z 120 1800 s 2026-10-01T03:31:00Z '{"stage":"rem","end_ts":"2026-10-01T02:50:00Z","session_id":"u0001-2026-10-01"}'     # ends before it starts: quarantined
  ev workout w1 u0001 2026-10-01T16:00:00Z 120 1800 s 2026-10-01T16:31:00Z '{"type":"run","end_ts":"2026-10-01T16:30:00Z","avg_hr":150,"max_hr":170,"kcal":300,"distance_m":4500}'
  ev workout w2 u0001 2026-10-01T18:00:00Z 120 1800 s 2026-10-01T18:31:00Z '{"type":"run","end_ts":"2026-10-01T18:30:00Z","avg_hr":150,"max_hr":120,"kcal":300,"distance_m":4500}'   # peak below average: swapped back
  ev workout w3 u0001 2026-10-01T19:00:00Z 120 1800 s 2026-10-01T19:31:00Z '{"type":"run","end_ts":"2026-10-01T18:50:00Z","avg_hr":150,"max_hr":170,"kcal":300,"distance_m":4500}'   # ends before it starts: quarantined
  ev workout w4 u0001 2026-10-01T20:00:00Z 120 2400 s 2026-10-01T20:31:00Z '{"type":"run","end_ts":"2026-10-01T20:30:00Z","avg_hr":150,"max_hr":170,"kcal":300,"distance_m":4500}'   # 2400 s is not 1800 s: corrected
  QUAL=suspect ev workout w5 u0001 2026-10-01T21:00:00Z 120 999 s 2026-10-01T21:31:00Z '{"type":"run","end_ts":"2026-10-01T21:30:00Z","avg_hr":150,"max_hr":120,"kcal":300,"distance_m":4500}'   # device-flagged AND inconsistent: quarantined, nothing corrected
} | sed -E 's/.*"user_id":"([^"]*)".*/\1\t&/' > /tmp/hqs-flink-events.tsv
# a malformed record must be skipped, not stop the job (keyed like the others)
printf 'u9999\tthis is not json\n' >> /tmp/hqs-flink-events.tsv
# keyed by user_id like the replay service: one user's events stay in one partition, in order, so "first copy" is well defined
"${DC[@]}" exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic health-events \
  --property parse.key=true < /tmp/hqs-flink-events.tsv >/dev/null; rm -f /tmp/hqs-flink-events.tsv

# wait until everything has landed. Curated (heart_rate steps sleep workout): 8 1 2 3. Quarantine: 2 0 1 2.
counts() { for ns in curated quarantine; do for t in heart_rate steps sleep_stage workout; do sql "SELECT count(*) FROM lakehouse.$ns.$t" | tail -1; done; done | tr '\n' ' '; }
for _ in $(seq 1 40); do N=$(counts); [ "$N" = "8 1 2 3 2 0 1 2 " ] && break; sleep 6; done
[ "$N" = "8 1 2 3 2 0 1 2 " ] || fail "rows (curated hr steps sleep workout, quarantine hr steps sleep workout): $N, expected 8 1 2 3 2 0 1 2. $("${DC[@]}" logs flink-taskmanager 2>&1 | grep -i exception | head -2)"

expect() { [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"; }
q() { sql "$1" | tail -1; }
C=lakehouse.curated; Q=lakehouse.quarantine
flags() { echo "cast(value_raw as varchar) || ',' || coalesce(cast(value_clean as varchar), 'NULL') || ',' || array_join(dq_flags, '+')"; }
expect "$(q "SELECT count(*) FROM $C.heart_rate WHERE event_id = 'e1'")" 1 "one row for a re-sent event"
# the FIRST copy survived (ingest 10:00:10, not the 12:00:00 re-send, which would also have been flagged late)
expect "$(q "SELECT cast(ingest_ts as varchar) || ',' || array_join(dq_flags, '+') FROM $C.heart_rate WHERE event_id = 'e1'")" "2026-10-01 10:00:10.000000 UTC," "the first copy is the one kept"
expect "$(q "SELECT cast(ingest_ts as varchar) || ',' || array_join(dq_flags, '+') FROM $C.sleep_stage WHERE event_id = 'sl1'")" "2026-10-01 01:31:00.000000 UTC," "the first copy of a sleep segment is kept"
expect "$(q "SELECT count(*) FROM $C.heart_rate WHERE event_id IN ('e2', 'sus1')")" 0 "rejected readings are not in curated"
expect "$(q "SELECT $(flags) FROM $Q.heart_rate WHERE event_id = 'e2'")" "255,NULL,out_of_range" "impossible value in quarantine with its reason"
expect "$(q "SELECT $(flags) FROM $Q.heart_rate WHERE event_id = 'sus1'")" "70,NULL,device_suspect" "device-flagged reading in quarantine with its reason"
# a sharp rise in range (60 -> 150) is real physiology (a workout starts), not a rule violation: kept as it is
expect "$(q "SELECT $(flags) FROM $C.heart_rate WHERE event_id = 's4'")" "150,150," "an in-range jump is not rejected"
expect "$(q "SELECT $(flags) FROM $C.heart_rate WHERE event_id = 'l1'")" "70,70,late" "late kept and flagged"
expect "$(q "SELECT cast(local_ts as varchar) FROM $C.heart_rate WHERE event_id = 'lc1'")" "2026-10-02 01:30:00.000000" "local time from the reported offset"
expect "$(q "SELECT attrs.interval_s FROM $C.steps")" 300 "steps attrs typed"
expect "$(q "SELECT attrs.stage || ',' || cast(attrs.end_ts as varchar) || ',' || $(flags) FROM $C.sleep_stage WHERE event_id = 'sl1'")" "deep,2026-10-01 01:30:00.000000 UTC,1800,1800," "valid sleep untouched, attrs typed, end time a timestamp"
# corrections: the row stays in curated, value_raw is what the device said, value_clean what the row implies
expect "$(q "SELECT $(flags) FROM $C.sleep_stage WHERE event_id = 'sl2'")" "999,1800,duration_corrected" "sleep duration recomputed from start and end"
expect "$(q "SELECT $(flags) FROM $C.workout WHERE event_id = 'w4'")" "2400,1800,duration_corrected" "workout duration recomputed from start and end"
expect "$(q "SELECT cast(attrs.avg_hr as varchar) || ',' || cast(attrs.max_hr as varchar) || ',' || array_join(dq_flags, '+') FROM $C.workout WHERE event_id = 'w2'")" "120,150,hr_swapped" "swapped peak and average put back"
expect "$(q "SELECT attrs.type || ',' || cast(attrs.avg_hr as varchar) || ',' || cast(attrs.max_hr as varchar) FROM $C.workout WHERE event_id = 'w1'")" "run,150,170" "valid workout untouched"
# nothing in the row says which time is wrong: quarantined, not corrected
expect "$(q "SELECT array_join(dq_flags, '+') FROM $Q.sleep_stage WHERE event_id = 'sl3'")" "bad_interval" "sleep that ends before it starts in quarantine"
expect "$(q "SELECT array_join(dq_flags, '+') FROM $Q.workout WHERE event_id = 'w3'")" "bad_interval" "workout that ends before it starts in quarantine"
expect "$(q "SELECT count(*) FROM $C.sleep_stage WHERE event_id = 'sl3'") $(q "SELECT count(*) FROM $C.workout WHERE event_id = 'w3'")" "0 0" "bad intervals are not in curated"
# a quarantined row was not corrected, so it carries no correction flags and keeps what arrived (also the swapped figures)
expect "$(q "SELECT $(flags) || ',' || cast(attrs.avg_hr as varchar) || ',' || cast(attrs.max_hr as varchar) FROM $Q.workout WHERE event_id = 'w5'")" "999,NULL,device_suspect,150,120" "quarantine has no correction flags and the original figures"

# the malformed record did not stop the job
curl -s localhost:$FLINK_PORT/jobs/overview | grep -q '"state":"RUNNING"' || fail "the curation job is not running after a malformed record"

# lineage: every curated and quarantine row says which contract version cleaned it, and when
VER=$(sed -n 's/^version: *//p' ../../contracts/health_events.odcs.yaml | head -1)
for t in heart_rate steps sleep_stage workout; do
  for ns in $C $Q; do
    expect "$(q "SELECT count(*) FROM $ns.$t WHERE contract_version <> '$VER' OR curated_at IS NULL")" 0 "$ns.$t carries the contract version ($VER) and a curated_at time"
  done
done
# governance evidence: every column of every table carries its classification, read back from the catalog
expect "$(q "SELECT count(*) FROM lakehouse.information_schema.columns WHERE table_schema IN ('raw', 'curated', 'quarantine') AND (comment IS NULL OR comment NOT LIKE 'classification=%')")" 0 "every column has a classification comment"
expect "$(q "SELECT comment FROM lakehouse.information_schema.columns WHERE table_schema = 'curated' AND table_name = 'workout' AND column_name = 'value_raw'")" "classification=health" "measurements are classified health"
expect "$(q "SELECT comment FROM lakehouse.information_schema.columns WHERE table_schema = 'curated' AND table_name = 'workout' AND column_name = 'local_ts'")" "classification=quasi-identifier" "local time is a quasi-identifier"
expect "$(q "SELECT comment FROM lakehouse.information_schema.columns WHERE table_schema = 'raw' AND table_name = 'heart_rate' AND column_name = 'user_id'")" "classification=pseudonymous-id" "user ids are pseudonymous"

echo "ok: kafka -> flink -> curated and quarantine: rejected rows quarantined with their reasons, derivable errors corrected, first copy kept, malformed record skipped, late flagged, local time, typed attrs, contract version and classification on every row and column"

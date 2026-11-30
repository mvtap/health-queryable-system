#!/usr/bin/env bash
# Sends more data to a running stack, one event at a time, like a new device (a new user) sending as it measures.
# Each run is the next free user (u0021 after the default 20) and, by default, the day after the last day of data.
#   scripts/device.sh [--rate N] [--days N] [--start YYYY-MM-DD] [--user N]
#   --rate   events per second (default 5; a day of one user is about 300 events); 0 = as fast as possible
#   --user   the number of the user (u0021 = 21), to choose it yourself
# The events reach the tables within about two minutes (the sink and the Flink job commit every 60 s). Wait for them
# before the next run: it looks for the next free user in the raw tables.
set -euo pipefail
cd "$(dirname "$0")/.."
RATE=5; DAYS=1; START=""; USERNUM=""
while [ $# -gt 0 ]; do
  case "$1" in
    --rate) RATE=$2; shift 2 ;; --days) DAYS=$2; shift 2 ;; --start) START=$2; shift 2 ;; --user) USERNUM=$2; shift 2 ;;
    *) echo "usage: $0 [--rate N] [--days N] [--start YYYY-MM-DD] [--user N]"; exit 2 ;;
  esac
done
t() { docker compose exec -T trino trino --output-format=CSV_UNQUOTED --execute "$1" 2>/dev/null | tail -1; }
docker compose ps --status running --format '{{.Service}}' | grep -qx kafka || { echo "ERROR: the stack is not running (docker compose up)" >&2; exit 1; }
MAXU=$(t "SELECT max(user_id) FROM lakehouse.raw.heart_rate")
[ -n "$MAXU" ] && [ "$MAXU" != null ] || { echo "ERROR: no data in the raw tables yet: wait for the first load (scripts/demo.sh)" >&2; exit 1; }
[ -n "$USERNUM" ] || USERNUM=$(( 10#${MAXU#u} + 1 ))
[ -n "$START" ] || START=$(t "SELECT CAST(date_add('day', 1, max(CAST(local_ts AS date))) AS varchar) FROM lakehouse.curated.heart_rate")
printf -v DEVICE 'u%04d' "$USERNUM"
echo "new device $DEVICE: $DAYS day(s) from $START, $RATE events per second (last user in the tables: $MAXU)"
docker compose run --rm --no-deps -T -e REPLAY_APPEND=1 -e REPLAY_RATE="$RATE" -e GEN_USERS=1 -e GEN_FIRST_USER="$USERNUM" \
  -e GEN_DAYS="$DAYS" -e GEN_START="$START" replay
echo "sent. They are queryable within about two minutes, for example:"
echo "  curl -s -X POST localhost:8000/query -H 'Content-Type: application/json' -d '{\"metric\":\"heart_rate\",\"agg\":\"count\",\"users\":[\"$DEVICE\"]}'"

#!/bin/sh
# Fills the credentials into the job file and submits it; then checks every 30 s that a job is alive, and submits
# again if not. Safe to run again: it never starts a second job while one is alive.
# Alive = the job `curate-health-events` is in a non-terminal state (RUNNING, RESTARTING, INITIALIZING, CREATED,
# RECONCILING, FAILING: Flink's restart strategy is still at work, so submitting again would duplicate it).
# Not alive = FAILED, CANCELED, FINISHED, CANCELLING (on its way out), or no such job.
# ponytail: sql-client's own exit status is lost in the masking pipe (POSIX sh has no pipefail); running() is the check.
set -eu
REST=http://flink-jobmanager:8081
SECRETS="POLARIS_CLIENT_SECRET S3_ACCESS_KEY S3_SECRET_KEY"
running() {
  curl -sf "$REST/jobs/overview" \
    | grep -o '"name":"curate-health-events"[^}]*"state":"[A-Z]*"' | sed 's/.*"state":"//; s/"$//' \
    | grep -qE '^(RUNNING|RESTARTING|INITIALIZING|CREATED|RECONCILING|FAILING)$'
}
submit() {
  umask 077
  cp /job.sql.tpl /tmp/job.sql
  : > /tmp/mask.sed
  for v in CURATE_COMMIT_INTERVAL KAFKA_TOPIC POLARIS_CATALOG POLARIS_CLIENT_ID POLARIS_CLIENT_SECRET S3_ACCESS_KEY S3_SECRET_KEY; do
    val=$(printenv "$v")
    sql=$(printf '%s' "$val" | sed "s/'/''/g")                        # a quote inside a SQL string literal is doubled
    sed -i "s|\${$v}|$(printf '%s' "$sql" | sed 's/[\&|]/\\&/g')|g" /tmp/job.sql   # & \ | are special in a sed replacement
  done
  for v in $SECRETS; do  # mask filter: every secret value (as is, and as written into the SQL) becomes ***
    for s in "$(printenv "$v")" "$(printenv "$v" | sed "s/'/''/g")"; do
      [ -n "$s" ] && printf 's|%s|***|g\n' "$(printf '%s' "$s" | sed 's/[][\.*^$|]/\\&/g')" >> /tmp/mask.sed
    done
  done
  /opt/flink/bin/sql-client.sh -Drest.address=flink-jobmanager -Drest.port=8081 -f /tmp/job.sql 2>&1 | sed -f /tmp/mask.sed
  rm -f /tmp/job.sql /tmp/mask.sed
}
until running; do
  echo "submitting the curation job"
  submit || echo "submit failed, will retry"
  rm -f /tmp/job.sql /tmp/mask.sed
  for _ in 1 2 3 4 5 6 7 8 9 10; do running && break; sleep 3; done
done
touch /tmp/job-submitted
while true; do
  sleep 30
  running || { rm -f /tmp/job-submitted; echo "no live job, submitting again"; submit || true; rm -f /tmp/job.sql /tmp/mask.sed; running && touch /tmp/job-submitted; }
done

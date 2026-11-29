#!/bin/sh
# Fills the credentials into the job file and submits it; then checks every 30 s that a job is running, and submits
# again if not. Safe to run again: it never starts a second job while one is running.
set -eu
REST=http://flink-jobmanager:8081
running() { curl -sf "$REST/jobs/overview" | grep -q '"state":"RUNNING"'; }
submit() {
  cp /job.sql.tpl /tmp/job.sql
  for v in CURATE_COMMIT_INTERVAL KAFKA_TOPIC POLARIS_CATALOG POLARIS_CLIENT_ID POLARIS_CLIENT_SECRET S3_ACCESS_KEY S3_SECRET_KEY; do
    sed -i "s|\${$v}|$(printenv "$v")|g" /tmp/job.sql
  done
  /opt/flink/bin/sql-client.sh -Drest.address=flink-jobmanager -Drest.port=8081 -f /tmp/job.sql
}
until running; do
  echo "submitting the curation job"
  submit || echo "submit failed, will retry"
  for _ in 1 2 3 4 5 6 7 8 9 10; do running && break; sleep 3; done
done
touch /tmp/job-submitted
while true; do
  sleep 30
  running || { rm -f /tmp/job-submitted; echo "no running job, submitting again"; submit || true; running && touch /tmp/job-submitted; }
done

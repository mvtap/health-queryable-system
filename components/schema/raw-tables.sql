-- GENERATED from contracts/health_events.odcs.yaml (version 1.4.0) by contracts/generate.py. Do not edit:
-- change the contract, run scripts/generate-from-contract.sh, commit both.
-- Raw layer: one table per metric, as received. Partitioned by day of ARRIVAL (ingest_ts): raw is
-- append-only, so a late event lands in today's partition and past partitions never change again.

CREATE TABLE IF NOT EXISTS lakehouse.raw.heart_rate (
  schema_version varchar COMMENT 'classification=internal',
  event_id varchar COMMENT 'classification=internal',
  user_id varchar COMMENT 'classification=pseudonymous-id',
  device_id varchar COMMENT 'classification=pseudonymous-id',
  metric varchar COMMENT 'classification=internal',
  event_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  tz_offset_min integer COMMENT 'classification=quasi-identifier',
  value integer COMMENT 'classification=health',
  unit varchar COMMENT 'classification=internal',
  quality varchar COMMENT 'classification=internal',
  ingest_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier'
) WITH (partitioning = ARRAY['day(ingest_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.raw.steps (
  schema_version varchar COMMENT 'classification=internal',
  event_id varchar COMMENT 'classification=internal',
  user_id varchar COMMENT 'classification=pseudonymous-id',
  device_id varchar COMMENT 'classification=pseudonymous-id',
  metric varchar COMMENT 'classification=internal',
  event_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  tz_offset_min integer COMMENT 'classification=quasi-identifier',
  value integer COMMENT 'classification=health',
  unit varchar COMMENT 'classification=internal',
  quality varchar COMMENT 'classification=internal',
  ingest_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  attrs row(interval_s integer) COMMENT 'classification=health'
) WITH (partitioning = ARRAY['day(ingest_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.raw.sleep_stage (
  schema_version varchar COMMENT 'classification=internal',
  event_id varchar COMMENT 'classification=internal',
  user_id varchar COMMENT 'classification=pseudonymous-id',
  device_id varchar COMMENT 'classification=pseudonymous-id',
  metric varchar COMMENT 'classification=internal',
  event_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  tz_offset_min integer COMMENT 'classification=quasi-identifier',
  value integer COMMENT 'classification=health',
  unit varchar COMMENT 'classification=internal',
  quality varchar COMMENT 'classification=internal',
  ingest_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  attrs row(stage varchar, end_ts timestamp(6) with time zone, session_id varchar) COMMENT 'classification=health'
) WITH (partitioning = ARRAY['day(ingest_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.raw.workout (
  schema_version varchar COMMENT 'classification=internal',
  event_id varchar COMMENT 'classification=internal',
  user_id varchar COMMENT 'classification=pseudonymous-id',
  device_id varchar COMMENT 'classification=pseudonymous-id',
  metric varchar COMMENT 'classification=internal',
  event_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  tz_offset_min integer COMMENT 'classification=quasi-identifier',
  value integer COMMENT 'classification=health',
  unit varchar COMMENT 'classification=internal',
  quality varchar COMMENT 'classification=internal',
  ingest_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  attrs row(type varchar, end_ts timestamp(6) with time zone, avg_hr integer, max_hr integer, kcal integer, distance_m integer) COMMENT 'classification=health'
) WITH (partitioning = ARRAY['day(ingest_ts)']);

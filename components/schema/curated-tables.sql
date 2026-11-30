-- GENERATED from contracts/health_events.odcs.yaml (version 1.4.0) by contracts/generate.py. Do not edit:
-- change the contract, run scripts/generate-from-contract.sh, commit both.
-- Curated layer: validated and cleaned by the contract's quality rules. value_raw is what arrived,
-- value_clean the corrected value, dq_flags the rules that fired, contract_version the contract that cleaned the
-- row, curated_at when. Partitioned by the UTC day of the event (local_ts is event time plus the device's reported
-- offset). Quarantine has the same columns: rows no rule could fix, with the rules that fired; raw keeps them too.
-- Every column carries its classification from the contract as a column comment.

CREATE TABLE IF NOT EXISTS lakehouse.curated.heart_rate (
  schema_version varchar COMMENT 'classification=internal',
  event_id varchar COMMENT 'classification=internal',
  user_id varchar COMMENT 'classification=pseudonymous-id',
  device_id varchar COMMENT 'classification=pseudonymous-id',
  metric varchar COMMENT 'classification=internal',
  event_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  tz_offset_min integer COMMENT 'classification=quasi-identifier',
  local_ts timestamp(6) COMMENT 'classification=quasi-identifier',
  value_raw integer COMMENT 'classification=health',
  value_clean integer COMMENT 'classification=health',
  unit varchar COMMENT 'classification=internal',
  quality varchar COMMENT 'classification=internal',
  ingest_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  dq_flags array(varchar) COMMENT 'classification=internal',
  contract_version varchar COMMENT 'classification=internal',
  curated_at timestamp(6) with time zone COMMENT 'classification=internal'
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.curated.steps (
  schema_version varchar COMMENT 'classification=internal',
  event_id varchar COMMENT 'classification=internal',
  user_id varchar COMMENT 'classification=pseudonymous-id',
  device_id varchar COMMENT 'classification=pseudonymous-id',
  metric varchar COMMENT 'classification=internal',
  event_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  tz_offset_min integer COMMENT 'classification=quasi-identifier',
  local_ts timestamp(6) COMMENT 'classification=quasi-identifier',
  value_raw integer COMMENT 'classification=health',
  value_clean integer COMMENT 'classification=health',
  unit varchar COMMENT 'classification=internal',
  quality varchar COMMENT 'classification=internal',
  ingest_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  dq_flags array(varchar) COMMENT 'classification=internal',
  contract_version varchar COMMENT 'classification=internal',
  curated_at timestamp(6) with time zone COMMENT 'classification=internal',
  attrs row(interval_s integer) COMMENT 'classification=health'
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.curated.sleep_stage (
  schema_version varchar COMMENT 'classification=internal',
  event_id varchar COMMENT 'classification=internal',
  user_id varchar COMMENT 'classification=pseudonymous-id',
  device_id varchar COMMENT 'classification=pseudonymous-id',
  metric varchar COMMENT 'classification=internal',
  event_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  tz_offset_min integer COMMENT 'classification=quasi-identifier',
  local_ts timestamp(6) COMMENT 'classification=quasi-identifier',
  value_raw integer COMMENT 'classification=health',
  value_clean integer COMMENT 'classification=health',
  unit varchar COMMENT 'classification=internal',
  quality varchar COMMENT 'classification=internal',
  ingest_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  dq_flags array(varchar) COMMENT 'classification=internal',
  contract_version varchar COMMENT 'classification=internal',
  curated_at timestamp(6) with time zone COMMENT 'classification=internal',
  attrs row(stage varchar, end_ts timestamp(6) with time zone, session_id varchar) COMMENT 'classification=health'
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.curated.workout (
  schema_version varchar COMMENT 'classification=internal',
  event_id varchar COMMENT 'classification=internal',
  user_id varchar COMMENT 'classification=pseudonymous-id',
  device_id varchar COMMENT 'classification=pseudonymous-id',
  metric varchar COMMENT 'classification=internal',
  event_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  tz_offset_min integer COMMENT 'classification=quasi-identifier',
  local_ts timestamp(6) COMMENT 'classification=quasi-identifier',
  value_raw integer COMMENT 'classification=health',
  value_clean integer COMMENT 'classification=health',
  unit varchar COMMENT 'classification=internal',
  quality varchar COMMENT 'classification=internal',
  ingest_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  dq_flags array(varchar) COMMENT 'classification=internal',
  contract_version varchar COMMENT 'classification=internal',
  curated_at timestamp(6) with time zone COMMENT 'classification=internal',
  attrs row(type varchar, end_ts timestamp(6) with time zone, avg_hr integer, max_hr integer, kcal integer, distance_m integer) COMMENT 'classification=health'
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.quarantine.heart_rate (
  schema_version varchar COMMENT 'classification=internal',
  event_id varchar COMMENT 'classification=internal',
  user_id varchar COMMENT 'classification=pseudonymous-id',
  device_id varchar COMMENT 'classification=pseudonymous-id',
  metric varchar COMMENT 'classification=internal',
  event_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  tz_offset_min integer COMMENT 'classification=quasi-identifier',
  local_ts timestamp(6) COMMENT 'classification=quasi-identifier',
  value_raw integer COMMENT 'classification=health',
  value_clean integer COMMENT 'classification=health',
  unit varchar COMMENT 'classification=internal',
  quality varchar COMMENT 'classification=internal',
  ingest_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  dq_flags array(varchar) COMMENT 'classification=internal',
  contract_version varchar COMMENT 'classification=internal',
  curated_at timestamp(6) with time zone COMMENT 'classification=internal'
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.quarantine.steps (
  schema_version varchar COMMENT 'classification=internal',
  event_id varchar COMMENT 'classification=internal',
  user_id varchar COMMENT 'classification=pseudonymous-id',
  device_id varchar COMMENT 'classification=pseudonymous-id',
  metric varchar COMMENT 'classification=internal',
  event_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  tz_offset_min integer COMMENT 'classification=quasi-identifier',
  local_ts timestamp(6) COMMENT 'classification=quasi-identifier',
  value_raw integer COMMENT 'classification=health',
  value_clean integer COMMENT 'classification=health',
  unit varchar COMMENT 'classification=internal',
  quality varchar COMMENT 'classification=internal',
  ingest_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  dq_flags array(varchar) COMMENT 'classification=internal',
  contract_version varchar COMMENT 'classification=internal',
  curated_at timestamp(6) with time zone COMMENT 'classification=internal',
  attrs row(interval_s integer) COMMENT 'classification=health'
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.quarantine.sleep_stage (
  schema_version varchar COMMENT 'classification=internal',
  event_id varchar COMMENT 'classification=internal',
  user_id varchar COMMENT 'classification=pseudonymous-id',
  device_id varchar COMMENT 'classification=pseudonymous-id',
  metric varchar COMMENT 'classification=internal',
  event_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  tz_offset_min integer COMMENT 'classification=quasi-identifier',
  local_ts timestamp(6) COMMENT 'classification=quasi-identifier',
  value_raw integer COMMENT 'classification=health',
  value_clean integer COMMENT 'classification=health',
  unit varchar COMMENT 'classification=internal',
  quality varchar COMMENT 'classification=internal',
  ingest_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  dq_flags array(varchar) COMMENT 'classification=internal',
  contract_version varchar COMMENT 'classification=internal',
  curated_at timestamp(6) with time zone COMMENT 'classification=internal',
  attrs row(stage varchar, end_ts timestamp(6) with time zone, session_id varchar) COMMENT 'classification=health'
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.quarantine.workout (
  schema_version varchar COMMENT 'classification=internal',
  event_id varchar COMMENT 'classification=internal',
  user_id varchar COMMENT 'classification=pseudonymous-id',
  device_id varchar COMMENT 'classification=pseudonymous-id',
  metric varchar COMMENT 'classification=internal',
  event_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  tz_offset_min integer COMMENT 'classification=quasi-identifier',
  local_ts timestamp(6) COMMENT 'classification=quasi-identifier',
  value_raw integer COMMENT 'classification=health',
  value_clean integer COMMENT 'classification=health',
  unit varchar COMMENT 'classification=internal',
  quality varchar COMMENT 'classification=internal',
  ingest_ts timestamp(6) with time zone COMMENT 'classification=quasi-identifier',
  dq_flags array(varchar) COMMENT 'classification=internal',
  contract_version varchar COMMENT 'classification=internal',
  curated_at timestamp(6) with time zone COMMENT 'classification=internal',
  attrs row(type varchar, end_ts timestamp(6) with time zone, avg_hr integer, max_hr integer, kcal integer, distance_m integer) COMMENT 'classification=health'
) WITH (partitioning = ARRAY['day(event_ts)']);

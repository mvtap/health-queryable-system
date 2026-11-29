-- GENERATED from contracts/health_events.odcs.yaml (version 1.4.0) by contracts/generate.py. Do not edit:
-- change the contract, run scripts/generate-from-contract.sh, commit both.
-- Curated layer: validated and cleaned by the contract's quality rules. value_raw is what arrived,
-- value_clean the corrected value, dq_flags the rules that fired. Partitioned by day of the event (local_ts is
-- event time plus the device's reported offset). Quarantine has the same columns: rows a `quarantine` rule
-- rejected, with the rules that fired; the raw layer keeps them too.

CREATE TABLE IF NOT EXISTS lakehouse.curated.heart_rate (
  schema_version varchar,
  event_id varchar,
  user_id varchar,
  device_id varchar,
  metric varchar,
  event_ts timestamp(6) with time zone,
  tz_offset_min integer,
  local_ts timestamp(6),
  value_raw integer,
  value_clean integer,
  unit varchar,
  quality varchar,
  ingest_ts timestamp(6) with time zone,
  dq_flags array(varchar)
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.curated.steps (
  schema_version varchar,
  event_id varchar,
  user_id varchar,
  device_id varchar,
  metric varchar,
  event_ts timestamp(6) with time zone,
  tz_offset_min integer,
  local_ts timestamp(6),
  value_raw integer,
  value_clean integer,
  unit varchar,
  quality varchar,
  ingest_ts timestamp(6) with time zone,
  dq_flags array(varchar),
  attrs row(interval_s integer)
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.curated.sleep_stage (
  schema_version varchar,
  event_id varchar,
  user_id varchar,
  device_id varchar,
  metric varchar,
  event_ts timestamp(6) with time zone,
  tz_offset_min integer,
  local_ts timestamp(6),
  value_raw integer,
  value_clean integer,
  unit varchar,
  quality varchar,
  ingest_ts timestamp(6) with time zone,
  dq_flags array(varchar),
  attrs row(stage varchar, end_ts timestamp(6) with time zone, session_id varchar)
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.curated.workout (
  schema_version varchar,
  event_id varchar,
  user_id varchar,
  device_id varchar,
  metric varchar,
  event_ts timestamp(6) with time zone,
  tz_offset_min integer,
  local_ts timestamp(6),
  value_raw integer,
  value_clean integer,
  unit varchar,
  quality varchar,
  ingest_ts timestamp(6) with time zone,
  dq_flags array(varchar),
  attrs row(type varchar, end_ts timestamp(6) with time zone, avg_hr integer, max_hr integer, kcal integer, distance_m integer)
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.quarantine.heart_rate (
  schema_version varchar,
  event_id varchar,
  user_id varchar,
  device_id varchar,
  metric varchar,
  event_ts timestamp(6) with time zone,
  tz_offset_min integer,
  local_ts timestamp(6),
  value_raw integer,
  value_clean integer,
  unit varchar,
  quality varchar,
  ingest_ts timestamp(6) with time zone,
  dq_flags array(varchar)
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.quarantine.steps (
  schema_version varchar,
  event_id varchar,
  user_id varchar,
  device_id varchar,
  metric varchar,
  event_ts timestamp(6) with time zone,
  tz_offset_min integer,
  local_ts timestamp(6),
  value_raw integer,
  value_clean integer,
  unit varchar,
  quality varchar,
  ingest_ts timestamp(6) with time zone,
  dq_flags array(varchar),
  attrs row(interval_s integer)
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.quarantine.sleep_stage (
  schema_version varchar,
  event_id varchar,
  user_id varchar,
  device_id varchar,
  metric varchar,
  event_ts timestamp(6) with time zone,
  tz_offset_min integer,
  local_ts timestamp(6),
  value_raw integer,
  value_clean integer,
  unit varchar,
  quality varchar,
  ingest_ts timestamp(6) with time zone,
  dq_flags array(varchar),
  attrs row(stage varchar, end_ts timestamp(6) with time zone, session_id varchar)
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.quarantine.workout (
  schema_version varchar,
  event_id varchar,
  user_id varchar,
  device_id varchar,
  metric varchar,
  event_ts timestamp(6) with time zone,
  tz_offset_min integer,
  local_ts timestamp(6),
  value_raw integer,
  value_clean integer,
  unit varchar,
  quality varchar,
  ingest_ts timestamp(6) with time zone,
  dq_flags array(varchar),
  attrs row(type varchar, end_ts timestamp(6) with time zone, avg_hr integer, max_hr integer, kcal integer, distance_m integer)
) WITH (partitioning = ARRAY['day(event_ts)']);

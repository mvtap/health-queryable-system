-- GENERATED from contracts/health_events.odcs.yaml (version 1.4.0) by contracts/generate.py. Do not edit:
-- change the contract, run scripts/generate-from-contract.sh, commit both.
-- Raw layer: one table per metric, as received. Partitioned by day of ARRIVAL (ingest_ts): raw is
-- append-only, so a late event lands in today's partition and past partitions never change again.

CREATE TABLE IF NOT EXISTS lakehouse.raw.heart_rate (
  schema_version varchar,
  event_id varchar,
  user_id varchar,
  device_id varchar,
  metric varchar,
  event_ts timestamp(6) with time zone,
  tz_offset_min integer,
  value integer,
  unit varchar,
  quality varchar,
  ingest_ts timestamp(6) with time zone
) WITH (partitioning = ARRAY['day(ingest_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.raw.steps (
  schema_version varchar,
  event_id varchar,
  user_id varchar,
  device_id varchar,
  metric varchar,
  event_ts timestamp(6) with time zone,
  tz_offset_min integer,
  value integer,
  unit varchar,
  quality varchar,
  ingest_ts timestamp(6) with time zone,
  attrs row(interval_s integer)
) WITH (partitioning = ARRAY['day(ingest_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.raw.sleep_stage (
  schema_version varchar,
  event_id varchar,
  user_id varchar,
  device_id varchar,
  metric varchar,
  event_ts timestamp(6) with time zone,
  tz_offset_min integer,
  value integer,
  unit varchar,
  quality varchar,
  ingest_ts timestamp(6) with time zone,
  attrs row(stage varchar, end_ts timestamp(6) with time zone, session_id varchar)
) WITH (partitioning = ARRAY['day(ingest_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.raw.workout (
  schema_version varchar,
  event_id varchar,
  user_id varchar,
  device_id varchar,
  metric varchar,
  event_ts timestamp(6) with time zone,
  tz_offset_min integer,
  value integer,
  unit varchar,
  quality varchar,
  ingest_ts timestamp(6) with time zone,
  attrs row(type varchar, end_ts timestamp(6) with time zone, avg_hr integer, max_hr integer, kcal integer, distance_m integer)
) WITH (partitioning = ARRAY['day(ingest_ts)']);

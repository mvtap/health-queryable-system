-- Raw layer: one table per metric, typed from the data contract (contracts/health_events.odcs.yaml).
-- The Kafka Connect sink does not create tables, so they are declared here. Hand-written for now; generating
-- this file from the contract is roadmap. Safe to run again.
-- Partitioned by day of event time and by user bucket would be the production layout; one day-partition is enough here.
CREATE TABLE IF NOT EXISTS lakehouse.raw.heart_rate (
  schema_version varchar, event_id varchar, user_id varchar, device_id varchar, metric varchar,
  event_ts timestamp(6) with time zone, tz_offset_min integer, value integer, unit varchar, quality varchar,
  ingest_ts timestamp(6) with time zone
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.raw.steps (
  schema_version varchar, event_id varchar, user_id varchar, device_id varchar, metric varchar,
  event_ts timestamp(6) with time zone, tz_offset_min integer, value integer, unit varchar, quality varchar,
  ingest_ts timestamp(6) with time zone,
  attrs row(interval_s integer)
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.raw.sleep_stage (
  schema_version varchar, event_id varchar, user_id varchar, device_id varchar, metric varchar,
  event_ts timestamp(6) with time zone, tz_offset_min integer, value integer, unit varchar, quality varchar,
  ingest_ts timestamp(6) with time zone,
  attrs row(stage varchar, end_ts timestamp(6) with time zone, session_id varchar)
) WITH (partitioning = ARRAY['day(event_ts)']);

CREATE TABLE IF NOT EXISTS lakehouse.raw.workout (
  schema_version varchar, event_id varchar, user_id varchar, device_id varchar, metric varchar,
  event_ts timestamp(6) with time zone, tz_offset_min integer, value integer, unit varchar, quality varchar,
  ingest_ts timestamp(6) with time zone,
  attrs row(type varchar, end_ts timestamp(6) with time zone, avg_hr integer, max_hr integer, kcal integer, distance_m integer)
) WITH (partitioning = ARRAY['day(event_ts)']);

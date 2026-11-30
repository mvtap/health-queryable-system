-- GENERATED from contracts/health_events.odcs.yaml (version 1.4.0) by contracts/generate.py. Do not edit:
-- change the contract, run scripts/generate-from-contract.sh, commit both.
-- Flink job: Kafka topic -> curated Iceberg tables. Per metric: keep the first copy of each event_id, apply the
-- contract's cleaning rules, add the flags. Rows a `quarantine` rule rejects go to the quarantine tables instead.
-- ${...} are filled in from the environment by submit.sh.
SET 'table.local-time-zone' = 'UTC';
SET 'pipeline.name' = 'curate-health-events';
-- Iceberg commits on each checkpoint, so this is the micro-batch interval of the curated layer (5-minute limit).
SET 'execution.checkpointing.interval' = '${CURATE_COMMIT_INTERVAL}';
SET 'table.exec.state.ttl' = '7 d';
SET 'parallelism.default' = '2';

CREATE CATALOG lakehouse WITH (
  'type' = 'iceberg', 'catalog-type' = 'rest', 'uri' = 'http://polaris:8181/api/catalog',
  'warehouse' = '${POLARIS_CATALOG}', 'credential' = '${POLARIS_CLIENT_ID}:${POLARIS_CLIENT_SECRET}',
  'scope' = 'PRINCIPAL_ROLE:ALL', 'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint' = 'http://seaweedfs:8333', 's3.path-style-access' = 'true',
  's3.access-key-id' = '${S3_ACCESS_KEY}', 's3.secret-access-key' = '${S3_SECRET_KEY}', 'client.region' = 'us-east-1'
);

CREATE TEMPORARY TABLE events (
  `schema_version` STRING, `event_id` STRING, `user_id` STRING, `device_id` STRING, `metric` STRING, `event_ts` TIMESTAMP_LTZ(3), `tz_offset_min` INT, `value` INT, `unit` STRING, `quality` STRING, `ingest_ts` TIMESTAMP_LTZ(3),
  attrs ROW<`interval_s` INT, `stage` STRING, `end_ts` TIMESTAMP_LTZ(3), `session_id` STRING, `type` STRING, `avg_hr` INT, `max_hr` INT, `kcal` INT, `distance_m` INT>, proc AS PROCTIME()
) WITH (
  'connector' = 'kafka', 'topic' = '${KAFKA_TOPIC}', 'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-curate', 'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
  'format' = 'json', 'json.timestamp-format.standard' = 'ISO-8601', 'json.ignore-parse-errors' = 'true'
);

CREATE TEMPORARY VIEW heart_rate_first AS
SELECT `schema_version`, `event_id`, `user_id`, `device_id`, `metric`, `event_ts`, `tz_offset_min`, `value`, `unit`, `quality`, `ingest_ts`
FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc ASC) AS rn FROM events WHERE metric = 'heart_rate')
WHERE rn = 1;

CREATE TEMPORARY VIEW steps_first AS
SELECT `schema_version`, `event_id`, `user_id`, `device_id`, `metric`, `event_ts`, `tz_offset_min`, `value`, `unit`, `quality`, `ingest_ts`, attrs
FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc ASC) AS rn FROM events WHERE metric = 'steps')
WHERE rn = 1;

CREATE TEMPORARY VIEW sleep_stage_first AS
SELECT `schema_version`, `event_id`, `user_id`, `device_id`, `metric`, `event_ts`, `tz_offset_min`, `value`, `unit`, `quality`, `ingest_ts`, attrs
FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc ASC) AS rn FROM events WHERE metric = 'sleep_stage')
WHERE rn = 1;

CREATE TEMPORARY VIEW workout_first AS
SELECT `schema_version`, `event_id`, `user_id`, `device_id`, `metric`, `event_ts`, `tz_offset_min`, `value`, `unit`, `quality`, `ingest_ts`, attrs
FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc ASC) AS rn FROM events WHERE metric = 'workout')
WHERE rn = 1;

EXECUTE STATEMENT SET
BEGIN
INSERT INTO lakehouse.curated.heart_rate
SELECT
  schema_version,
  event_id,
  user_id,
  device_id,
  metric,
  CAST(event_ts AS TIMESTAMP_LTZ(6)),
  tz_offset_min,
  TIMESTAMPADD(MINUTE, tz_offset_min, CAST(event_ts AS TIMESTAMP(6))),
  `value`,
  `value`,
  unit,
  quality,
  CAST(ingest_ts AS TIMESTAMP_LTZ(6)),
  ARRAY_REMOVE(ARRAY[IF(`value` < 30 OR `value` > 220, 'out_of_range', CAST(NULL AS STRING)), IF(TIMESTAMPDIFF(SECOND, event_ts, ingest_ts) > 3600, 'late', CAST(NULL AS STRING)), IF(quality = 'suspect', 'device_suspect', CAST(NULL AS STRING))], CAST(NULL AS STRING)),
  '1.4.0',
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP_LTZ(6))
FROM heart_rate_first
WHERE NOT COALESCE((`value` < 30 OR `value` > 220) OR (quality = 'suspect'), FALSE);

INSERT INTO lakehouse.quarantine.heart_rate
SELECT
  schema_version,
  event_id,
  user_id,
  device_id,
  metric,
  CAST(event_ts AS TIMESTAMP_LTZ(6)),
  tz_offset_min,
  TIMESTAMPADD(MINUTE, tz_offset_min, CAST(event_ts AS TIMESTAMP(6))),
  `value`,
  CAST(NULL AS INT),
  unit,
  quality,
  CAST(ingest_ts AS TIMESTAMP_LTZ(6)),
  ARRAY_REMOVE(ARRAY[IF(`value` < 30 OR `value` > 220, 'out_of_range', CAST(NULL AS STRING)), IF(TIMESTAMPDIFF(SECOND, event_ts, ingest_ts) > 3600, 'late', CAST(NULL AS STRING)), IF(quality = 'suspect', 'device_suspect', CAST(NULL AS STRING))], CAST(NULL AS STRING)),
  '1.4.0',
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP_LTZ(6))
FROM heart_rate_first
WHERE COALESCE((`value` < 30 OR `value` > 220) OR (quality = 'suspect'), FALSE);

INSERT INTO lakehouse.curated.steps
SELECT
  schema_version,
  event_id,
  user_id,
  device_id,
  metric,
  CAST(event_ts AS TIMESTAMP_LTZ(6)),
  tz_offset_min,
  TIMESTAMPADD(MINUTE, tz_offset_min, CAST(event_ts AS TIMESTAMP(6))),
  `value`,
  `value`,
  unit,
  quality,
  CAST(ingest_ts AS TIMESTAMP_LTZ(6)),
  ARRAY_REMOVE(ARRAY[IF(TIMESTAMPDIFF(SECOND, event_ts, ingest_ts) > 3600, 'late', CAST(NULL AS STRING)), IF(quality = 'suspect', 'device_suspect', CAST(NULL AS STRING))], CAST(NULL AS STRING)),
  '1.4.0',
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP_LTZ(6)),
  CAST(ROW(attrs.`interval_s`) AS ROW<`interval_s` INT>)
FROM steps_first
WHERE NOT COALESCE((quality = 'suspect'), FALSE);

INSERT INTO lakehouse.quarantine.steps
SELECT
  schema_version,
  event_id,
  user_id,
  device_id,
  metric,
  CAST(event_ts AS TIMESTAMP_LTZ(6)),
  tz_offset_min,
  TIMESTAMPADD(MINUTE, tz_offset_min, CAST(event_ts AS TIMESTAMP(6))),
  `value`,
  CAST(NULL AS INT),
  unit,
  quality,
  CAST(ingest_ts AS TIMESTAMP_LTZ(6)),
  ARRAY_REMOVE(ARRAY[IF(TIMESTAMPDIFF(SECOND, event_ts, ingest_ts) > 3600, 'late', CAST(NULL AS STRING)), IF(quality = 'suspect', 'device_suspect', CAST(NULL AS STRING))], CAST(NULL AS STRING)),
  '1.4.0',
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP_LTZ(6)),
  CAST(ROW(attrs.`interval_s`) AS ROW<`interval_s` INT>)
FROM steps_first
WHERE COALESCE((quality = 'suspect'), FALSE);

INSERT INTO lakehouse.curated.sleep_stage
SELECT
  schema_version,
  event_id,
  user_id,
  device_id,
  metric,
  CAST(event_ts AS TIMESTAMP_LTZ(6)),
  tz_offset_min,
  TIMESTAMPADD(MINUTE, tz_offset_min, CAST(event_ts AS TIMESTAMP(6))),
  `value`,
  CASE WHEN attrs.end_ts > event_ts AND `value` <> TIMESTAMPDIFF(SECOND, event_ts, attrs.end_ts) THEN TIMESTAMPDIFF(SECOND, event_ts, attrs.end_ts) ELSE `value` END,
  unit,
  quality,
  CAST(ingest_ts AS TIMESTAMP_LTZ(6)),
  ARRAY_REMOVE(ARRAY[IF(TIMESTAMPDIFF(SECOND, event_ts, ingest_ts) > 3600, 'late', CAST(NULL AS STRING)), IF(quality = 'suspect', 'device_suspect', CAST(NULL AS STRING)), IF(attrs.end_ts <= event_ts, 'bad_interval', CAST(NULL AS STRING)), IF(attrs.end_ts > event_ts AND `value` <> TIMESTAMPDIFF(SECOND, event_ts, attrs.end_ts), 'duration_corrected', CAST(NULL AS STRING))], CAST(NULL AS STRING)),
  '1.4.0',
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP_LTZ(6)),
  CAST(ROW(attrs.`stage`, CAST(attrs.`end_ts` AS TIMESTAMP_LTZ(6)), attrs.`session_id`) AS ROW<`stage` STRING, `end_ts` TIMESTAMP_LTZ(6), `session_id` STRING>)
FROM sleep_stage_first
WHERE NOT COALESCE((quality = 'suspect') OR (attrs.end_ts <= event_ts), FALSE);

INSERT INTO lakehouse.quarantine.sleep_stage
SELECT
  schema_version,
  event_id,
  user_id,
  device_id,
  metric,
  CAST(event_ts AS TIMESTAMP_LTZ(6)),
  tz_offset_min,
  TIMESTAMPADD(MINUTE, tz_offset_min, CAST(event_ts AS TIMESTAMP(6))),
  `value`,
  CAST(NULL AS INT),
  unit,
  quality,
  CAST(ingest_ts AS TIMESTAMP_LTZ(6)),
  ARRAY_REMOVE(ARRAY[IF(TIMESTAMPDIFF(SECOND, event_ts, ingest_ts) > 3600, 'late', CAST(NULL AS STRING)), IF(quality = 'suspect', 'device_suspect', CAST(NULL AS STRING)), IF(attrs.end_ts <= event_ts, 'bad_interval', CAST(NULL AS STRING))], CAST(NULL AS STRING)),
  '1.4.0',
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP_LTZ(6)),
  CAST(ROW(attrs.`stage`, CAST(attrs.`end_ts` AS TIMESTAMP_LTZ(6)), attrs.`session_id`) AS ROW<`stage` STRING, `end_ts` TIMESTAMP_LTZ(6), `session_id` STRING>)
FROM sleep_stage_first
WHERE COALESCE((quality = 'suspect') OR (attrs.end_ts <= event_ts), FALSE);

INSERT INTO lakehouse.curated.workout
SELECT
  schema_version,
  event_id,
  user_id,
  device_id,
  metric,
  CAST(event_ts AS TIMESTAMP_LTZ(6)),
  tz_offset_min,
  TIMESTAMPADD(MINUTE, tz_offset_min, CAST(event_ts AS TIMESTAMP(6))),
  `value`,
  CASE WHEN attrs.end_ts > event_ts AND `value` <> TIMESTAMPDIFF(SECOND, event_ts, attrs.end_ts) THEN TIMESTAMPDIFF(SECOND, event_ts, attrs.end_ts) ELSE `value` END,
  unit,
  quality,
  CAST(ingest_ts AS TIMESTAMP_LTZ(6)),
  ARRAY_REMOVE(ARRAY[IF(TIMESTAMPDIFF(SECOND, event_ts, ingest_ts) > 3600, 'late', CAST(NULL AS STRING)), IF(quality = 'suspect', 'device_suspect', CAST(NULL AS STRING)), IF(attrs.end_ts <= event_ts, 'bad_interval', CAST(NULL AS STRING)), IF(attrs.end_ts > event_ts AND `value` <> TIMESTAMPDIFF(SECOND, event_ts, attrs.end_ts), 'duration_corrected', CAST(NULL AS STRING)), IF(attrs.max_hr < attrs.avg_hr, 'hr_swapped', CAST(NULL AS STRING))], CAST(NULL AS STRING)),
  '1.4.0',
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP_LTZ(6)),
  CAST(ROW(attrs.`type`, CAST(attrs.`end_ts` AS TIMESTAMP_LTZ(6)), CASE WHEN attrs.max_hr < attrs.avg_hr THEN attrs.max_hr ELSE attrs.`avg_hr` END, CASE WHEN attrs.max_hr < attrs.avg_hr THEN attrs.avg_hr ELSE attrs.`max_hr` END, attrs.`kcal`, attrs.`distance_m`) AS ROW<`type` STRING, `end_ts` TIMESTAMP_LTZ(6), `avg_hr` INT, `max_hr` INT, `kcal` INT, `distance_m` INT>)
FROM workout_first
WHERE NOT COALESCE((quality = 'suspect') OR (attrs.end_ts <= event_ts), FALSE);

INSERT INTO lakehouse.quarantine.workout
SELECT
  schema_version,
  event_id,
  user_id,
  device_id,
  metric,
  CAST(event_ts AS TIMESTAMP_LTZ(6)),
  tz_offset_min,
  TIMESTAMPADD(MINUTE, tz_offset_min, CAST(event_ts AS TIMESTAMP(6))),
  `value`,
  CAST(NULL AS INT),
  unit,
  quality,
  CAST(ingest_ts AS TIMESTAMP_LTZ(6)),
  ARRAY_REMOVE(ARRAY[IF(TIMESTAMPDIFF(SECOND, event_ts, ingest_ts) > 3600, 'late', CAST(NULL AS STRING)), IF(quality = 'suspect', 'device_suspect', CAST(NULL AS STRING)), IF(attrs.end_ts <= event_ts, 'bad_interval', CAST(NULL AS STRING))], CAST(NULL AS STRING)),
  '1.4.0',
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP_LTZ(6)),
  CAST(ROW(attrs.`type`, CAST(attrs.`end_ts` AS TIMESTAMP_LTZ(6)), attrs.`avg_hr`, attrs.`max_hr`, attrs.`kcal`, attrs.`distance_m`) AS ROW<`type` STRING, `end_ts` TIMESTAMP_LTZ(6), `avg_hr` INT, `max_hr` INT, `kcal` INT, `distance_m` INT>)
FROM workout_first
WHERE COALESCE((quality = 'suspect') OR (attrs.end_ts <= event_ts), FALSE);
END;

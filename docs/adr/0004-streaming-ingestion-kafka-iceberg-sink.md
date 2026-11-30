# ADR 0004: Kafka and the Iceberg sink connector for streaming ingestion

- **Status:** accepted
- **Date:** 2026-11-28
- **Deciders:** project owner, with input from the data-architect, senior-data-engineer, devops and devil's-advocate roles

## Context

Events must reach the raw Iceberg tables by **streaming ingestion**, with commits at most 5 minutes apart (`CONSTRAINTS.md`). Two things are chosen here: the **broker** that carries the events, and the **writer** that turns the stream into Iceberg commits. The raw layer is "as received": one typed table per metric, duplicates and out-of-range values included, with no per-message validation (the generator always sends schema-valid messages; a dead-letter queue is roadmap, FR-C3). Cleaning belongs to the curated layer.

Other constraints: open-source licence, actively maintained, scalable, `docker compose up` on a clean machine.

## Decision

1. **Broker: Apache Kafka 4.1.0**, KRaft mode (no ZooKeeper), one node. One topic, `health-events`, three partitions, keyed by `user_id` so one user's events keep their order.
2. **Writer: Kafka Connect with the Apache Iceberg sink connector (1.12.0)**, one worker and two tasks. It reads the topic and routes each event by its `metric` field to `raw.heart_rate`, `raw.steps`, `raw.sleep_stage` or `raw.workout`, committing every 60 seconds (configurable; the ceiling is 5 minutes).
3. **The raw tables are created before the sink starts**, with typed columns from the data contract, through Trino (`components/schema/raw-tables.sql`, generated from the contract, ADR 0005). The sink does not create tables.
4. **Raw tables are partitioned by `day(ingest_ts)`**, the day of arrival, not of event time. Raw is append-only, so a late event lands in today's partition and the partitions of past days never change again. A downstream job can process a closed day without a later write changing it, and compaction can rewrite a closed day without racing the sink.
5. The same topic can later feed a stream processor (Kafka Streams or Flink) for the curated layer without touching the raw path.

Tested end to end in `components/ingest/test.sh`: events from the generator go through Kafka and the sink into the four tables, the counts match what was sent per metric (duplicates included), each table holds only its metric, and nested `attrs` arrive typed.

## Options considered

### Broker

| Option | For | Against |
|---|---|---|
| **Apache Kafka** (Apache-2.0, active) | The reference for event streaming; KRaft removes ZooKeeper; Connect and Streams in the same project; the Iceberg sink targets it directly | Heavier than a small queue; partitions and retention to understand |
| Apache Pulsar (Apache-2.0, active) | Multi-tenant, tiered storage, Pulsar IO connectors | More components (broker, BookKeeper, metadata store); no maintained Iceberg sink of the same standing as Kafka's |
| NATS JetStream (Apache-2.0, active) | Very light, single binary | No Iceberg sink in the ecosystem we would reuse; we would write the writer ourselves |
| Redpanda | Kafka-compatible, single binary | Source-available (BSL), not OSI open source: fails the licence constraint |
| No broker (the generator writes micro-batches to Iceberg itself) | Fewest services | Not streaming ingestion, nothing for a stream processor to read, and the producer would own commit logic |

### Writer

| Option | For | Against |
|---|---|---|
| **Kafka Connect Iceberg sink** (Apache-2.0, part of Apache Iceberg) | Maintained by the Iceberg project; configuration, not code; routing by field; commit coordination built in (control topic); documented exactly-once semantics | No ready-made package (see consequences); needs Connect plus typed tables created beforehand |
| Apache Flink Iceberg sink (Apache-2.0, active) | Strong exactly-once, also does the cleaning | Heavy runtime to operate; we want Flink only if the curated layer needs it |
| Spark Structured Streaming (Apache-2.0, active) | Mature Iceberg support | Heavy for a small stream; slow start |
| Own consumer with PyIceberg (Apache-2.0, release 0.12.0 on 1 Sep 2026) | Small, Python like the rest of the repo, full control | We own batching, retries, and exactly-once; more code to test. **This is the fallback** if the sink had failed |
| Own consumer inserting through Trino | Reuses the engine | One commit per insert makes thousands of tiny files; Trino is the reader, not the ingestion path |

## Why this

1. **Standard parts over home-grown code.** The sink is the Iceberg project's own and does the hard part (grouping records, one commit per table per interval) that a custom consumer would have to rebuild and test.
2. **Kafka fits the whole plan.** The same topic serves the raw sink now and a stream processor later; keying by `user_id` keeps per-user order; the broker is the buffer if the writer is down.
3. **The choice that fails first is cheap to undo.** Raw tables, topic and catalog do not depend on the writer: replacing the sink by a PyIceberg consumer changes one component.

## Consequences

Found while building and testing:

- **No ready-made connector package.** Apache publishes only thin jars on Maven Central, and the Tabular package (last release June 2024) is no longer downloadable. The image is therefore built from the signed Apache release tarball (checksum verified, Gradle, JDK 21): about 2.5 minutes on first build and a 636 MB image. Cached afterwards. The root `docker compose up` pays this once on a clean machine.
- **Control-channel timing.** The sink advances its control consumer once per poll loop of the Connect task. Connect's idle poll lasts up to `offset.flush.interval.ms` (60 s by default), longer than the 45 s consumer session, so the broker evicted the control consumer and nothing was ever committed (commits "to 0 tables", no error). Setting `offset.flush.interval.ms=2000` fixes it. This is a trap for anyone who copies a default Connect worker configuration.
- **Catalog endpoint wins over the client's.** Polaris hands the `endpoint` of its storage configuration to every client, and the sink's S3 client obeys it over its own setting. With a host-style address (`localhost:8333`) the sink failed to reach the store. Both endpoints in the catalog are now the in-network address, since every client runs inside the compose network (ADR 0001).
- **Concurrent commits can kill the sink.** Once a second writer exists (the Flink job, ADR 0005), Polaris's serializable Postgres transactions sometimes fail with a serialization error. Polaris retries those only if told to (default: one attempt), and otherwise the client gets a 500, which the sink treats as an unknown commit state and the task stops for good: on a first run two of the four raw tables stayed empty for ten minutes. Polaris now retries (10 attempts, `POLARIS_PERSISTENCE_RELATIONAL_JDBC_MAX_RETRIES`), and the setup container restarts a failed sink task (it resumes from the committed offsets).
- **Tables are created up front.** The sink needs them to exist. The DDL is generated from the data contract (`contracts/generate.py`, ADR 0005), so the columns cannot drift from it.
- **Raw is read by arrival day.** Queries on raw by event time do not prune partitions. That is accepted: users query the curated layer, which is partitioned by event time. `ingest_ts` is set by the producer (simulated by the generator); a real deployment would stamp it at the ingestion gateway.
- **Small files.** One commit per interval makes small files per partition. Compaction (a scheduled job) is roadmap.
- **Commits are visible after at most one interval** (60 s here), inside the 5-minute limit. Data newer than the last commit is not queryable yet.
- **Exactly-once** is documented by the connector; we tested the happy path only, not crashes in the middle of a commit.
- **Footprint:** Kafka and Connect add two JVM services plus the build; the heaviest part of the stack so far.
- **Replay.** A `replay` service (Python and the Confluent Kafka client, Apache-2.0) runs the generator and produces each event keyed by `user_id`, once per data volume (a marker in a volume), after the topic and the sink exist. It is a one-shot backfill, not a live stream. Measured on a fresh stack with the defaults (about 91,000 events): all events in the raw tables about two minutes after `docker compose up`, with the whole stack (curated layer included, ADR 0005) using roughly 5.6 GB of memory.
- PLAINTEXT, no authentication, one broker, replication factor 1: demo settings, marked with `ponytail:` comments in the compose files.

## Dissent

The devil's-advocate role argues that **this is a lot of machinery for a few hundred MB of synthetic data**: a script writing micro-batches with PyIceberg would be one container and no broker, no Connect, no 636 MB image, no build step. It is right about the cost. We accept it because ingestion by streaming is a stated requirement, because the topic is also what a stream processor will read for the curated layer, and because the machinery is configuration over standard parts, not code we maintain.

## What would change this decision

- Connect with the sink does not boot reliably on a clean machine, or the first build time is unacceptable for the evaluator: switch the writer to a PyIceberg consumer (same topic, same tables).
- The memory of Kafka, Connect, Trino and Polaris together is too much for a modest machine: measure it, then drop Connect for the PyIceberg consumer (one small process instead of a JVM).
- The curated layer needs stateful stream processing (deduplication across micro-batches, late data): add Flink or Kafka Streams on the same topic, keeping the sink for raw.

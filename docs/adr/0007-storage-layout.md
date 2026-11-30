# ADR 0007: Storage layout: Iceberg tables, one namespace per layer, one table per metric, partitioned by day

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** project owner, with input from the data-architect, senior-data-engineer, governance and devil's-advocate roles

## Context

Events are stored in three layers (raw as received, curated as cleaned, quarantine for rejected rows; ADR 0004 and 0005), read through Trino (ADR 0002) and a query endpoint whose main questions filter by user, metric and time range (ADR 0003). Several writers (the Kafka sink, the Flink job) commit concurrently through one catalog (ADR 0001). The decisions to make are the table format, how the data is split into tables, how each table is partitioned, and where the files live.

## Decision

1. **Apache Iceberg tables.** The file format inside them is the engines' default; we do not set it.
2. **One bucket, `warehouse`, on SeaweedFS, and one Iceberg namespace per layer** in one Polaris catalog (`lakehouse`): `raw`, `curated`, `quarantine`. The namespaces are created by the catalog setup step; the tables are created by their writers.
3. **One table per metric** in each layer (`heart_rate`, `steps`, `sleep_stage`, `workout`; quarantine has a table for each metric that has a quarantining rule), with typed columns generated from the data contract by `contracts/generate.py`. The metric-specific fields are a typed `attrs` row per table, not a JSON string.
4. **Partitioning by day, in UTC.**
   - Raw: `day(ingest_ts)`, the day of arrival. Raw is append-only, so a late event lands in today's partition and closed days never change (ADR 0004).
   - Curated and quarantine: `day(event_ts)`, the day of the measurement. These layers are what users query, by time range. The user's local day is not a partition: it is `local_ts` (event time plus the device's offset), a column.
5. **Classification is stored in the table.** Every column of every generated table carries its contract classification as a column comment (`classification=health`, and so on); the test checks it for the raw and curated definitions.
6. **Commits every 60 seconds** from the sink and from the Flink job, so each partition collects small files. There is no compaction and no snapshot expiry yet (roadmap).
7. **No credential vending.** SeaweedFS has no STS, so engines use the S3 keys directly (ADR 0001). One bucket per layer, with per-role credentials, is on the roadmap.

## Options considered

Table format:

| Option | For | Against |
|---|---|---|
| **Apache Iceberg** (Apache-2.0, release 1.12.0, 30 Sep 2026) | Open REST catalog API that Polaris implements (ADR 0001); the Kafka Connect sink and Flink both write it, and Trino reads and writes it, all exercised by the component tests; hidden partitioning; column-level metadata | Metadata and small-file upkeep (compaction, snapshot expiry) are ours to schedule |
| Delta Lake (Apache-2.0, v4.4.1, 5 Oct 2026) | Mature; strong in Spark | The catalog, the sink and the Flink job in this stack were chosen around Iceberg; not tested here with Trino through Polaris |
| Apache Hudi (Apache-2.0, release-1.2.1, 24 Sep 2026) | Upserts and incremental pulls | We append and de-duplicate in the stream; not tested here |
| Plain Parquet files in object storage | Nothing to run | No transactions: a reader can see a half-written commit; no schema evolution; concurrent writers need our own protocol |

Partitioning:

| Option | For | Against |
|---|---|---|
| **By day, event time for curated and quarantine, arrival time for raw** | Time-range questions prune partitions; raw closed days are immutable; one rule per layer | A user's local day crosses two UTC days, so a local-day query reads two partitions and filters on `local_ts`; raw queries by event time do not prune |
| By day, event time everywhere | One rule | A late event writes into an old partition of raw, so closed days change |
| By user bucket (hash of `user_id`) | Prunes per-user questions | Few users in the default set (20), so tiny files per bucket; time ranges, the most common filter, do not prune |
| Day and user bucket | Prunes both | Many more partitions and files for the data volume we have |
| None | Simplest | Every query reads every file; compaction cannot be scoped to closed days |

Layout:

| Option | For | Against |
|---|---|---|
| **One bucket, one namespace per layer** | One catalog location, one set of keys; boots with `docker compose up` | No storage-level isolation between layers (a leaked key reaches all of them) |
| One bucket per layer | Blast radius and per-layer access, retention and encryption | More credentials and policies; one catalog location per layer; roadmap |
| One table for all metrics | One table to query | `attrs` becomes the union of every metric's fields, mostly null; units and constraints differ per metric; classification and rules differ per metric |

## Why this

1. **Iceberg is the format every component already speaks.** The catalog, the sink, the stream job and the query engine meet at its REST API and table format.
2. **Each layer has one reason for its partition column.** Raw is partitioned by arrival so its past never changes; curated and quarantine by event time because that is what is asked.
3. **One table per metric keeps types honest.** Each table has the columns its metric has, with the contract's types and classification, generated from one source.
4. **Namespaces give the layers a boundary now** (names, grants in the catalog later) while the buckets stay one, which keeps the stack simple to boot.

## Consequences

- **Small files.** A commit every 60 seconds per writer creates many small files per day partition. Query cost grows with file count until compaction exists.
- **Snapshots accumulate.** Without expiry, metadata and old files are kept (a dropped table is purged, ADR 0001).
- **Access control is at the catalog and query layers**, not the storage layer, because of the shared bucket and static keys.
- **Local-day questions** need `local_ts`; the endpoint takes a time zone for this (ADR 0003).
- **Schema changes** go through the contract, then regeneration, then a table migration; `CREATE TABLE IF NOT EXISTS` does not alter an existing table.
- The partition choice has not been measured for pruning on this data set. We did not compare query times of the options.

## Dissent

The devil's-advocate role argues that **partitioning by day is cargo cult at this size**: with about 91,000 events in 14 days, a table is a handful of small files, and a partition per day only multiplies them (each 60-second commit writes to the day's partition, and curated has a separate commit per table). An unpartitioned table, or plain Parquet, would be faster to query and simpler. It is right that nothing here proves pruning helps, and that the file count is the weak point. We keep the layout because the design target is time-range queries over growing data, because day partitions are what lets compaction rewrite closed days without racing writers, and because changing the partition spec later is more expensive than starting with it. The cost is accepted until compaction exists.

## What would change this decision

- Query plans on a larger data set show that day partitions do not prune, or that the file count dominates latency: partition by month or leave the table unpartitioned, and compact.
- Local-day questions become the main query: add the user's local date as a partition column (`local_ts` day) in curated.
- A reason to isolate layers at the storage level (a second team, a retention rule per layer, an audit finding): move to one bucket per layer with per-role keys, and one catalog location per layer.
- The engines in use stop supporting Iceberg, or a catalog with STS appears: revisit credential vending first, the format second.

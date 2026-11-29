# ADR 0005: Curated layer built by a Flink job, with rules generated from the data contract

- **Status:** accepted
- **Date:** 2026-11-29
- **Deciders:** project owner, with input from the data-architect, senior-data-engineer, governance and devil's-advocate roles

## Context

The raw layer keeps events as received: duplicates, impossible values and late arrivals included. Users and the query endpoint need a layer where the data-quality rules of the data contract have been applied, without losing what arrived. The requirement (FR-Q3) is to keep the original value and a corrected value in separate columns, plus the list of rules that fired.

The contract already carries those rules with machine-readable metadata (`dqFlag`, `cleanAction`, `predicate`, `lateAfterSeconds`). The raw layer is partitioned by arrival day and fed by the Kafka sink (ADR 0004); the same topic can feed a second consumer.

## Decision

1. **A stream processor, Apache Flink 2.2 (SQL), reads the same Kafka topic** in its own consumer group and writes **physical Iceberg tables** in the `curated` namespace, one per metric, partitioned by `day(event_ts)`. The raw path does not depend on it: if Flink is down, raw keeps landing and Flink catches up from its committed offsets.
2. **Per event:** keep the first copy of each `event_id` (state kept 7 days) and apply the contract's rules, deciding by one principle: **correct only what follows from the row itself; otherwise quarantine; never invent a measurement.** A duration that disagrees with the start and end times is recomputed from them; a workout whose peak heart rate is below its average had the two swapped, so they are swapped back. A row nothing can fix (an impossible value, a reading the device flagged, an end that is not after the start: nothing says which time is wrong) is written to a **quarantine table** instead, with the rules that fired; it also stays in raw, so nothing is lost. Every other row goes to curated with `value_raw` (as received), `value_clean` (the corrected value), `dq_flags` (the rules that fired) and `local_ts` (event time plus the device's reported offset). Late arrivals are flagged and kept.
3. **The rules are not written twice.** `contracts/generate.py` reads the contract and generates the raw and curated table definitions (Trino DDL) and the Flink job. The contract test fails if a generated file is out of date.
4. **Iceberg commits on each Flink checkpoint** (60 s by default, 5 minutes at most), the micro-batch interval of the curated layer.
5. The query endpoint reads the curated tables, and the quarantine ones only when asked (ADR 0003).

## Options considered

| Option | For | Against |
|---|---|---|
| **Flink SQL** (Apache-2.0, active) | Streaming end to end; state for de-duplication; exactly-once into Iceberg on checkpoint; declarative SQL that can be generated from the contract | Heavy (about 1.7 GB for JobManager and TaskManager); extra jars to assemble; some SQL limits (see consequences) |
| Kafka Streams (Apache-2.0) | Light, a library in our own service | Writes to Kafka topics, not Iceberg: needs a second sink hop or our own Iceberg writer; Java code instead of declarative rules |
| Trino scheduled job (SQL, materialised tables) | No new engine; simplest to run; can use the arrival-day partitions of raw | Batch, not streaming; needs a scheduler and a correct `MERGE` or rebuild |
| Trino views over raw | Nothing to run, always fresh | Computes de-duplication on every query; not a physical layer; no per-layer storage or access |
| Spark Structured Streaming | Mature Iceberg support | Heavier start-up and runtime than Flink for this job |

## Why quarantine, not only flags

In a first version every row stayed in curated, with a null `value_clean` or a flag. That left a layer called "validated" that every consumer had to filter (a `count(*)` or a coverage figure counted readings without a measurement), and only the endpoint knew how. Moving rejected rows to quarantine makes curated trustworthy on its own, keeps the rejected rows visible and countable (a small table of what was rejected and why) and keeps raw as the untouched record. Correcting is a separate, narrower case: it needs the right value to be derivable from the same row (a duration from its own start and end), so `value_raw` and `value_clean` differ exactly where a rule corrected something, which is what the requirement asks for (FR-Q3).

## What curated buys over raw (measured, 91,000 events, default data set)

The generator breaks the consistency rules on purpose, in schema-valid ways and at small rates (`--violations`); duplicates, late arrivals and impossible heart rates were already there.

| | Raw rows | Distinct events | Curated | Quarantine |
|---|---|---|---|---|
| Heart rate | 48,233 | 47,902 | 47,781 | 121 |
| Sleep segments | 8,100 | 8,052 | 8,029 | 23 |
| Steps | 34,814 | 34,589 | 34,589 | 0 |
| Workouts | 125 | 123 | 116 | 7 |

- **Quarantined:** 103 heart rates outside 30-220 bpm and 64 flagged by the device (the two overlap), 23 sleep segments and 7 workouts that end before they start.
- **Corrected, still in curated:** 81 sleep and 9 workout durations recomputed (`value_raw` is what the device said, `value_clean` what start and end imply), and 5 workouts with peak and average heart rate swapped back.
- **Curated has no broken row:** no end before a start, no peak below an average, heart rate within 30-220 (raw: 0 to 255, and 5 swapped workouts).
- Averages barely move (heart rate 79.19 raw, 79.05 curated): the value of the layer is that broken readings are gone or fixed, and counted.

## Why this

1. **It keeps the design streaming end to end** and uses the topic for what it was chosen for (ADR 0004): two independent consumers, raw as-received and curated as-cleaned.
2. **The contract drives the cleaning.** Because the job is declarative SQL, the rules written in the contract become the job without a human copying them. Changing a threshold is a contract change, a regeneration and a test.
3. **Raw and curated fail independently**, which limits the blast radius of a processing bug to the curated layer.

## Consequences

Found while building and testing (`components/flink/test.sh`: events through Kafka and Flink, checked in the curated tables):

- **Hadoop classes are needed** even with the REST catalog and S3 file access: the image adds the Hadoop client jars next to the Kafka connector and the Iceberg runtime (all pinned by checksum).
- **The SQL client must be told where the cluster is** (`-Drest.address`), and the checkpoint interval and state limits are set in the job (`SET`), not in the cluster configuration.
- **OVER windows end at the current row.** Flink cannot compare a reading with "the previous 5 readings" without including itself.
- **The spike rule was measured and not applied.** A version of `hr_spike` (median of the user's last readings, deviation over 40 bpm) flagged 1,707 of 47,902 heart-rate readings on the generator's data. About 1,590 were valid readings, 889 of them within two minutes of a workout: heart rate rises about 25 bpm every 30 s at a workout start while resting readings are minutes apart. It would have caught about 50 real artefacts (in range, +60 bpm). The rule stays in the contract as documentation, marked as not applied, and such artefacts remain unflagged in the curated layer. A time-aware, centred comparison is the way forward (roadmap).
- **Impossible values are caught:** on the same data, 103 readings outside 30-220 bpm are rejected, 57 of them not flagged by the device.
- **Text rules became predicates.** The duration check and the heart-rate order check were only text in the contract; as portable predicates (with `SECONDS_BETWEEN`, rendered per dialect) they are applied, and the generator now breaks them on purpose, so they have work to do.
- **More writers.** Quarantine tables add four more commit targets to the Flink job (eight in all), on top of the sink's four. The Polaris retries (ADR 0001) matter more.
- **State is in memory and checkpoints are local.** After a TaskManager restart the job resumes from the last committed Kafka offsets but forgets which event ids it has seen, so a re-send that arrives after a restart would not be de-duplicated. Durable checkpoints on S3 are the upgrade.
- **Self-healing submission.** A small container submits the job and checks every 30 s that one is running, submitting again if not (for instance after a JobManager restart).
- **Footprint.** Flink adds about 1.7 GB of memory; the whole stack is about 5.7 GB at rest with the default data set.
- Both consumers read the topic independently; the sink and the job commit on their own intervals, so raw and curated are not queryable at exactly the same moment.

## Dissent

The devil's-advocate role argues that **Flink is a heavy answer to "keep the first copy and quarantine an impossible value"**: a scheduled Trino statement over the raw layer would do the same with no new service, no jars, no workarounds and 1.7 GB less memory, and at this volume (about 91,000 events) batch is plenty. It is right about the volume. We accept the cost because the stream is a design goal of the project, because Flink gives de-duplication state and exactly-once commits that a batch rebuild would have to imitate, and because a declarative job is what the contract can generate.

## What would change this decision

- The stack does not boot on a modest machine because of Flink: generate Trino SQL from the same rules (the generator already separates the rules from the dialect) and run it as a scheduled job over the closed arrival-day partitions of raw.
- The duplicate state turns out to matter (re-sends across restarts): add S3 checkpoints, or de-duplicate with a `MERGE` into the curated table.

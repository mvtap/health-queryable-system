# AI-Queryable Health Data System

A small end-to-end data platform for **made-up** smartwatch data (heart rate, steps, sleep, workouts: no real people). It generates the data, moves it through a message queue into a data lake, cleans it with rules written once in a "data contract", and lets you query it over HTTP. `docker compose up` starts everything, loads data, and the endpoint answers. **It is a demonstration, not safe for real health data**: there is no authentication or access control (see [Known limits](#known-limits)).

It is a take-home for the assignment "AI-Queryable Health Data System": the core (generate, ingest, store, query, `docker compose up`, this README) plus its two optional parts, **Bonus 1** (an HTTP query endpoint) and **Bonus 2** (a natural-language layer on top of it).

**What is built:** a seeded event generator; streaming ingestion; three layers (raw, curated, quarantine) on Iceberg; Trino; a documented query endpoint (Bonus 1). **What is not:** the natural-language layer (Bonus 2) and enforced governance. See [Known limits](#known-limits) and [If I had two more weeks](#if-i-had-two-more-weeks).

**Where I went deep:** the data contract. The table definitions and the Flink job that cleans the data are *generated* from one contract file, so a data-quality rule is written once. See [Where I went deep](#where-i-went-deep-the-data-contract-drives-the-pipeline).

### Words used here

| Term | What it is |
|---|---|
| Kafka | a message queue: the generator puts events in, other programs read them out |
| Iceberg, lakehouse | a table format that lets files in object storage behave like database tables |
| SeaweedFS | the object store (a file store with an S3 interface) that holds the table files |
| Polaris | the catalog: the directory that says which files make up which table |
| Trino | the SQL engine that reads the tables |
| Flink | a stream processor: cleans events as they arrive and writes the curated tables |
| FastAPI | the Python web framework behind the query endpoint |
| Data contract (ODCS) | a written agreement on what the data looks like and which quality rules it must obey; an open standard, not a legal contract |
| Raw, curated, quarantine | three layers: the data as received; the cleaned data; rows that could not be fixed, kept aside with the reason |
| ADR | architecture decision record: a short note with a decision, the options considered, the strongest objection and what would change it |
| At-least-once | an event is never lost, but may occasionally be delivered twice |

## Run

Prerequisites: Docker Engine 23+ (or Docker Desktop) with Compose 2.20+, and about 7 GB of free memory for the containers (measured: roughly 5.6 GB at rest with the default data set, see [docs/smoke-output.txt](docs/smoke-output.txt); on Docker Desktop raise Settings → Resources → Memory to at least 8 GB). The first start builds four images, one of which compiles the Iceberg Kafka connector (a few minutes, with long quiet stretches); later starts are quick. The ports bind to `127.0.0.1` only.

```bash
docker compose up
```

A replay service generates events (20 users, 14 days by default, once per data volume) and sends them to Kafka. The Iceberg sink lands them as received in the **raw** tables; a Flink job builds the **curated** and **quarantine** tables from the same topic. Both commit every 60 s, so data is queryable within a couple of minutes of the start. The endpoint is on http://localhost:8000 (docs at `/docs`) and the Flink UI on http://localhost:8081.

```bash
scripts/demo.sh                          # the same, but waits and reports when every event is in raw, and in curated or quarantine
scripts/demo.sh --users 100 --days 31    # a bigger data set (on a fresh volume)
scripts/demo.sh --fresh                  # wipe all data first
```

Query the tables with the Trino CLI (`docker compose exec trino trino`, then `SHOW TABLES FROM lakehouse.curated`) or any SQL client (`jdbc:trino://localhost:8080/lakehouse?SSL=false`, any user, no password). `docker compose down` stops it; `docker compose down -v` also deletes the data and lets the replay run again. Host ports can be changed in `.env` (see `.env.example`).

### Verify

| Command | What it proves | Needs |
|---|---|---|
| `scripts/smoke.sh` | the documented path: `docker compose up` → data in raw, curated and quarantine → the endpoint agrees with the tables | Docker, a few minutes |
| `scripts/test-generator.sh` | the generator and the data contract (valid ODCS, every event valid against it, generated files up to date, every column classified) | Docker |
| `components/<name>/test.sh` | one component in isolation (`seaweedfs`, `polaris`, `trino`, `kafka`, `ingest`, `flink`, `api`) | Docker; `polaris`, `trino`, `seaweedfs` and `kafka` use the default ports, so stop the main stack first |

A GitHub Actions workflow ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs `scripts/test-generator.sh` on every push; it is written but has not been run on GitHub yet. The full smoke test needs the whole stack, so it is run locally ([output of the smoke test](docs/smoke-output.txt)).

The tests need `bash`; on Windows use WSL or Git Bash (a `.gitattributes` keeps the shell scripts LF).

## Architecture

```mermaid
flowchart LR
    CONTRACT[["Data contract (ODCS)<br/>columns, classification, quality rules"]]
    GEN["Seeded generator<br/>realistic data + rule violations"] --> REPLAY["Replay service<br/>once per volume, keyed by user_id"]
    REPLAY --> KAFKA[("Kafka topic<br/>health-events")]
    KAFKA --> SINK["Kafka Connect<br/>Iceberg sink"]
    KAFKA --> FLINK["Flink SQL job<br/>de-duplicate, correct, quarantine"]
    subgraph LAKE["Iceberg tables on SeaweedFS - catalog: Polaris on Postgres"]
        RAW[("raw<br/>as received")]
        CUR[("curated<br/>valid, corrected, flagged")]
        QUA[("quarantine<br/>no rule can fix")]
    end
    SINK --> RAW
    FLINK --> CUR
    FLINK --> QUA
    RAW --> TRINO["Trino"]
    CUR --> TRINO
    QUA --> TRINO
    TRINO --> API["FastAPI /query<br/>structured filters"]
    CONTRACT -. "generates table definitions" .-> LAKE
    CONTRACT -. "generates the job" .-> FLINK
```

| Layer | Holds | Partitioned by | Read by |
|---|---|---|---|
| **raw** | every message exactly as received: copies, impossible values, late events | day of arrival (`ingest_ts`) | engineers, through Trino |
| **curated** | one row per event, only readings that passed the contract's rules; errors that follow from the row itself corrected; `value_raw` next to `value_clean`, `dq_flags`, `contract_version`, `curated_at` | UTC day of the event | the endpoint |
| **quarantine** | rows no rule can fix, with the rules that fired | UTC day of the event | the endpoint, on request (`layer`) |

Raw is partitioned by arrival so a late event lands in today's partition and past partitions never change: a downstream job can process a closed day safely. Details and alternatives are in the [ADRs](docs/adr/README.md).

## Where I went deep: the data contract drives the pipeline

Data quality is usually code scattered across jobs. Here it is one file, [`contracts/health_events.odcs.yaml`](contracts/health_events.odcs.yaml), written in the open standard [ODCS](https://github.com/bitol-io/open-data-contract-standard) v3.2.0. Each quality rule carries machine-readable cleaning metadata, and [`contracts/generate.py`](contracts/generate.py) turns the contract into the raw, curated and quarantine table definitions and the Flink SQL job ([`components/flink/curated-job.sql`](components/flink/curated-job.sql), generated, never edited by hand). The contract test fails if a generated file is out of date, and every rule's SQL query is checked against its predicate.

**The principle:** correct only what follows from the row itself; otherwise quarantine; never invent a measurement.

| Rule | Breaks when | What happens |
|---|---|---|
| `hr_out_of_range` | heart rate outside 30-220 bpm | quarantine |
| `device_suspect` | the device flagged the reading | quarantine |
| `bad_interval` | an end that is not after the start (sleep, workout) | quarantine: nothing says which time is wrong |
| `value_is_duration` | `value` is not the seconds between start and end | recomputed (`duration_corrected`); the reported number stays in `value_raw` |
| `workout_hr_order` | peak heart rate below the average | the two swapped back (`hr_swapped`) |
| `duplicate_event_id` | an `event_id` seen before | later copies dropped |
| `late_arrival` | arrived over an hour after it was measured | kept, flag `late` |

The generator breaks these rules on purpose, at small rates and always in schema-valid ways (`--violations`), so they have work to do. Measured on the default data set (about 91,000 events):

| | Raw rows | Distinct events | Curated | Quarantine |
|---|---|---|---|---|
| Heart rate | 48,233 | 47,902 | 47,781 | 121 |
| Sleep segments | 8,100 | 8,052 | 8,029 | 23 |
| Steps | 34,814 | 34,589 | 34,589 | 0 |
| Workouts | 125 | 123 | 116 | 7 |

In curated, 81 sleep and 9 workout durations were recomputed and 5 workouts had their heart-rate figures swapped back; raw heart rate ranges from 0 to 255, curated from 30 to 220, and curated holds no broken interval or heart-rate order. The mean barely moves (79.19 raw, 79.05 curated): the layer's value is that broken readings are fixed or accounted for, not a different average.

**Measure before trusting.** A first `hr_spike` rule (a reading far from the median of the user's last readings) passed its tests, then flagged 1,707 of 47,902 readings on the generator's data, about 1,590 of them valid: heart rate really rises about 25 bpm every 30 s at the start of a workout while resting readings are minutes apart. It would have caught roughly 50 real artefacts. It stays in the contract as documentation, marked as not applied. [ADR 0005](docs/adr/0005-curated-layer-flink-contract-rules.md) has the numbers.

**Governance evidence, and its limit.** The contract's classification (`health`, `pseudonymous-id`, `quasi-identifier`, `internal`) reaches every column of every table as a column comment, and the Flink test and the smoke test read it back from the catalog. Every curated and quarantine row carries the contract version that cleaned it and when. *Nothing enforces access yet* (see [Known limits](#known-limits)); the contract's `ownerKey` and `minCohortSize` are declared, not used.

**Evolving the contract:** edit the YAML, bump `version`, run `scripts/generate-from-contract.sh`, commit both. A new metric also needs the sink routing, the endpoint's metric list and the generator, which are not generated: the contract is the single source for columns and rules, not for everything.

## Query endpoint

`POST http://localhost:8000/query` takes structured filters and returns JSON rows. Interactive docs (Swagger UI, with ready example requests) are at http://localhost:8000/docs, and the specification is in the repo at [docs/api/openapi.json](docs/api/openapi.json) (regenerate with `scripts/export-openapi.sh`; the endpoint test fails if it is out of date).

The rules live in one place: the answer comes from the **curated** layer (re-sent events counted once, errors that follow from the row corrected, readings no rule could fix left out), and days, weeks and months are the user's **local** ones (event time plus the device's reported offset). The response carries the columns with units, the row count, a `truncated` flag, how many readings were used, the first and last reading, the rules applied and the SQL that ran.

```bash
# average heart rate per local day, all users
curl -s -X POST localhost:8000/query -H 'Content-Type: application/json' \
  -d '{"metric":"heart_rate","agg":"avg","group_by":["day"],"from":"2026-10-01","to":"2026-10-07"}'

# total steps per user, top 5
curl -s -X POST localhost:8000/query -H 'Content-Type: application/json' \
  -d '{"metric":"steps","agg":"sum","group_by":["user"],"order_by":"value","order":"desc","limit":5}'

# one user's deep sleep, in seconds, by week
curl -s -X POST localhost:8000/query -H 'Content-Type: application/json' \
  -d '{"metric":"sleep_stage","sleep_stage":"deep","agg":"sum","users":["u0001"],"group_by":["week"]}'

# what was rejected, and why: the quarantine layer, grouped by the rule that fired
curl -s -X POST localhost:8000/query -H 'Content-Type: application/json' \
  -d '{"metric":"heart_rate","agg":"count","layer":"quarantine","group_by":["reason"]}'
```

A real answer, to the first request with `to` set to `2026-10-02` (from [docs/smoke-output.txt](docs/smoke-output.txt); the `sql` is abridged):

```json
{
  "status": "ok",
  "columns": [{"name": "day", "unit": null}, {"name": "value", "unit": "bpm"}],
  "rows": [{"day": "2026-10-01", "value": 77.6656671664168}, {"day": "2026-10-02", "value": 82.74241134751773}],
  "row_count": 2,
  "truncated": false,
  "readings_used": 6860,
  "time_range": {"basis": "user local time", "first_reading": "2026-10-01T00:00:00", "last_reading": "2026-10-02T23:59:29"},
  "definition": {"metric": "heart_rate", "aggregation": "avg", "rules": ["curated layer: each event once, only readings that passed the contract's quality rules, errors that follow from the row corrected (flagged in dq_flags)"]},
  "sql": "WITH base AS (SELECT *, value_clean AS v FROM lakehouse.curated.heart_rate WHERE local_ts >= ? AND event_ts >= ..."
}
```

Filters: `users`, `from`, `to`, `workout_type`, `sleep_stage`. Layer: `curated` (default), `quarantine` or `all`; the raw layer is not offered (it has none of the rules applied, for engineers, through Trino). Aggregations: `avg`, `min`, `max`, `sum`, `count`, `p50`, `p95`. Grouping: `user`, `day`, `week`, `month`, `reason`. Bad input, and fields the endpoint does not know, get a 422; too many queries in flight a 429; a query over 20 s a 504; the data tables not there yet, or the store unreachable, a 503; any other store failure a 502. `status: no_data_in_range` tells "no readings" apart from a result. "Read-only" here means the endpoint only builds `SELECT`s with bound values; Trino itself has no access control yet.

### The reference questions

The spec's questions need governed metric definitions (resting heart rate, a disrupted night, coverage) that live in a semantic layer, which is not built. What the structured endpoint answers today:

| Reference question ([requirements](docs/requirements.md), section 9) | Today |
|---|---|
| 3. Daily steps for a user | yes (`sum`, `group_by: day`, `users`); the share of days over 8,000 is not computed |
| 6. Workouts per week and mean duration by type | yes (`count` / `avg`, `workout_type`, `group_by: week`); "users with 3 or more a week" no |
| 2. Most disrupted sleep | a proxy only: awake segments per user (`sleep_stage: awake`, `count`, `group_by: user`); not the defined metric |
| 9. Data coverage per user per day | a proxy only: readings per day; not the share of hours with data |
| 1, 4, 5, 7, 8, 10 (resting heart rate, efficiency, week-over-week change, zones, short sleep versus resting rate, day versus night) | no: they need a defined metric or an hour-of-day grouping |
| 11. Vague or unanswerable | no natural-language layer |

## Key decisions and tradeoffs

Each decision has an ADR with the options compared, the strongest dissent, and what would change it ([index](docs/adr/README.md)).

| Decision | Why, in one line | ADR |
|---|---|---|
| Apache Polaris (on Postgres) as the Iceberg catalog | one REST catalog many engines share; the in-memory metastore loses the catalog on restart | [0001](docs/adr/0001-iceberg-catalog-polaris.md) |
| Trino as the query engine | the standard SQL engine for an open lakehouse, and the point where access rules can later sit | [0002](docs/adr/0002-query-engine-trino.md) |
| Structured filters as the main endpoint, FastAPI | the quality rules and the local-day logic stay in one place; no SQL from the client | [0003](docs/adr/0003-query-endpoint-shape.md) |
| Kafka and the Iceberg sink connector for ingestion | the same topic feeds raw now and curated beside it; the sink commits for us | [0004](docs/adr/0004-streaming-ingestion-kafka-iceberg-sink.md) |
| Flink SQL builds curated and quarantine, rules generated from the contract | streaming end to end; the contract becomes the job | [0005](docs/adr/0005-curated-layer-flink-contract-rules.md) |
| Generator volume, realism and imperfections | defensible defaults, spec-sized runs through flags | [0006](docs/adr/0006-synthetic-data-volume-and-realism.md) |
| Storage layout: Iceberg, partitioning, one bucket | raw by arrival, curated by event day | [0007](docs/adr/0007-storage-layout.md) |
| ODCS as the contract format | a standard that tooling and people already read | [0008](docs/adr/0008-data-contract-odcs.md) |

**Standards over home-grown.** The contract follows ODCS rather than an ad-hoc schema. ODCS describes datasets, not what to do when a rule fails, so the cleaning metadata (`dqFlag`, `cleanAction`, `predicate`, `set`) lives in `customProperties`: our extension, not part of the standard. Only rules that carry it are applied.

**One bucket today, one per layer ideally.** A single bucket (`warehouse`) holds every layer, kept apart by Iceberg namespaces. One bucket per layer limits the blast radius (a leaked credential or a bad job reaches one layer) and lets access, retention and encryption be set per layer. It costs more credentials and one catalog location per layer; moving is configuration, not a redesign.

### The smallest variant

For this data (about 91,000 events, a few MB of Parquet) the stack is heavy: 17 services (12 of them stay running) and about 5.6 GB. The smallest thing that meets the core is a script that writes micro-batches to Iceberg with PyIceberg, plus one engine and one endpoint, in three or four containers. I kept the larger stack because streaming ingestion and a contract-driven curated layer are what I wanted to show, and because the topic lets raw and curated fail independently. The ADRs name the fallbacks and what would trigger them: a PyIceberg consumer instead of the connector (ADR 0004), and the same generated rules run as a scheduled Trino job instead of Flink (ADR 0005).

## Known limits

- **Delivery is at-least-once with best-effort de-duplication, not exactly-once.** The Flink de-duplication state is in memory (kept 7 days) and checkpoints are local, so a re-send that arrives after a TaskManager restart, or after the 7 days, is not dropped. The sink's own commit protocol was tested on the happy path only, not with crashes in the middle of a commit. "First copy" means the first one *processed* (arrival order), which the one-shot replay keeps in order per user.
- **Malformed messages are skipped and logged**, in both the sink and the Flink job: there is no dead-letter queue yet. The generator only sends schema-valid messages.
- **No authentication, no access control, one root principal, static S3 keys.** The endpoint is not a security boundary: Trino, Polaris, Kafka and the object store are reachable on `127.0.0.1` with default credentials. Per-layer buckets, OPA and own-data scoping are not built. The contract's classification is carried to the columns; nothing enforces it.
- **The query endpoint can return one person's data** (a `users` filter with `group_by: user`); there is no small-cohort suppression yet.
- **No retention or erasure design.** Kafka keeps its default retention; Iceberg keeps its snapshots; there is no compaction or snapshot expiry yet (the 60 s commits make small files).
- **Concurrent writers need retries.** The sink and Flink commit to Polaris at the same time and its serializable transactions sometimes fail; Polaris is configured to retry and the setup container restarts a failed sink task. This held in our runs, but it has no stress test.
- **A contract change needs `docker compose down -v`**: `CREATE TABLE IF NOT EXISTS` never alters existing tables.
- **Not done:** the natural-language layer (Bonus 2), the semantic layer and governed metrics, coverage and data-quality counters as queries, per-request timezone, the optional read-only SQL route.

## AI usage

I used Claude Code throughout, with sub-agents playing roles (reviewer, security, QA, governance, devil's advocate, evaluator) for review rounds. The "deciders" lines in the ADRs list the roles consulted: they are AI personas, not people. The decisions are mine.

**Delegated**
- Scaffolding: compose files, Dockerfiles, test scripts, first drafts of the ADRs and of this README.
- The SQL generator from the contract, the Flink job and the endpoint's SQL builder, written test-first.
- Researching alternatives and their licences and activity (checked through the GitHub API, not recalled).
- Review rounds by role agents, whose findings I verified in the code before acting.

**Overrode or corrected**
- The stack and the design are my choices: Polaris and Trino, Flink for the curated layer, raw partitioned by arrival day, a quarantine table instead of null-valued rows, corrections only when the row implies the answer, a generator that breaks rules but never the schema. The AI laid out options and costs; I picked.
- A drift-prone first design: the AI proposed views for the curated layer and an `ALTER TABLE` to repartition; I asked for physical tables created right from the start.
- The AI's spike rule looked correct in tests and was wrong on realistic data; measuring it is what showed that.
- Smaller corrections: a claim that a hashed id "embeds" the user (it is one-way); a catalog that lost its state on restart, which led to Postgres.

**Not trusted without checking**
- SQL semantics and numbers that were not run: time zones, casts, window frames (Flink windows end at the current row), anything about "exactly-once".
- Facts about third-party projects, security claims, and reports from other agents.

## If I had two more weeks

In order of risk and value:

1. **A semantic layer with governed metrics, and the natural-language layer on top.** Resting heart rate, disrupted night, coverage and step-goal days defined once, so the endpoint and a model answer the spec's questions the same way; the model would generate SQL only against that layer, behind a `SELECT`-only validator with time and row limits, with the reference questions as the evaluation set and a local-model option so nothing paid is required.
2. **Durable streaming state and a dead-letter queue.** Checkpoints and de-duplication state on object storage, a crash-test suite for the sink and the job, and per-message contract validation with a dead-letter queue (FR-C3).
3. **Enforced governance.** Trino access control through OPA with identity passed from the endpoint; per-layer buckets with per-role credentials; own-data scoping and small-cohort suppression using the contract's `minCohortSize` and `ownerKey`; an audit log kept outside the lake; retention per layer and an erasure design (Iceberg snapshot expiry and file rewrite, Kafka retention matched to it); rule-level lineage (rule id and version per flag).
4. **A time-aware spike rule** (a centred comparison that understands a workout start), measured the same way.
5. **Operations:** compaction and snapshot expiry, CI that also runs `scripts/smoke.sh` (a larger runner), pinned image digests, TLS and real authentication.

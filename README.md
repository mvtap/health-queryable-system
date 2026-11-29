# AI-Queryable Health Data System

Synthetic health metrics → ingest → queryable storage → (optional) HTTP query endpoint + natural-language layer.

## Roadmap

Deadline: 2026-11-30. Requirements: [docs/requirements.md](docs/requirements.md). Quality bar: [CONSTRAINTS.md](CONSTRAINTS.md). If time runs short, cut from the bottom of each list upward, never the quality bar.

### Must achieve
- Seeded synthetic generator: 4 metrics (heart rate, steps, sleep, workouts), personas, realistic imperfections.
- Data contract in the open standard ODCS v3.2.0, versioned, covering every event type ([contracts/](contracts/README.md)).
- Streaming ingestion into a **raw** layer: everything is stored exactly as received (Iceberg sink from the Kafka topic), including out-of-range values, duplicates and late events.
- Apache Iceberg tables as the storage base (lakehouse). Preferred engine Trino and catalog Apache Polaris; confirmed in ADRs. Micro-batch commits at most 5 min apart.
- Query endpoint (Bonus 1): read-only, time and row limits, clear errors.
- `docker compose up` boots everything on a clean machine.
- README with architecture diagram, decisions, tradeoffs, AI-usage notes. One end-to-end smoke test.

### Want to achieve
- Natural-language layer (Bonus 2): plain answer + SQL + rows, SELECT-only guard, graceful when the model is down.
- Own-data scoping and small-cohort suppression.
- **Curated** layer (validated and cleaned): the contract's data-quality rules clean the data. Raw value and corrected value sit side by side, with flags for the rules that fired. First as SQL in the query engine, then as a stream processor (Kafka Streams or Flink).
- Basic governance: access rules and an audit log of questions and SQL.
- Data-quality counters (duplicates, late, invalid) and coverage queryable.
- Reference questions as a tested evaluation set.
- "Going deeper" (open to change): semantic layer (entities, relationships, governed metrics); governance and NL guardrails. Clearly pointed to from this README.

### With more time (two more weeks)
- Contract validation per message with a dead-letter queue (FR-C3). The generator always sends schema-valid messages, so this is out for now.
- A script that turns the contract's quality rules into the stream processor's config.
- Policy-as-code with OPA for access decisions (if not already justified earlier).
- Lineage and a data catalog.
- ML consumers on the stream (e.g. a feature pipeline, anomaly detection).
- Real authentication and multi-tenant isolation.
- One bucket per layer with per-role credentials and policies (blast radius, governance).
- Scheduled (cron) compaction and snapshot-expiry jobs for the Iceberg tables.
- Larger-scale run and load tests; dashboards and alerting.
- Schema registry and automated contract compatibility checks.

## Prerequisites

Docker with Docker Compose v2, and about 3.5 GB of free memory for the containers (measured: roughly 3 GB at rest with the default data set). Nothing else: the generator, connector and engine run in containers. The first start builds two images (the Iceberg connector takes a few minutes), later starts are quick.

## Run

```bash
docker compose up
```

This starts everything, and a replay service generates the events and sends them to Kafka by itself (20 users, 14 days by default, once per data volume). The Iceberg sink lands them in the raw tables within a couple of minutes (it commits every 60 s). The endpoint is on http://localhost:8000 (docs at `/docs`).

```bash
scripts/demo.sh                          # same, but waits and reports when every event is in the raw tables
scripts/demo.sh --users 100 --days 31    # a bigger data set (on a fresh volume)
scripts/demo.sh --fresh                  # wipe all data first
```

Query the data with the Trino CLI (`docker compose exec trino trino`, then `SHOW TABLES FROM lakehouse.raw`) or any SQL client (`jdbc:trino://localhost:8080/lakehouse?SSL=false`, any user, no password). `docker compose down` stops it; `docker compose down -v` also deletes the data and lets the replay run again. Host ports can be changed in `.env` (see `.env.example`). Each component also has its own `test.sh` under `components/`.

## Query endpoint

`POST http://localhost:8000/query` takes structured filters and returns JSON rows. Interactive docs (Swagger UI, with a ready example request) at http://localhost:8000/docs, ReDoc at `/redoc`, and the specification in the repo at [docs/api/openapi.json](docs/api/openapi.json) (regenerate with `scripts/export-openapi.sh`; the endpoint test fails if it is out of date).
The rules are applied in one place: re-sent events count once, readings flagged `suspect` and impossible heart rates are left out (unless `include_suspect` is true), and days, weeks and months are the user's **local** ones (event time plus the device's reported offset). The response carries the columns with units, the row count, a `truncated` flag, how many readings were used, the first and last reading, the rules applied and the SQL that ran.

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
```

Filters: `users`, `from`, `to`, `workout_type`, `sleep_stage`, `include_suspect`. Aggregations: `avg`, `min`, `max`, `sum`, `count`, `p50`, `p95`. Grouping: `user`, `day`, `week`, `month`. Bad input gets a 422; a query that takes longer than 20 s a 504; the data store being down a 503. `status: no_data_in_range` tells "no readings" apart from a result.

## Architecture

TBD (diagram).

## Key decisions and tradeoffs

### Standards over home-grown: the data contract follows ODCS

The event contract is written in the [Open Data Contract Standard](https://github.com/bitol-io/open-data-contract-standard) v3.2.0 ([`contracts/health_events.odcs.yaml`](contracts/health_events.odcs.yaml)), not an ad-hoc schema. Why: a standard is already understood by tooling and people, and the contract carries more than types, so it is useful beyond validation.

- **Used:** typed schema per metric, enums and ranges, data classification on every property (`health`, `pseudonymous-id`, `quasi-identifier`, `internal`), quality rules, a latency SLA, governance hooks (`ownerKey`, `minCohortSize`), versioning with explicit evolution rules.
- **Verified:** the contract is checked against the official ODCS JSON Schema, and every generated event is checked against the contract, in the test suite.
- **Tradeoff:** ODCS describes datasets, not message validation, so "no unknown fields" is enforced by our own test. Per-message validation with a dead-letter queue is on the roadmap.
- **Skipped for now:** servers, team, roles, support, pricing. Roles arrive with governance.

### Storage: one bucket for now, ideally one per layer

Today a single bucket (`warehouse`) holds everything. The better design is **one bucket per layer** (`raw`, `curated`, and later the semantic layer), mainly for:

- **Blast radius.** A bad job, a leaked credential or an accidental delete only reaches one layer. Losing or corrupting `curated` never touches `raw`, which is the source of truth the rest can be rebuilt from.
- **Governance.** Access, retention and encryption are set per layer, not per prefix: only the ingestion sink can write `raw`; only the cleaning job can write `curated`; analysts and the NL layer read `curated` (or the semantic layer) and never `raw`. Audit logs and lifecycle rules map one-to-one to a layer.

Tradeoff: more credentials and policies to manage, and one Iceberg catalog location per layer. We kept one bucket to protect the schedule; moving to per-layer buckets is configuration (bucket list, per-role credentials, one Polaris catalog per layer), not a redesign. It is on the roadmap.

### Catalog: Apache Polaris on Postgres

An Iceberg REST catalog service rather than a JDBC catalog: several engines share one API and one set of access rules, and governance is a depth area. Alternatives (Lakekeeper, Nessie, Unity Catalog, Gravitino, JDBC) and the tradeoffs are in [ADR 0001](docs/adr/0001-iceberg-catalog-polaris.md). Two things we found by building it: the in-memory metastore loses the catalog on restart, so Postgres is required; and without STS on the object store Polaris cannot vend credentials, so engines use static S3 keys and access control sits at the catalog and query layers.

Query engine: Trino 484, single node, reading and writing Iceberg through Polaris (tested; [ADR 0002](docs/adr/0002-query-engine-trino.md)).

Query endpoint: structured filters as the main route, optional read-only SQL, Python with FastAPI ([ADR 0003](docs/adr/0003-query-endpoint-shape.md)).

Streaming ingestion: Apache Kafka (KRaft) and the Apache Iceberg sink connector write the raw tables, one per metric ([ADR 0004](docs/adr/0004-streaming-ingestion-kafka-iceberg-sink.md)).

TBD: remaining decisions (NL layer). Decision records: [docs/adr/](docs/adr/README.md).

## AI usage

- Delegated to AI: TBD
- Overrode / corrected: TBD
- Would not trust AI with: TBD

## If I had two more weeks

TBD.

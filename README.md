# AI-Queryable Health Data System

Synthetic health metrics → ingest → queryable storage → (optional) HTTP query endpoint + natural-language layer.

Challenge spec: [../CONTEXT.md](../CONTEXT.md).

## Roadmap

Deadline: 2026-11-30. Requirements: [docs/requirements.md](docs/requirements.md). Quality bar: [CONSTRAINTS.md](CONSTRAINTS.md). If time runs short, cut from the bottom of each list upward, never the quality bar.

### Must achieve
- Seeded synthetic generator: 4 metrics (heart rate, steps, sleep, workouts), personas, realistic imperfections.
- Versioned data contract for every event type.
- Streaming ingestion, idempotent, tolerant of late and duplicate events.
- Apache Iceberg tables as the storage base (lakehouse). Preferred engine Trino and catalog Apache Polaris; confirmed in ADRs. Micro-batch commits at most 5 min apart.
- Query endpoint (Bonus 1): read-only, time and row limits, clear errors.
- `docker compose up` boots everything on a clean machine.
- README with architecture diagram, decisions, tradeoffs, AI-usage notes. One end-to-end smoke test.

### Want to achieve
- Natural-language layer (Bonus 2): plain answer + SQL + rows, SELECT-only guard, graceful when the model is down.
- Own-data scoping and small-cohort suppression.
- Basic governance: access rules and an audit log of questions and SQL.
- Data-quality counters (duplicates, late, invalid) and coverage queryable.
- Reference questions as a tested evaluation set.
- "Going deeper" (open to change): semantic layer (entities, relationships, governed metrics); governance and NL guardrails. Clearly pointed to from this README.

### With more time (two more weeks)
- Contract validation per message with a dead-letter queue.
- Policy-as-code with OPA for access decisions (if not already justified earlier).
- Lineage and a data catalog.
- ML consumers on the stream (e.g. a feature pipeline, anomaly detection).
- Real authentication and multi-tenant isolation.
- Scheduled (cron) compaction and snapshot-expiry jobs for the Iceberg tables.
- Larger-scale run and load tests; dashboards and alerting.
- Schema registry and automated contract compatibility checks.

## Prerequisites

TBD (Docker + Docker Compose).

## Run

```bash
docker compose up
```

## Architecture

TBD (diagram).

## Key decisions and tradeoffs

TBD.

## AI usage

- Delegated to AI: TBD
- Overrode / corrected: TBD
- Would not trust AI with: TBD

## If I had two more weeks

TBD.

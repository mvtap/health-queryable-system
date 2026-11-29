# Constraints

Quality bar for this project. Do not weaken without an explicit decision (record it as an ADR).

| Dimension | Constraint |
|---|---|
| NL layer | No paid API required. Local model or free tier. If unavailable, the system still boots and the endpoint (Bonus 1) works; NL degrades gracefully. |
| Tests | One end-to-end smoke test, plus tests for non-trivial logic. No coverage-percentage target. |
| NL security | SELECT only, read-only access, query timeout, row limit. |
| Data | Small volume (e.g. 100 users × 30 days), reproducible via a fixed seed. |
| Tooling | Open-source only (OSI-approved licence), no proprietary or paid components. Designed to scale out horizontally, even if not exercised at this data size. |
| Community | Each chosen tool must be actively maintained: release in the last 12 months, recent commits, more than one maintainer or a foundation behind it. Checked per tool in its ADR. |
| Ingestion | Streaming transport (events through a log) with micro-batch commits to storage, at most 5 min apart (near real-time). To allow several independent consumers (e.g. future ML use cases) and replay. Kafka and the Iceberg sink, justified in [ADR 0004](docs/adr/0004-streaming-ingestion-kafka-iceberg-sink.md) including the tradeoff against batch. |
| Storage | Apache Iceberg as the table format, aiming at a lakehouse (open table format on object storage, readable by more than one engine). Catalog: Apache Polaris on Postgres ([ADR 0001](docs/adr/0001-iceberg-catalog-polaris.md)). Query engine: Trino ([ADR 0002](docs/adr/0002-query-engine-trino.md)); writer: Kafka Connect Iceberg sink ([ADR 0004](docs/adr/0004-streaming-ingestion-kafka-iceberg-sink.md)). Must justify the extra moving parts at this data size. |
| Data contract | Follows the Open Data Contract Standard (ODCS v3.2.0): `contracts/health_events.odcs.yaml`, versioned, with every event type described (see FR-C1). |
| Layers | Raw layer = everything as received. Curated layer = only readings that passed the contract's quality rules, with raw value and corrected value side by side; errors that follow from the row itself are corrected and flagged. Quarantine = the rows no rule can fix, with the reasons (raw keeps them too). The rules live in the contract. |

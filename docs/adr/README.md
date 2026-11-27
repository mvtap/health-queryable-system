# Architecture decision records

Short records of the decisions that shape the system: context, options, decision, consequences, dissent.

| ADR | Decision | Status |
|---|---|---|
| [0001](0001-iceberg-catalog-polaris.md) | Apache Polaris (on Postgres) as the Iceberg catalog | accepted |
| [0002](0002-query-engine-trino.md) | Trino as the query engine | accepted |

Still to write (FR-P6): generator volume and realism, streaming vs batch and the broker, storage (format, partitioning, buckets), API shape, NL model, governance approach (OPA or not), data-contract format.

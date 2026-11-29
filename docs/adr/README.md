# Architecture decision records

Short records of the decisions that shape the system: context, options, decision, consequences, dissent.

| ADR | Decision | Status |
|---|---|---|
| [0001](0001-iceberg-catalog-polaris.md) | Apache Polaris (on Postgres) as the Iceberg catalog | accepted |
| [0002](0002-query-engine-trino.md) | Trino as the query engine | accepted |
| [0003](0003-query-endpoint-shape.md) | Structured filters as the main query endpoint, FastAPI service | accepted |
| [0004](0004-streaming-ingestion-kafka-iceberg-sink.md) | Kafka and the Iceberg sink connector for streaming ingestion | accepted |
| [0005](0005-curated-layer-flink-contract-rules.md) | Curated layer built by a Flink job, with rules generated from the data contract | accepted |

Still to write (FR-P6): generator volume and realism, storage (format, partitioning, buckets), NL model, governance approach (OPA or not), data-contract format.

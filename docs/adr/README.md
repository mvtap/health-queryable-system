# Architecture decision records

Short records of the decisions that shape the system: context, options, decision, consequences, dissent.

| ADR | Decision | Status |
|---|---|---|
| [0001](0001-iceberg-catalog-polaris.md) | Apache Polaris (on Postgres) as the Iceberg catalog | accepted |
| [0002](0002-query-engine-trino.md) | Trino as the query engine | accepted |
| [0003](0003-query-endpoint-shape.md) | Structured filters as the main query endpoint, FastAPI service | accepted |
| [0004](0004-streaming-ingestion-kafka-iceberg-sink.md) | Kafka and the Iceberg sink connector for streaming ingestion | accepted |
| [0005](0005-curated-layer-flink-contract-rules.md) | Curated layer built by a Flink job, with rules generated from the data contract | accepted |
| [0006](0006-synthetic-data-volume-and-realism.md) | Synthetic data: a small default volume, a seeded generator with documented imperfections | accepted |
| [0007](0007-storage-layout.md) | Storage layout: Iceberg tables, one namespace per layer, one table per metric, partitioned by day | accepted |
| [0008](0008-data-contract-odcs.md) | The data contract is written in ODCS, with our own metadata for cleaning actions | accepted |
| [0009](0009-semantic-layer-and-mcp.md) | A small semantic layer and an MCP server, instead of an NL-to-SQL layer with a bundled model | accepted |

Still to write (FR-P6): governance approach (OPA or not).

# ADR 0002: Trino as the query engine

- **Status:** accepted
- **Date:** 2026-11-27
- **Deciders:** project owner, with input from the data-architect, governance and devil's-advocate roles

## Context

Something must run SQL over the Iceberg tables: for the query endpoint (Bonus 1), for the natural-language layer (Bonus 2, which generates SQL), for the curated layer (a SQL view first), and for people exploring the data. The engine reads the Polaris catalog and the object store.

Constraints that apply (`CONSTRAINTS.md`): open-source licence, actively maintained, scalable, Iceberg through the REST catalog, `docker compose up` on a clean machine, and an endpoint that answers in a few seconds. Governance is a depth area, and OPA is expected to play a role.

## Decision

Use **Trino 484**, single node (coordinator and worker in one container), with an Iceberg catalog `lakehouse` on the Polaris REST catalog and its own S3 keys. Tested in `components/trino/test.sh`: create, insert, read, data file in S3, restart, drop.

## Options considered

Licence and activity were checked on 2026-11-27 (GitHub).

| Option | For | Against |
|---|---|---|
| **Trino** (Apache-2.0, release 484 on 16 Oct 2026) | Built for SQL over lakehouse tables; first-class Iceberg REST catalog, reads and writes (verified here); scales out by adding workers; ANSI-style SQL that LLMs generate well; an OPA access-control plugin exists in its docs (not tested here); JDBC and a plain HTTP protocol | JVM, the heaviest query option for a laptop (about 1.3-1.5 GiB of memory measured with the whole stack running); more moving parts than an embedded engine; no built-in authentication in our setup |
| DuckDB (MIT, v2.0.1, 20 Nov 2026) | Tiny, embedded, very fast on small data; Iceberg REST support | In-process: one process owns the connection, so concurrent users need our own server around it; no access-control hook (our governance story would be all home-grown); not a scale-out answer |
| Apache Spark (Apache-2.0, active) | Best Iceberg support, batch and streaming | Heavy for interactive queries; slow start; a Thrift or Connect server is needed for a SQL endpoint |
| StarRocks / Apache Doris (Apache-2.0, active) | Fast MPP engines, query Iceberg catalogs | Iceberg is an external-table feature, with its own storage as the main path; write support through Iceberg limited; less natural fit for a lakehouse |
| ClickHouse (Apache-2.0, active) | Very fast analytics | Iceberg reads through catalog integration are still maturing; own storage is the main path |
| Apache Flink SQL (Apache-2.0, active) | Already a candidate for the stream processor; reads Iceberg | Built for streaming, not ad-hoc interactive SQL |
| Presto (prestodb, Apache-2.0, active) | Trino's sibling | Smaller community and fewer Iceberg features than Trino; Trino is the more active fork for this use |
| Dremio OSS (Apache-2.0) | Lakehouse-oriented | Last push 26 Sep 2025: fails the "recent updates" constraint |
| Apache Drill / Impala | Old, Hadoop-era | Not designed around Iceberg REST catalogs; small communities |

## Why Trino

1. **It is the standard answer for SQL over an open lakehouse** and works against the catalog and storage we already chose, verified end to end.
2. **Governance fits.** One engine in front of the data means access rules can be enforced at one point; Trino supports external authorization (OPA), which the project wants to learn from. This is the main reason not to pick a lighter engine.
3. **It scales by configuration.** Workers are added without touching queries or tables.
4. **SQL dialect.** Standard, widely documented SQL is what the natural-language layer needs to generate and what we can validate.

## Consequences

- A JVM service in the stack. About 1.3-1.5 GiB of memory, measured with the whole stack running (README).
- Polaris and Trino meet through the REST catalog. Found while testing: Polaris refuses `DROP TABLE` unless the catalog enables purge (see ADR 0001).
- Static S3 keys in Trino's catalog file, filled from the environment, as there is no credential vending (ADR 0001).
- No authentication or access control on Trino yet. The query endpoint must be the only door for users, and the governance work adds the rest.

## Dissent

The devil's-advocate role argues that **DuckDB would be enough**: the data is a few hundred MB, one endpoint process can hold a DuckDB connection, startup is instant, and a JVM engine is a lot of weight for that. It is right about the volume. We accept the cost because the project is also about a design that scales and that is governed at one point, and because Trino lets other engines and users share the same tables without a wrapper process.

## What would change this decision

- The stack does not boot on a modest machine because of Trino: switch the endpoint to DuckDB over the same Iceberg tables (the REST catalog does not change).
- The OPA integration does not work as documented: then governance is enforced in the endpoint and the engine matters less, so a lighter one becomes acceptable.

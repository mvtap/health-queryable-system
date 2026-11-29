# ADR 0001: Apache Polaris as the Iceberg catalog

- **Status:** accepted
- **Date:** 2026-11-27
- **Deciders:** project owner, with input from the data-architect, governance and devil's-advocate roles

## Context

Iceberg tables need a catalog: the service that knows which metadata file is the current version of each table, and that engines (the query engine, the ingestion sink, a future stream processor) talk to. The project also treats governance as one of its depth areas, so the catalog is where table-level access rules and an audit trail naturally live.

Constraints that apply (see `CONSTRAINTS.md`): open-source licence, actively maintained (release in the last 12 months, recent commits, more than one maintainer or a foundation), able to scale out, usable by more than one engine, and booting with `docker compose up`.

## Decision

Use **Apache Polaris 1.9.0** as an Iceberg REST catalog, with its state in **PostgreSQL**, over SeaweedFS object storage. One catalog (`lakehouse`) for now; one catalog per layer goes with the per-layer buckets on the roadmap.

## Options considered

Licence and activity were checked on 2026-11-27 (GitHub).

| Option | For | Against |
|---|---|---|
| **Apache Polaris** (Apache-2.0, release 14 Nov 2026) | Full Iceberg REST API; built-in RBAC (principal and catalog roles); external authorization through OPA is documented in 1.9; JDBC persistence; credential vending when the store has STS; catalog federation | JVM service (~400 MiB measured); needs Postgres to persist; without STS there is no credential vending |
| Lakekeeper (Apache-2.0, v0.15.1, 15 Nov 2026) | Very light (Rust); always persists in Postgres; fine-grained authorization via OpenFGA and an OPA bridge | Pre-1.0, so the API can still change; smaller community |
| Project Nessie (Apache-2.0, 0.110.1, 21 Nov 2026) | Git-like branches and multi-table commits | We do not need versioning; still 0.x |
| Unity Catalog OSS (Apache-2.0, 0.7.0, 13 Oct 2026) | Well known on the Delta side | Iceberg is secondary; pre-1.0 |
| Apache Gravitino (Apache-2.0, 1.3.1, 30 Sep 2026) | Federates many catalogs and sources | Solves a problem we do not have; heavier |
| JDBC catalog, no service | One service fewer: engines talk to Postgres directly | No REST API, no central authorization, engines need database credentials, weak governance story |
| Hive Metastore | Widely supported | Legacy, Thrift, heavy, no REST |
| Iceberg REST image from `tabular-io` | Simple | Unmaintained (last push Jan 2025) |
| Catalog embedded in SeaweedFS | One service fewer | Maturity not verified, couples catalog to storage, weak governance |

## Why Polaris

1. **Governance is a depth area.** RBAC and OPA-based authorization are part of the project, so we do not have to build them.
2. **A catalog service is the right boundary.** Several engines (Trino, the Kafka Connect sink, a stream processor) use the same REST API and the same access rules. A JDBC catalog would hand every engine database credentials.
3. **It works with our storage.** Spiked against SeaweedFS on the first attempt: tables created through the REST API, with the table metadata written to the object store.
4. **Apache project, active, same licence as the rest of the stack.**

## Consequences and things found while building

- **Postgres is required to survive restarts.** The default in-memory metastore lost the whole catalog when only Polaris restarted (verified). With Postgres the catalog and tables survive a Polaris restart and a full `down`/`up`; the component test checks both.
- **Polaris does not create its own schema.** The `polaris_schema` schema must exist before the bootstrap (an init script does it), and the Postgres role runs with serializable isolation, as in Polaris's own guide.
- **No credential vending.** SeaweedFS is declared STS-unavailable (`stsUnavailable: true`), so engines use the S3 keys directly. Access is enforced at the catalog and query layers, not per table at the storage layer. Per-layer buckets and per-service principals reduce the exposure (roadmap).
- **Purge on drop.** Polaris refuses `DROP TABLE` unless the catalog sets `polaris.config.drop-with-purge.enabled`, and Trino always asks for a purge. We set it with the catalog (`setup.sh`), so dropping a table deletes its files. Found by the Trino test.
- **Endpoint handed to clients.** Polaris gives the `endpoint` of the storage configuration to every client, and the Kafka Connect sink's S3 client obeys it over its own. Both endpoints are therefore the in-network address (`seaweedfs:8333`); a `localhost` address broke the sink (ADR 0004).
- **Setup updates an existing catalog.** The setup step creates the catalog, and if it already exists (a data volume from an older run) updates its settings to the current ones, so a settings change does not need `down -v` (tested in `components/polaris/test.sh`).
- **Concurrent writers need retries.** With the serializable Postgres transactions Polaris relies on, two clients committing at the same time can hit a serialization failure, and by default Polaris does not retry it. The Kafka sink and the Flink job do commit concurrently, so Polaris is configured to retry (ADR 0004).
- **One root principal** serves all internal services for now. Per-service principals with least privilege belong to the governance work.
- **Footprint:** Polaris ~400 MiB plus Postgres, on top of the object store. Acceptable, but it is the heaviest single service in the stack.

## What would change this decision

- Polaris fails to work with a future engine over the REST catalog. Trino 484 and the Kafka Connect Iceberg sink are verified (`components/trino/test.sh`, `components/ingest/test.sh`): OAuth2, static S3 keys, create, insert and read all work (`components/trino/test.sh`). Lakekeeper is the first alternative; every option here speaks the same Iceberg REST API, so switching changes setup and authorization, not the engines.
- The footprint stops the stack from booting on a modest machine.

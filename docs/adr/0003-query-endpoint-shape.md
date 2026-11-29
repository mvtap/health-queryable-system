# ADR 0003: Structured filters as the main query endpoint, FastAPI service

- **Status:** accepted
- **Date:** 2026-11-28
- **Deciders:** project owner, with input from the data-architect, governance, cybersecurity and devil's-advocate roles

## Context

Bonus 1 asks for an HTTP route that takes a query and returns results. What the client sends, how requests and responses look, and how errors are handled are left open. Two decisions are involved: the **shape of the query** and the **service** that runs it.

Requirements that bind both (`docs/requirements.md`): filters by user, metric, time range with timezone, workout type and sleep stage, plus aggregations and grouping (FR-E2); responses carry column names, units, row count, covered time range and the SQL used, with truncation flagged (FR-E3); read-only, timeout and row limit (FR-E4); clear errors, with "empty result" told apart from "no data in range" (FR-E5); documented API (FR-E6); typical queries under about 2 s (FR-E8). Suspect readings and duplicates are excluded by default, and metrics are defined once and shared with the natural-language layer (FR-S5, FR-S7).

## Decision

1. **The main route takes structured filters** (`POST /query`): metric, users, time range, timezone, aggregation, grouping, ordering and limit. The server turns them into parameterised SQL against the curated tables (the semantic layer when it exists), and runs it on Trino.
2. **A read-only SQL route (`POST /sql`) is optional.** It is built only if time allows, and it goes through the same SQL validator the natural-language layer needs.
3. **Service: Python with FastAPI**, the `trino` client, pydantic for the request models. One service, which later also carries the natural-language route.
4. **Safety does not depend on the code alone.** The endpoint connects to Trino with an identity that can only read, and the server enforces a query timeout and a row limit.

## Options considered

### Shape of the query

| Option | For | Against |
|---|---|---|
| **A. Raw SQL** (`POST /query {"sql": ...}`) | Trivial to build; the natural-language layer produces SQL anyway; maximum flexibility | Large attack surface, so SQL must be parsed and restricted; the client must know the tables; the quality rules (suspect, duplicates, local time) rest on every caller |
| **B. Structured filters** | Safe by construction (the server writes the SQL with bound parameters); quality rules applied in one place; matches FR-E2 directly | Less expressive; a new kind of question can need a new field |
| **C. Named metrics** (`GET /metrics/resting_hr?...`) | Most governed; lines up with the semantic layer | Answers only what has been defined |
| **D. B plus read-only SQL** | Covers both needs | Two surfaces to protect and document |

### Service

| Option | For | Against |
|---|---|---|
| **Python + FastAPI** | OpenAPI generated for free (FR-E6); request validation with pydantic; same language as the rest of the repo; carries the NL route later | One more service in the stack |
| Flask | Smaller | No generated API documentation or built-in validation |
| Trino's own HTTP protocol, no service | Nothing to build | No limits, errors or quality rules of our own; users get engine-level access |
| Java or Node service | Mature options | A second language in the repo, no gain here |

## Why this

1. **Structured filters keep the rules in one place.** Excluding suspect readings, counting duplicates once, and resolving "day" and "week" in the user's timezone are written once on the server (FR-S5, FR-S7), not left to each caller.
2. **It is safe by default.** No client-supplied SQL on the main route means no SQL injection surface and no need to trust a validator for ordinary use.
3. **SQL is still available without being the default.** The natural-language layer needs a validator for generated SQL in any case (FR-N3). The same validator makes the optional SQL route cheap, which is why D is the target and B the starting point.
4. **FastAPI** gives the documentation, validation and typing the requirements ask for with the least code.

## Consequences

- Percentiles and grouping by day, week or month in the user's timezone are written in SQL (`date_trunc` with `AT TIME ZONE`), not in Python. This is the part of B that takes the most work.
- The structured vocabulary (metrics, filters, groupings) is a contract of its own and is documented in the OpenAPI schema. Adding a field is a minor change.
- The response includes the SQL that ran, so the same answer can be reproduced and reviewed.
- A read-only Trino identity needs Trino access control, which is not set up yet. Until then the endpoint is the only door for users, and the read-only guarantee relies on the server code plus the row limit and timeout. This closes with the governance work.
- Filters and SQL parameters are bound, never concatenated.

- **The endpoint reads the curated layer** (ADR 0005): events are already de-duplicated, hold only readings that passed the contract's rules and have the errors that follow from the row corrected. The caller chooses the `layer`: `curated` (default), `quarantine` (the readings no rule could fix, with `reason` as a grouping to see why) or `all`. **The raw layer is not offered**: it has none of the rules applied (copies, no corrected value, no local time), so the same filters would give different answers and the single definition of the metrics (FR-S5, FR-S7) would be lost; it is for engineers, through the query engine. Unknown request fields are rejected rather than ignored, so a retired parameter cannot silently change an answer.
- Dates are interpreted in each user's local time, from the offset the device reported with the event (contract: `tz_offset_min`), not from a named timezone chosen by the caller. A per-request timezone is a later addition.
- Trino is queried with a fixed UTC session and a run-time limit per query; a query over the limit becomes a 504, distinct from other failures (FR-E5). Trino's own error text stays in the log.

## Dissent

The devil's-advocate role argues for **raw SQL only (A)**: it is the shortest path, the natural-language layer needs the validator anyway, and structured filters invent a small query language that will always lag behind the questions people ask. It is right that B can feel limiting. We accept that because the reference questions are all aggregations over metric, user and time, which B covers, and because B is the only option where the quality rules cannot be bypassed by a caller.

## What would change this decision

- The reference questions need something the filters cannot express, and adding fields is not enough: promote the read-only SQL route from optional to main, over the semantic layer.
- Time runs out: ship B with a fixed set of fields and drop the SQL route.
- The endpoint's p95 latency misses FR-E8 because of Trino start-up or a cold cache: add a small result cache, then revisit the engine (ADR 0002).

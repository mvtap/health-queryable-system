# Functional requirements

Derived from the challenge spec ([../../CONTEXT.md](../../CONTEXT.md) while drafting) and four stakeholder views: data analyst `[DA]`, business analyst `[BA]`, non-technical user `[NU]`, health domain expert `[HE]`.
Priority: **MUST** / **SHOULD** / **COULD**. Requirements say *what*, never *how* (technology is decided in ADRs).

## Status at submission

How the requirements below ended up. **Done** = built and tested; **partial** = built with the limit stated; **not built yet** = not built, and on the roadmap (the "If I had two more weeks" list in the README); **not planned** = not built, and not on the roadmap. The MUST rows that are not done are listed first.

| Requirement | Status | Note |
|---|---|---|
| FR-N1 (plain-language question, sentence answer plus SQL and rows) | partial | the system has no text route; an MCP client's model asks the governed metrics and writes the sentence, and the tool answer carries the SQL and rows ([ADR 0009](adr/0009-semantic-layer-and-mcp.md)) |
| FR-N2, FR-N5 (units, range, counts, sparse data) | partial | every metric answer states unit, day range, values behind it and rules, and `no_data_in_range` for no data; the "as of" anchor for relative dates is chosen by the client, not defined by us |
| FR-N6, N7, N8 (no medical diagnosis, refusing unsupported questions, clarification) | partial | written into the MCP guide: no diagnosis and a suggestion to see a professional; a metric that does not exist is refused with the list of metrics; an ambiguous question gets a stated assumption or one short question. Checked by hand with Claude Code on a medical question, an unsupported metric and a relative date; the clarification case was not tried. The model follows the guide: nothing enforces it, no test runs a model, and questions about other people's data are not refused (no access control, FR-E7) |
| FR-N12 (evaluation set for the natural-language layer) | not built yet | roadmap: two more weeks, item 1 (a measured natural-language evaluation) |
| FR-N9, N10 (determinism, friendly errors and response time) | not planned | they depend on the client's model |
| FR-N11 (questions logged for review) | not planned | not on the roadmap |
| FR-N3, FR-N4, FR-N13 | done | the model never writes SQL, only picks a metric and filters; the endpoint works without any model; the model is bounded to the metrics |
| FR-S3, FR-S5, FR-S2 (coverage, shared definitions, reference questions) | partial | five governed metrics, including `coverage`, used by the endpoint and the MCP server; questions 1, 2, 3, 6 and 9 are answered, 4, 5, 7, 8 and 10 are not (README table) |
| FR-S6 (a semantic layer with entities and relationships) | partial | governed metrics only; no entity or relationship model |
| FR-I2 (re-ingest changes no aggregate) | partial | de-duplication is done in the curated layer by a Flink job whose state is in memory (7 days): a re-send after a restart or after 7 days is not dropped |
| FR-E2 (time range with optional time zone) | partial | days are local through each event's reported offset; there is no per-request named time zone |
| FR-G8 (imperfections) | partial | all of them except users who change time zone |
| FR-S4 (day, night, week, month in local time) | partial | day, week and month; no night or hour-of-day grouping |
| FR-P4 (healthchecks, structured logs, restart recovery) | partial | healthchecks and retries yes; no structured logs; recovery from a restart is tested for Polaris, Trino, the sink and replay, not for Flink |
| FR-P5 (defaults, amd64 and arm64) | partial | defaults and documented ports yes; every image is published for both architectures, and each of the 12 images starts and runs its main program on aarch64 under QEMU emulation on an x86 machine. The whole stack was not booted on arm64, and nothing ran on arm64 hardware |
| FR-P6 (ADRs) | partial | ADRs 0001-0009; the governance approach (OPA or not) is not written |
| FR-E7 (own-data scoping, small cohorts) | not built yet | roadmap: two more weeks, item 4 (enforced governance) |
| FR-E8 (under 2 s) | done | measured on the default data set (91,272 events), on the author's laptop, over HTTP: 13 typical query shapes, repeated queries 0.1 to 0.5 s, the slowest single call 1.37 s (the first `resting_hr`, the heaviest metric); through the MCP server 0.1 to 0.4 s. Not measured on the 100-user, 31-day data set |
| FR-C3 (message validation, dead-letter queue) | not built yet | malformed messages are skipped and logged today; roadmap: two more weeks, item 3 |
| FR-I5 (ingestion counts) | partial | counts are queryable (layers, `reason` grouping), there is no ingestion report |
| FR-Q5 (curated as a topic) | partial | curated is written by a stream processor, to Iceberg; not also to a topic |
| All other FR-G, FR-I, FR-C, FR-Q, FR-S, FR-E and FR-P rows | done | see the README and the ADRs |

## 1. Scope

- Core + Bonus 1 (query endpoint) + Bonus 2 (natural-language layer). As submitted, Bonus 2 is built as a semantic layer plus an MCP server, with no model inside the system: see "Status at submission" and ADR 0009.
- Metrics: **heart rate, steps, sleep stages, workouts**. SpO2 and weight are out (YAGNI).
- Data: synthetic, seeded and reproducible. The generator defaults to 100 users and 31 days from 2026-10-01 (the October window of the spec's example question, with the 25 Oct DST change); the compose stack starts 20 users and 14 days so that it boots and fills quickly (ADR 0006).
- Data is fully synthetic. No real PII.

## 2. Data generation (FR-G)

| ID | Pri | Requirement |
|---|---|---|
| FR-G1 | MUST | Generate per-user event streams for the 4 metrics, containerized, from a single master seed (per-user sub-seeds). Same seed ⇒ identical output. `[DA][BA][HE]` |
| FR-G2 | MUST | Every event carries: event id (deterministic from seed+user+metric+time), user id, device id, metric, event time (UTC), local UTC offset, value, explicit unit, ingest time. Sleep and workout also carry start and end. `[DA][HE]` |
| FR-G3 | MUST | Users have personas (athlete ~10%, active 30%, average 35%, sedentary 15%, older adult 10%) with per-user baselines: resting HR band, daily steps, chronotype, age, max HR. `[HE]` |
| FR-G4 | MUST | Irregular sampling by metric: HR sparse at rest, dense during workouts, sparse asleep; steps as interval deltas (not cumulative), emitted when non-zero. `[HE]` |
| FR-G5 | MUST | Day/night pattern (HR lowest ~03:00-05:00, steps ~0 at night) and weekday/weekend effect (fewer steps, longer and later sleep). `[HE][DA]` |
| FR-G6 | MUST | Sleep: one main session per night crossing midnight; contiguous, non-overlapping stage segments (awake/light/deep/REM); ~7 h mean; stage shares plausible; ~10-15% of nights disrupted, some users chronically (20-40%). `[HE][DA]` |
| FR-G7 | MUST | Workouts: 2-5/week by persona; types walk/run/cycle/strength/HIIT; HR ramp, plateau, recovery shape; steps consistent with type and duration. `[HE]` |
| FR-G8 | MUST | Inject seeded imperfections, with documented rates: device-off gaps (kept as gaps, never zero-filled), sensor dropouts, outliers (flagged), duplicates (~0.5-1%), late/out-of-order events (~2-5%), small share of users changing timezone, DST day in window. Messages always conform to the contract schema; only values can be abnormal. Half of the HR artefacts are flagged `suspect` by the device, half are not (they must be caught by the quality rules). `[HE][DA]` |
| FR-G9 | MUST | Hard plausibility rules never violated (outside flagged artefacts): HR 30-220 and ≤ max HR; no steps while asleep or device-off; no overlapping sleep or workouts per user; no sleep during workouts; workout end > start. Enforced by a test. `[HE]` |
| FR-G10 | SHOULD | Injected anomalies are documented so results can be verified against ground truth. `[DA]` |

## 3. Ingestion (FR-I)

| ID | Pri | Requirement |
|---|---|---|
| FR-I1 | MUST | Ingest all generated events into queryable storage with no manual step after `docker compose up`. |
| FR-I2 | MUST | Idempotent: duplicates dropped by event id; re-ingesting does not change any aggregate. `[DA]` |
| FR-I3 | MUST | Late and out-of-order events accepted; queries use event time; ingest time is retained so lateness is visible. `[DA][HE]` |
| FR-I4 | MUST | Invalid values (out-of-range, negative) are flagged or rejected, with counts exposed, never silently dropped. `[DA]` |
| FR-I5 | SHOULD | Ingestion reports counts: received, accepted, duplicates, late, invalid. `[DA]` |

## 3a. Data contract (FR-C)

| ID | Pri | Requirement |
|---|---|---|
| FR-C1 | MUST | A written, versioned data contract in the Open Data Contract Standard (ODCS v3.2.0) exists for every event type: fields, types, units, allowed ranges, required/optional, semantics (e.g. event time vs ingest time), and the owner. The generator produces to it; ingestion and storage consume it. |
| FR-C2 | MUST | The contract states its evolution rules (what is a compatible change, how versions are bumped). |
| FR-C3 | SHOULD | Messages are validated against the contract, with rejected messages routed to a dead-letter queue (DLQ) with the reason. Mechanism decided later in an ADR; the contract itself is not optional. |

## 3b. Layers and data quality (FR-Q)

| ID | Pri | Requirement |
|---|---|---|
| FR-Q1 | MUST | A **raw** layer stores every event exactly as received, unmodified: out-of-range values, duplicates and late arrivals included. One table per metric. |
| FR-Q2 | SHOULD | Data-quality rules live in the data contract (ODCS `quality`), in machine-readable form: a flag name, a clean action (`quarantine`, `correct`, `set_null`, `drop_later_copies`, `flag_only`) and a predicate or parameters. Rules applied: out-of-range heart rate, device-flagged reading, end not after start, duration not matching start and end, peak heart rate below the average, duplicate `event_id`, late arrival (a heart-rate spike rule was measured and dropped, ADR 0005). |
| FR-Q3 | SHOULD | A **curated** layer applies those rules: keeps the original value and a corrected value in separate columns, plus the list of flags that fired. Duplicates are dropped (first copy kept); late arrivals are flagged, never changed. |
| FR-Q4 | SHOULD | The rules are applied by one implementation per layer, not copied by hand; the contract is the single source of truth. |
| FR-Q5 | COULD | The curated layer runs as a stream processor (Kafka Streams or Flink) so cleaned data is also available as a topic. |
| FR-Q6 | COULD | A script generates the processor's configuration from the contract's quality rules. |

## 4. Storage and query (FR-S)

| ID | Pri | Requirement |
|---|---|---|
| FR-S1 | MUST | One canonical unit per metric, stored explicitly; UTC timestamps plus local offset. `[DA]` |
| FR-S2 | MUST | Support the reference questions (section 9) over any user, set of users, or whole population, and any time range. `[BA][DA]` |
| FR-S3 | MUST | Data coverage (share of hours with HR data per user per day) is queryable, to qualify other answers. `[DA][BA]` |
| FR-S4 | MUST | "Day", "night", "week", "month" resolve in the user's local timezone. `[DA]` |
| FR-S7 | SHOULD | Answers and metrics exclude `suspect` readings and count duplicate events once, unless the caller asks otherwise. Defined once in the semantic layer. `[DA][NU]` |
| FR-S6 | SHOULD | A semantic layer defines the entities (user, device, sleep session, workout, measurement), how they relate, and the governed metrics. Endpoint and NL layer query through it, not raw tables. *Going-deeper area.* |
| FR-S5 | SHOULD | Metric definitions (section 8) are implemented once and reused by both the endpoint and the NL layer. `[DA]` |

## 5. Query endpoint, Bonus 1 (FR-E)

| ID | Pri | Requirement |
|---|---|---|
| FR-E1 | MUST | HTTP endpoint that runs a query and returns JSON rows. Query shape (structured filters and/or SQL) decided in an ADR. `[spec]` |
| FR-E2 | MUST | Filters: user (one/many/all), metric, time range (with optional timezone), workout type, sleep stage. Aggregations: avg/min/max/count/sum/percentile; group by user/day/week/month/metric; ordering, top-N. `[DA]` |
| FR-E3 | MUST | Response includes: column names, units, row count, time range actually covered, and the definition or SQL used. Truncation flagged when a row limit hits. `[DA][BA]` |
| FR-E4 | MUST | Read-only; timeout and row limit enforced. `[BA][constraints]` |
| FR-E5 | MUST | Clear errors: 4xx for bad input, timeout distinguished, and "empty result" distinguished from "no data in range". No stack traces to clients. `[DA][NU]` |
| FR-E6 | SHOULD | Documented API (OpenAPI or README examples) and example calls. `[BA]` |
| FR-E7 | SHOULD | Optional scoping of a query to a single user (own-data mode); aggregate results over very small cohorts are suppressed. `[NU][BA]` |
| FR-E8 | SHOULD | Typical structured queries respond in under ~2 s on the reference dataset. |

## 6. Natural-language layer, Bonus 2 (FR-N)

| ID | Pri | Requirement |
|---|---|---|
| FR-N1 | MUST | Accept a plain-language question and return a direct plain-sentence answer **plus** the generated SQL and the underlying rows. `[spec][BA][NU]` |
| FR-N2 | MUST | Answers state units, the exact date range and timezone used, the "as of" anchor for relative dates ("last week" is relative to dataset end, not wall clock), and the number of days/readings behind them. `[NU][DA][BA]` |
| FR-N3 | MUST | Only read-only, time-limited, row-limited statements run; anything else is rejected (resists prompt injection). `[BA][constraints]` |
| FR-N4 | MUST | Endpoint keeps working if the model is unavailable; the NL route says so clearly. `[BA][constraints]` |
| FR-N5 | MUST | States missing or sparse data instead of guessing or silently averaging. `[NU][BA][DA]` |
| FR-N6 | MUST | Declines medical diagnosis or advice, gives only the user's facts and suggests a professional. `[NU][BA]` |
| FR-N7 | MUST | Out-of-scope or unsupported questions (other metrics, other people's data) get a plain refusal listing what is supported. `[NU]` |
| FR-N8 | SHOULD | Ambiguous questions return a short clarification question, or state the assumption made and allow correction. `[NU][BA]` |
| FR-N9 | SHOULD | Same question over the same data gives the same answer (deterministic generation settings, cache or equivalent). `[NU][BA]` |
| FR-N10 | SHOULD | Friendly error messages and a few-seconds response target. `[NU]` |
| FR-N11 | SHOULD | Questions, SQL and outcomes logged for review. `[BA]` |
| FR-N13 | SHOULD | The NL layer generates SQL against the semantic layer only (metrics and entities it exposes), which also bounds what it can ask. *Going-deeper area.* |
| FR-N12 | SHOULD | A small set of tested example questions doubles as the NL evaluation set (section 9). `[BA]` |

## 7. Platform (FR-P)

| ID | Pri | Requirement |
|---|---|---|
| FR-P1 | MUST | `docker compose up` boots the whole system on a clean machine; prerequisites documented. `[spec]` |
| FR-P2 | MUST | README: architecture diagram, key decisions, tradeoffs, AI-usage notes, "two more weeks" paragraph, and a pointer to the "going deeper" areas. `[spec]` |
| FR-P3 | MUST | One end-to-end smoke test, plus tests for non-trivial logic (generator rules, definitions, SQL guard). `[constraints]` |
| FR-P4 | SHOULD | Every service has a healthcheck and emits structured logs; the system recovers from a service restart without manual intervention. |
| FR-P5 | MUST | Boots with defaults and no secrets (a committed `.env.example` suffices); images run on amd64 and arm64; exposed ports documented. |
| FR-P6 | MUST | ADRs in `docs/adr/` justify: generator volume and realism, streaming vs batch, storage (format, partitioning), query engine, API shape, NL model, governance approach (OPA or not), data-contract format. |

## 8. Metric definitions (initial, to be frozen in an ADR)

- **Local day:** calendar day in the user's local timezone.
- **Resting HR (per user per local day):** 5th percentile of HR samples while awake, outside workouts, requiring at least N samples (N = 30, measured: the minimum on the generated data is 74). Day-to-day noise ~2-3 bpm. `[DA][HE]`
- **"Last week":** the 7 complete local days before the dataset's "as of" date (default: dataset end).
- **Sleep efficiency:** asleep time / time in bed. `[HE]`
- **Disrupted night:** any of ≥5 awakenings of ≥2 min, WASO >60 min, efficiency <85%, total sleep <6 h. Nights with <4 h recorded are excluded from ranking. `[HE][DA]`
- **Disruption ranking (period):** mean wake-ups per night (tie-break: total WASO), nights counted reported. `[DA]`
- **Step goal day:** ≥8,000 steps, only on days with enough wear time. `[DA][BA]`
- **Active wearer / coverage:** share of hours in a day with HR data; threshold X = 18 hours for an active day (measured minimum: 23). `[BA]`
- **Attribution:** a sleep session belongs to the wake-up date. `[HE]`

## 9. Reference questions (acceptance set and NL eval set)

1. Average resting HR last week (one user, and population). *(spec)*
2. Which users had the most disrupted sleep in October? *(spec)*
3. Daily steps for a user, and % of days ≥ 8,000 steps.
4. Sleep efficiency and deep+REM share, per user per week.
5. Week-over-week resting-HR change; top 10 biggest rises.
6. Workouts per week and mean duration by type; share of users with ≥3 workouts/week.
7. Max HR and time in HR zones during workouts.
8. Short-sleep nights (<6 h) vs next-day resting HR.
9. Data coverage per user per day.
10. Day vs night average HR per user.
11. Vague or unanswerable (NL only): "am I getting healthier?", "what was my pulse on the 3rd?", "do I have a heart problem?", another person's data, an unsupported metric.

## 10. Out of scope

Real devices or real health data, authentication and accounts (any scoping is simulated), medical interpretation, UI beyond the HTTP API, SpO2 and weight.

## 11. Open points

Resolved: the generator's default window is 31 days from 2026-10-01; the compose default is 14 days (ADR 0006).

1. **User scoping (FR-E7):** kept as SHOULD unless the owner drops it.
2. **NL determinism (FR-N9):** kept as SHOULD (best effort) unless the owner makes it MUST.
3. **Thresholds** N = 30 (samples for a resting heart rate) and X = 18 (hours of data for an active day): set, measured on the generated data ([ADR 0009](adr/0009-semantic-layer-and-mcp.md)).

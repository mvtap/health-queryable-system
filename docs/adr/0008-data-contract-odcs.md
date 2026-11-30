# ADR 0008: The data contract is written in ODCS, with our own metadata for cleaning actions

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** project owner, with input from the data-architect, governance and devil's-advocate roles

## Context

The system needs one written description of the events that the generator, the tests, the table definitions, the cleaning job and the governance work all share (the data-contract requirements). Beyond types, it has to carry classification labels, quality rules, a latency commitment, and governance hooks. Constraints (`CONSTRAINTS.md`): open source, maintained, and understandable without our own tooling.

## Decision

1. **The contract is one YAML file, `contracts/health_events.odcs.yaml`, in the Open Data Contract Standard v3.2.0** (Bitol, Apache-2.0). One object per metric; the shared envelope properties are written once with YAML anchors (`&p_event_id`, `*p_event_id`), which is plain YAML, not ODCS.
2. **What we use from ODCS:** fundamentals, `schema` with typed properties, enums and `logicalTypeOptions`, `classification`, `criticalDataElement`, `primaryKey`, `quality` rules, `slaProperties`, `customProperties`. Skipped: `servers`, `roles`, `team`, `support`, `pricing`.
3. **ODCS has no standard way to say what to do when a rule fails.** Its quality rules say what to check, not what to do about a failing row. The cleaning metadata is therefore our own extension, in `customProperties` of each rule: `dqFlag`, `cleanAction` (`quarantine`, `correct`, `set_null`, `drop_later_copies`, `flag_only`), `predicate`, `set`, `lateAfterSeconds`. Another ODCS tool will read these as opaque properties and ignore them.
4. **Only the rules that carry this metadata are applied.** A rule without it (for example `hr_spike`, kept as documentation after it flagged too many valid readings, ADR 0005) is not applied by anything.
5. **The contract drives the code.** `contracts/generate.py` reads the contract and writes the raw and curated table definitions and the Flink job. The generator test fails if a generated file is out of date.
6. **The contract is checked against the standard.** The unmodified ODCS JSON Schema, version 3.2.0, is vendored in `contracts/vendor/` and the test validates the contract against it. Every generated event is checked against the contract with a small checker we wrote, because ODCS describes datasets, not message validation (for example "no unknown fields").

## Options considered

Licence and activity were checked with the GitHub API when this record was written.

| Option | For | Against |
|---|---|---|
| **ODCS** (Apache-2.0, v3.2.0 released 8 Sep 2026, last push 17 Nov 2026) | A standard with classification, quality, SLA and custom properties in one document; an official JSON Schema to validate against; readable YAML | No standard failure action, so we extend it; no per-message validation; one more thing to learn |
| Data Contract Specification, datacontract.com (MIT, v1.2.0 released 5 Jul 2025) | Similar scope, YAML | Deprecated by its own maintainers in favour of ODCS (notice in its README); supported in their CLI until the end of 2026 |
| Plain JSON Schema | Validates messages directly, widely supported | Types and ranges only: no classification, quality rules with a severity, SLA or ownership; those would need our own vocabulary |
| Avro schema with a schema registry | Compact messages; compatibility checks built into the registry | Another service to run; our messages are JSON; no place for classification or quality rules except custom attributes |
| dbt contracts and tests | Familiar to analytics engineers; tests next to models | Describes tables inside a warehouse run by dbt, which we do not have; does not describe the event stream |
| Great Expectations or Soda checks | Rich checks and reports at the dataset level | Check suites, not a contract: no schema, classification or SLA; the checks would still need a home for the rule list that generates our job |

## Why this

1. **One document for what the other options split.** Types, classification, quality rules, latency and ownership live together, and the same file produces the tables and the job.
2. **A standard can be checked.** The test validates the contract against the official schema, so the file cannot drift into something only we understand.
3. **The extension is small and explicit.** The cleaning vocabulary is five properties with a documented meaning (`contracts/README.md`), a test that checks them (every rule with a `cleanAction` has a `dqFlag`; a `correct` rule has `set` and `predicate`; the `predicate` rendered for Trino appears in the rule's `query`) and a generator that fails on anything it cannot render.

## Consequences

- **The cleaning actions are ours.** A tool that reads ODCS will not apply them; it will see the rules and the custom properties and nothing more. If ODCS later defines a failure action, we move to it and keep a migration note.
- **Rules without metadata do nothing.** The contract can hold rules that look enforced and are not. `hr_spike` is marked "NOT APPLIED" in its text for this reason; the README lists which rules apply.
- **Predicates are SQL we render per dialect.** `SECONDS_BETWEEN(a, b)` is our placeholder, translated for Flink and Trino by the generator; any other function would need the generator extended.
- **Anchors need tool support.** Some YAML consumers reject aliases; the README says to expand them if so.
- **Per-message validation is not done by the contract.** The test checks the producer; validation of each message with a dead-letter queue is roadmap (FR-C3). The Flink source ignores JSON that does not parse.
- **Compatibility checks are manual.** The README sets the rules for major and minor changes; automated checks are roadmap.
- **Generated files are committed** and checked by the test, so a contract change means regenerating and committing both.

## Dissent

The devil's-advocate role argues that **we adopted a standard and then bypassed it**: the part of the contract that does the work, the cleaning rules, lives in `customProperties` that no ODCS tool understands, so the standard gives us validation of the file's shape and a vocabulary for types and classification, while the behaviour is a home-grown format in standard clothing. A plain internal YAML, or the rule list in the job's own config, would be shorter and honest about it. It is right that the failure behaviour is ours. We still choose ODCS because the schema, classification, quality checks and SLA are the larger part of the document and are standard, because the extension is confined to named properties that a standard-aware tool ignores without breaking, and because the schema check keeps us from drifting further. The cost is that the "standard" label covers less than it seems, which the README and this record say.

## What would change this decision

- ODCS adds a standard way to express a failing rule's action: move `cleanAction` to it and drop the custom properties.
- A tool in the stack needs a different format (a schema registry with Avro or Protobuf for the stream): keep ODCS as the description and generate the registry schema from it, as the table definitions are today.
- The extension grows beyond the five properties, or a second consumer needs it: write it up as a separate small specification instead of leaving it in custom properties.

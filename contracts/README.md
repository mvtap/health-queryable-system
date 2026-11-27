# Data contract: health_events

## In plain words

This is the written agreement about what the wearable data looks like. The data is **synthetic: no real people**.

Four kinds of readings exist:

| Kind | What one record is |
|---|---|
| `heart_rate` | One heart-rate reading, in beats per minute. Frequent during a workout, rare at rest. |
| `steps` | Steps counted in a 5-minute chunk (not a running total). Empty chunks are skipped. |
| `sleep_stage` | One stretch of sleep in one stage (awake, light, deep, REM). A night is several stretches, and belongs to the day you wake up. |
| `workout` | One session (walk, run, cycle, strength, hiit): duration, average and highest heart rate, calories, distance. |

Questions you will be able to ask, for example: *What was my average resting heart rate last week? How was my sleep in October? How many workouts did I do this month?*

**Can I trust the numbers?**
- Each reading is counted once: re-sent copies are removed.
- Readings that look like a sensor fault are flagged `suspect` and left out of answers by default.
- Recent numbers can still change: a reading may arrive hours after it happened.
- Your day is worked out in your own time zone.

### Glossary

- **Suspect:** a reading that is probably a sensor fault (for example a heart rate of 0). Kept and flagged, never silently deleted.
- **Late arrival:** a reading that reaches the system hours after it happened (for example the watch synced late).
- **Pseudonymous id:** a code (`u0042`) instead of a name. It hides who you are but is not anonymous: whoever holds the mapping could find you.
- **Micro-batch:** data is saved in small groups every few minutes, not one by one.

## For engineers

`health_events.odcs.yaml` follows the [Open Data Contract Standard](https://github.com/bitol-io/open-data-contract-standard) v3.2.0 (Bitol, Apache-2.0). One object per metric; the stream carries one envelope and `attrs` holds the metric-specific fields.

### Who uses it

- **Generator** produces events that conform to it (owner and producer).
- **Test** (`generator/test_generate.py`) enforces it. Ingestion and storage will consume it; per-message validation with a dead-letter queue is FR-C3 (roadmap).
- **Semantic layer** builds its entities and metrics on it, using the classification and quality information.

### What we use from ODCS

| ODCS feature | Where | Why |
|---|---|---|
| Fundamentals (id, version, status, domain, description) | top of the YAML | identity, lifecycle, purpose and limits |
| `schema` with typed properties, enums, `logicalTypeOptions` | one object per metric | types, allowed values, ranges, patterns |
| `classification`, `criticalDataElement`, `primaryKey` | properties | governance: what is sensitive, what is the dedup key |
| `quality` (SQL and `text` rules) with `customProperties` | all objects | monitoring on the raw layer and cleaning rules for the validated layer (see below) |
| `slaProperties` (latency, minutes) | top | the 5-minute micro-batch commitment of storage |
| `customProperties` | `owner`, `minCohortSize`, `ownerKey` on `user_id` | governance hooks for own-data scoping and small cohorts (FR-E7) |

Skipped for now: `servers` (infra not decided), `roles`, `team`, `support`, `pricing`. ODCS describes datasets, not message validation, so most "no unknown fields" checks live in the test.

### Quality rules drive cleaning

Rules are written once, in the contract. Each cleaning rule carries machine-readable metadata in `customProperties`, so a script can turn them into processor configuration later (not built yet):

| Property | Meaning |
|---|---|
| `dqFlag` | Name added to the row's flags when the rule fires (`out_of_range`, `spike`, `duplicate`, `late`). |
| `cleanAction` | `set_null` (corrected value becomes null), `drop_later_copies` (keep the first), `flag_only` (never change). |
| `predicate` | SQL condition for stateless rules (the rule's `query` must contain it; the test checks). |
| `needsState`, `window`, `maxDeviationBpm`, `lateAfterSeconds` | Parameters for rules that need per-user history or a threshold. |

The raw layer is expected to violate these rules (they alert there); the validated layer must satisfy them. The generator sends schema-valid messages only, but half of its heart-rate artefacts are not flagged `suspect` by the device, so the rules have real work to do.

### Classification labels

`health` (measured values, special-category if real), `pseudonymous-id` (`user_id`, `device_id`), `quasi-identifier` (timestamps, `tz_offset_min`, `session_id`: they reveal routine and location), `internal` (technical fields). The labels describe the risk class the data would have **if it were real**. Every property, nested ones included, must carry one (the test checks).

### Rules

- **Identity:** `event_id` is a deterministic hash (user, metric, event time). A re-send has the same id and content and a later `ingest_ts`; keep the first copy.
- **Time:** all timestamps are ISO 8601 UTC (`YYYY-MM-DDTHH:MM:SSZ`). `event_ts` is when it was measured (start for sleep and workout); `ingest_ts` is when it was received. Local day = `event_ts` + `tz_offset_min` (east positive).
- **Quality:** `quality = suspect` marks known-bad readings; kept and flagged.

### Evolution

- **Compatible (same major, bump minor or patch):** add an optional property; add an enum value. Consumers must ignore unknown fields and values. Our test is stricter on purpose: it checks the producer.
- **Breaking (bump major, new file `health_events.v2.odcs.yaml`, new stream, `schema_version` becomes `"2"`):** remove or rename a property, change a type, unit or meaning, tighten **or loosen** a range, make a property required, move a property to a more sensitive classification.
- Old and new major versions run side by side for a stated deprecation window before the old one is retired.
- **To change the contract:** edit the YAML, bump `version`, run the test, add a changelog line with the date. Automated compatibility checks are roadmap.

### Reading the YAML: anchors

`&p_event_id` defines a reusable block, `*p_event_id` inserts it (plain YAML, not ODCS). The envelope properties are written once and reused in all four objects. If a tool rejects aliases, expand them into plain text.

### Verification

```bash
pip install jsonschema pyyaml   # test only
python generator/test_generate.py
# ok: 21284 events, 145 duplicates
```

It checks that the contract is valid ODCS v3.2.0 (against the vendored schema), that every generated event conforms to it (a small hand-written checker for types, enums, ranges, patterns, required and unknown fields), that every property is classified, and the `text` quality rules. `vendor/odcs-json-schema-v3.2.0.json` is the unmodified ODCS JSON Schema from the standard's repository (Apache-2.0).

## Changelog

- 1.1.0 (2026-11-27): quality rules for cleaning (`hr_out_of_range`, `hr_spike`, `duplicate_event_id`, `late_arrival`) with machine-readable metadata. Replaces `heart_rate_ok_in_range`.
- 1.0.0 (2026-11-27): initial. Classification on every property, descriptions, quality rules, `minCohortSize` and `ownerKey`.

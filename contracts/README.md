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

- **Suspect:** a reading that is probably a sensor fault (for example a heart rate of 0). Never silently deleted: it stays in the raw layer, and the curated layer moves it to quarantine, with the reason.
- **Quarantine:** the place for readings that failed a quality rule: impossible values, readings the device flagged, events whose duration or heart-rate figures contradict each other. Answers leave them out unless you ask for them.
- **Late arrival:** a reading that reaches the system hours after it happened (for example the watch synced late).
- **Pseudonymous id:** a code (`u0042`) instead of a name. It hides who you are but is not anonymous: whoever holds the mapping could find you.
- **Micro-batch:** data is saved in small groups every few minutes, not one by one.

## For engineers

`health_events.odcs.yaml` follows the [Open Data Contract Standard](https://github.com/bitol-io/open-data-contract-standard) v3.2.0 (Bitol, Apache-2.0). One object per metric; the stream carries one envelope and `attrs` holds the metric-specific fields.

### Who uses it

- **Generator** produces events that conform to it (owner and producer).
- **Test** (`generator/test_generate.py`) enforces it: valid ODCS, every generated event valid against it, generated files up to date, every column classified.
- **`contracts/generate.py`** generates the raw, curated and quarantine table definitions and the Flink job from it, so the columns and the cleaning rules are written once.
- **Not built yet:** per-message validation with a dead-letter queue (FR-C3) and a semantic layer that would build its entities and metrics on the classification and quality information.

### What we use from ODCS

| ODCS feature | Where | Why |
|---|---|---|
| Fundamentals (id, version, status, domain, description) | top of the YAML | identity, lifecycle, purpose and limits |
| `schema` with typed properties, enums, `logicalTypeOptions` | one object per metric | types, allowed values, ranges, patterns |
| `classification`, `criticalDataElement`, `primaryKey` | properties | governance: what is sensitive, what is the dedup key |
| `quality` (SQL and `text` rules) with `customProperties` | all objects | monitoring on the raw layer and cleaning rules for the curated layer (see below) |
| `slaProperties` (latency, minutes) | top | the 5-minute micro-batch commitment of storage |
| `customProperties` | `owner`, `minCohortSize`, `ownerKey` on `user_id` | declared for own-data scoping and small cohorts (FR-E7); nothing uses them yet |

Skipped for now: `servers` (infra not decided), `roles`, `team`, `support`, `pricing`. ODCS describes datasets, not message validation, so most "no unknown fields" checks live in the test.

### Quality rules drive cleaning

Rules are written once, in the contract. Each cleaning rule carries machine-readable metadata in `customProperties`, and `contracts/generate.py` turns them into the curated table definitions and the Flink job that applies them (`scripts/generate-from-contract.sh`; the contract test fails if the generated files are stale):

| Property | Meaning |
|---|---|
| `dqFlag` | Name added to the row's flags when the rule fires (`out_of_range`, `device_suspect`, `bad_interval`, `duration_corrected`, `hr_swapped`, `duplicate`, `late`). |
| `cleanAction` | `quarantine` (the row goes to the quarantine table, not to curated), `correct` (the row stays; the columns listed in `set` get the given expressions), `set_null` (the row stays, its corrected value is null; defined, no rule uses it), `drop_later_copies` (keep the first copy), `flag_only` (never change). |
| `predicate` | SQL condition that is true when the row **violates** the rule (stateless rules). Portable SQL plus `SECONDS_BETWEEN(a, b)`, which the generator renders per dialect; the rule's `query` (Trino SQL, for monitoring the raw layer) must be the same condition, and the test checks. |
| `set` | For `correct`: a mapping from the column to correct (`value`, or `attrs.<field>`) to the expression that gives its corrected value. Expressions use only other fields of the same row. |
| `lateAfterSeconds` | Threshold of the late-arrival rule. |

**Correct or quarantine?** A row is corrected only when the right value follows from the row itself; otherwise it goes to quarantine, and a measurement is never invented. A duration that disagrees with the start and end times is recomputed from them; a peak heart rate below the average means the two were swapped, so they are swapped back; an end before the start cannot be fixed (nothing says which time is wrong), and neither can a heart rate of 255, so those rows are quarantined.

| Rule | Applies to | Breaks when | What happens |
|---|---|---|---|
| `hr_out_of_range` | heart rate | value outside 30-220 bpm | quarantine |
| `device_suspect` | all | the device flagged the reading | quarantine |
| `bad_interval` | sleep, workout | the end is not after the start | quarantine |
| `value_is_duration` | sleep, workout | `value` is not the seconds between start and end | `value` recomputed, flag `duration_corrected` (the reported number stays in `value_raw`) |
| `workout_hr_order` | workout | `max_hr` below `avg_hr` | the two swapped back, flag `hr_swapped` |
| `duplicate_event_id` | all | an `event_id` seen before | later copies dropped |
| `late_arrival` | all | arrived over an hour after it was measured | kept, flag `late` |

The generator breaks these rules on purpose, in schema-valid ways and at small rates (`--violations`, a multiplier; 0 turns it off), so the rules have real work to do. It never breaks the schema: a message that does not fit it would be a delivery problem, not a data-quality one.

The raw layer is expected to violate these rules (they alert there); the curated layer must satisfy them: a row that violates a `quarantine` rule is not in curated, it is in the quarantine table with the rules that fired (and still in raw). The generator sends schema-valid messages only, but half of its heart-rate artefacts are not flagged `suspect` by the device, so the rules have real work to do.

### Classification labels

`health` (measured values, special-category if real), `pseudonymous-id` (`user_id`, `device_id`), `quasi-identifier` (timestamps, `tz_offset_min`, `session_id`: they reveal routine and location), `internal` (technical fields). The labels describe the risk class the data would have **if it were real**. Every property, nested ones included, must carry one (the test checks).

### Rules

- **Identity:** `event_id` is a deterministic hash (user, metric, event time). A re-send has the same id and content and a later `ingest_ts`; keep the first copy.
- **Time:** all timestamps are ISO 8601 UTC (`YYYY-MM-DDTHH:MM:SSZ`). `event_ts` is when it was measured (start for sleep and workout); `ingest_ts` is when it was received. Local day = `event_ts` + `tz_offset_min` (east positive).
- **Quality:** `quality = suspect` marks known-bad readings; kept in raw, quarantined in curated.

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
# ok: 21169 events, 156 duplicates
```

It checks that the contract is valid ODCS v3.2.0 (against the vendored schema), that every generated event conforms to it (a small hand-written checker for types, enums, ranges, patterns, required and unknown fields), that every property is classified, and the `text` quality rules. `vendor/odcs-json-schema-v3.2.0.json` is the unmodified ODCS JSON Schema from the standard's repository (Apache-2.0).

## Changelog

- 1.4.0 (2026-11-29): new cleaning action `correct` (with `set`). `value_is_duration` (sleep and workout) now recomputes `value` instead of quarantining, `workout_hr_order` swaps the two heart-rate figures back, and the new shared `bad_interval` quarantines an end that is not after the start. The generator violates these rules on purpose (`--violations`).
- 1.3.0 (2026-11-29): new cleaning action `quarantine`: rows that break `hr_out_of_range`, the new `device_suspect`, or `sleep_value_is_duration`, `workout_value_is_duration` and `workout_hr_order` (now machine-readable predicates, were text) go to quarantine instead of curated. `set_null` stays defined but no rule uses it yet.
- 1.2.0 (2026-11-29): `hr_spike` is documentation only: measured on the generator's data, the median-of-previous-readings version flagged 1707 of 47902 readings and about 1590 were valid (workout starts and recovery), so it is not applied. Table definitions and the curation job are now generated from the contract (`contracts/generate.py`).
- 1.1.0 (2026-11-27): quality rules for cleaning (`hr_out_of_range`, `hr_spike`, `duplicate_event_id`, `late_arrival`) with machine-readable metadata. Replaces `heart_rate_ok_in_range`.
- 1.0.0 (2026-11-27): initial. Classification on every property, descriptions, quality rules, `minCohortSize` and `ownerKey`.

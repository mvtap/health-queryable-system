# ADR 0006: Synthetic data: a small default volume, a seeded generator with documented imperfections

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** project owner, with input from the data-architect, senior-data-engineer, governance and devil's-advocate roles

## Context

The assignment says: "Volume, sampling rate, and realism are your call — pick something defensible and justify it." The data is the input of every other component, so three things are decided together: how much of it the default start produces, how closely it follows real wearable data, and how it reaches the pipeline.

Two pressures pull apart. The evaluator runs `docker compose up` once on a clean machine, and the data volume sets how long until there is something to query and how much memory the stack needs (about 5.6 GB at rest with the default data set, README). The pipeline, on the other hand, is only convincing if the data contains the problems it claims to handle: duplicates, late arrivals, impossible values, gaps.

## Decision

1. **Two defaults, on purpose.** The generator's own defaults are `--users 100 --days 31`. The compose stack overrides them to `GEN_USERS=20`, `GEN_DAYS=14` (`.env.example`), which gives about 91,000 events. The larger run is one flag away (`scripts/demo.sh --users 100 --days 31`, on a fresh volume).
2. **Four metrics with irregular sampling:** heart rate (sparse at rest and asleep, dense in workouts), steps (5-minute interval counts, only when above zero and awake), sleep stages (contiguous segments in cycles of about 90 minutes) and workout summaries (walk, run, cycle, strength, hiit).
3. **Five personas** with weights (athlete 10%, active 30%, average 35%, sedentary 15%, older 10%), each with a resting heart rate, daily steps and workouts per week, and per-user age, maximum heart rate, chronotype and sleep need. Users live in Lisbon, Berlin or London time, and the events carry the local UTC offset. Sleep is longer and later at weekends; some users have chronically disrupted nights.
4. **Imperfections are injected at fixed rates, in the generator, from the seed:**

   | Imperfection | How it is made |
   |---|---|
   | Device off | whole days (1.5% chance per day to start, a quarter of them last 2-3 days) and charging windows of 20-60 minutes on about half of the days; kept as gaps, never zero-filled |
   | Sensor dropout | 1% of heart-rate samples are not emitted |
   | Artefacts | 0.3% of heart-rate samples become 0, 255 or the true value plus 60; the device marks half of them `suspect`, the other half look valid and must be caught by the contract's rules |
   | Re-send | 0.7% of events are emitted twice, same `event_id`, later `ingest_ts` |
   | Late arrival | 3% of events get a delay with a median of 30 minutes (capped at 48 hours); the rest 5-120 seconds |
   | Broken consistency (`--violations`, a multiplier, 0 turns it off) | a duration that is not end minus start, an end before the start, and for workouts the peak and average heart rate swapped; always schema-valid |

5. **Same seed, same output.** Each user has its own random stream (`seed:user_id`). `--violations` uses a separate stream, so switching it on or off does not change which events exist (the test checks the event ids are identical).
6. **One-shot replay.** The `replay` container runs the generator, sends the events to Kafka keyed by `user_id` (one user, one partition, one order), and writes a marker to a volume so a restart does not send them again. `down -v` removes the marker with the data.

## Options considered

Size:

| Option | For | Against |
|---|---|---|
| **Small default (20 users, 14 days, about 91,000 events), larger on request** | Boots and fills in a short time on a modest machine; every imperfection occurs often enough to see; the full-size run is available | Too small to show anything about scale; partition pruning and small-file effects cannot be seen |
| Generator defaults as the stack default (100 users, 31 days) | Closer to a population; the window includes the DST change | The evaluator waits longer on the first start and the stack holds more data in memory |
| Large (thousands of users, months) | Exercises scale | The generator holds all events in memory before writing (a comment in `generate.py` says about 1 million is fine); not run in this project; no benefit for the questions asked |

Delivery:

| Option | For | Against |
|---|---|---|
| **Generate at start and replay once into Kafka** | No data in the repository; same code path as a live producer (keyed by user); deterministic; one start command | A one-shot backfill (`scripts/device.sh` adds a paced device, a new user, to a running stack), not a live stream; ingest timestamps are simulated, not real arrival times |
| Commit a generated file and load it | No generation at start | Large file in the repository; hides how the data was made |
| A generator that keeps emitting | Closer to a live system | A moving target for tests and for the evaluator's results; the replay is enough for the pipeline to be exercised |

Realism:

| Option | For | Against |
|---|---|---|
| **Personas plus physiological shapes (day and night, workout ramp and recovery, sleep cycles)** | Answers to the example questions look plausible; rules can be checked against ground truth | The shapes and rates are our own simulation parameters |
| Uniform random values | Trivial | Nothing to find; no daily rhythm; rules cannot be judged |
| Public dataset or real device exports | Real | Licence and privacy questions; no control over which imperfections are present |

## Why this

1. **The pipeline needs known problems.** Because the generator injects each imperfection at a documented rate, the cleaning rules can be measured against what was injected (ADR 0005 reports quarantined and corrected counts on this data set).
2. **Determinism makes the tests meaningful.** Same seed gives identical output, and the violations stream is separate, so a clean run and a default run describe the same events.
3. **A small default respects the evaluator.** The first impression is a stack that boots and answers; size is a flag, not a rebuild.

## Consequences

- **First start and memory depend on the default volume.** The default is the 20-user, 14-day set; the 5.6 GB figure was measured on it. A bigger set needs a fresh volume (`down -v`), because the replay runs once per volume.
- **The default window ends on 14 October 2026**, before the DST change on 25 October, so the evaluator's default data has no offset change. The generator's default (31 days) and the generator test (five days around 25 October) do.
- **Replay is not a stream.** Events are sent in `ingest_ts` order as fast as the producer allows; the sink commits every 60 seconds regardless.
- **Limits.** The data is synthetic. Personas are simple (five), rates are simulation parameters, not published population statistics (the generator says so), and nothing is calibrated against real devices. Users never change time zone: the requirement (FR-G8) asks for a small share who do, and the generator does not do it (noted in its header). A device-off period is a charging window or a whole day, with no loose-strap dropout bursts.
- The generator test checks determinism, contract validity, the plausibility rules (no overlapping sleep or workouts, no steps while asleep, heart rate and workout bounds in the clean run) and that each kind of injected problem occurs. It does not check that the data resembles any real population.

## Dissent

The devil's-advocate role argues that **91,000 events prove nothing about a pipeline**: a data platform is judged at volume, and at this size Iceberg, Kafka and Flink are heavier than the data they carry, so the default demonstrates that the containers start, not that the design works. It is right about scale, and it adds that the default window skips the DST case. We accept the first because the brief asks for a defensible choice, not a benchmark, because the volume that fits a one-command start on a laptop is the one that gets run, and because the larger set is a flag and is documented. We cover DST through the test and the generator's default rather than through the stack's default. Scale-related behaviour (small files, compaction, partition pruning) is not demonstrated and is on the roadmap.

## What would change this decision

- A requirement or reviewer wants a measured throughput or query-latency number: add a documented large run (users and days, with the memory use of the generator) and stream by day in the generator instead of holding the output in memory.
- The stack boots comfortably with the larger set on the evaluator's machine: raise the compose default to the generator's.
- Realism becomes part of the question (for example, a model trained on the data): calibrate personas and rates against a published source, and document which.

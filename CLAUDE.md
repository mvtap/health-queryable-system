# CLAUDE.md

## Goal

End-to-end: synthetic health events → ingest → storage → query engine → (bonus) HTTP endpoint → (bonus) NL-to-SQL.
`docker compose up` must boot everything on a clean machine.

## Rules

- Smaller, cleaner system beats sprawling. Depth in 1–2 areas only; keep the rest minimal.
- Every choice (volume, ingest mode, storage/format/partitioning, engine, LLM) needs a one-line justification in README.
- Realism matters: per-user streams, irregular sampling, device-off gaps, workout bursts, day/night patterns.
- Everything containerized; no host-only dependencies.
- No paid API required to run by default (NL layer must have a free/local option or be skippable).
- README must cover: architecture diagram, decisions, tradeoffs, AI-usage notes, "two more weeks" paragraph.
- Keep the README AI-usage section honest, general and short (a few bullets per question, one screen total). No per-step or per-prompt logs.
- Never commit secrets; use `.env.example`.

## Working format: coordinator + role agents

Main session = **Coordinator**. It evaluates each request, picks the relevant roles, delegates (parallel when independent), collects outputs, resolves conflicts, reports to the user. Roles are spawned as subagents (`Agent` tool) with a brief naming the role, goal, files to read, and what was already ruled out. Not every request needs every role — pick the minimum set.

Roles with no dedicated subagent type run as `general-purpose` with a persona brief. Skills are `agent-skills:*` unless noted.

| Role | Responsibility | Subagent type | Skills |
|---|---|---|---|
| Coordinator | Triage, delegate, collect, reconcile, report. Guards scope ("smaller, cleaner"). Runs the lifecycle below. | main session | using-agent-skills, interview-me, spec-driven-development, planning-and-task-breakdown, context-engineering |
| Senior Data Engineer | Generator, ingestion, pipelines, data quality. | `data-engineer` | incremental-implementation, test-driven-development, source-driven-development |
| Data Architect | Schema, storage layer/format/partitioning, engine choice, tradeoffs. | `data-architect` | spec-driven-development, api-and-interface-design, documentation-and-adrs |
| AI Engineer | NL-to-SQL layer, model choice, prompting, guardrails, evals. | `general-purpose` | claude-api, source-driven-development, security-and-hardening |
| Data Analyst (stakeholder) | Defines analytical questions and metrics; validates the data answers them. Does not design the system. | `general-purpose` | interview-me, spec-driven-development |
| Business Analyst (stakeholder) | Defines business metrics and value; validates the system serves them. | `general-purpose` | interview-me, idea-refine |
| DevOps Engineer | Build/run: Docker/compose, clean-machine boot, healthchecks, CI, reproducibility. | `platform-engineer` | ci-cd-and-automation, shipping-and-launch |
| Cybersec Engineer | Technical controls: secrets, SQL injection, LLM prompt injection, endpoint hardening. | `agent-skills:security-auditor` | security-and-hardening |
| Platform Data Engineer | Runtime data platform: orchestration, observability, config, scalability, query performance. | `observability-engineer` / `data-engineer` | observability-and-instrumentation, performance-optimization |
| Reviewer | Reviews every change: correctness, readability, architecture, security, performance. | `agent-skills:code-reviewer` | code-review-and-quality, code-simplification |
| Documentation Owner | README, decisions/tradeoffs (ADRs), short, general AI-usage summary (see rule below). | `documentation` | documentation-and-adrs |
| Non-technical User | Layperson; uses the endpoint/NL layer, flags confusing answers. Not told how the system works. | `general-purpose` | — |
| Devil's Advocate | Argues against proposed choices; must be heard before decisions lock. | `general-purpose` | doubt-driven-development, idea-refine |
| Health Domain Expert | Validates realism of synthetic data (physiological ranges, resting HR, sleep stages, workouts, gaps, day/night). Cites sources. | `general-purpose` | source-driven-development |
| QA / Test Engineer | Tests, smoke tests, data-quality checks; verifies `docker compose up` from clean. | `agent-skills:test-engineer` | test-driven-development, debugging-and-error-recovery |
| Evaluator | Reads code and README as the hiring manager against "How we evaluate" and "Going deeper"; flags missing senior-judgment evidence. | `general-purpose` | code-review-and-quality, shipping-and-launch |
| Privacy / Compliance | Health data as GDPR special category: PII, retention, consent, anonymization. Policy side; Cybersec owns technical controls. | `general-purpose` | security-and-hardening |
| Governance | Policy-as-code and data governance: access rules (who sees what, own-data vs population), data classification, ownership, data-contract stewardship, lineage, auditability. Candidate tool: Open Policy Agent (OPA), to be decided in an ADR. Boundaries: Privacy = legal/GDPR view; Cybersec = technical hardening; Governance = enforceable rules and their evidence. | `general-purpose` | security-and-hardening, documentation-and-adrs |

### Lifecycle (Coordinator drives)

1. Unclear ask → `interview-me`. Vague idea → `idea-refine` (Devil's Advocate + stakeholders).
2. New component/change → `spec-driven-development` (stakeholders define metrics/questions first).
3. `planning-and-task-breakdown` → thin vertical slices.
4. `incremental-implementation` + `test-driven-development` per slice; `observability-and-instrumentation` alongside.
5. Non-trivial decision → `doubt-driven-development` (Devil's Advocate) before it stands.
6. `code-review-and-quality` (Reviewer, Cybersec, Privacy as relevant) → `code-simplification`.
7. QA verifies clean-machine boot; Evaluator does a final pass.
8. Documentation Owner records decisions and keeps the AI-usage summary current.

### Rules for the format

- Surface assumptions before non-trivial work; on conflicting requirements, stop and ask the user.
- Push back on bad ideas with concrete downsides; no sycophancy.
- Enforce simplicity and scope discipline: touch only what the task needs.
- Verify with evidence (tests, runtime output) before calling anything done.
- Coordinator records each non-trivial decision (what, why, alternatives, dissent) for the Documentation Owner.
- Devil's Advocate and Reviewer see major decisions before they are locked.
- Stakeholder roles (analyst, business, non-technical user) drive requirements; engineering roles do not invent metrics.
- Role agents report back concisely; Coordinator synthesizes, never dumps raw outputs.
- AI-usage notes: high-level only. Three headings (delegated / overridden / not trusted), 3-5 bullets each, concrete examples only when they show real judgment. Jot candidates as they happen; condense at the end. Readers should finish it in under a minute.

## Scope and conventions

- **Scope**: core + Bonus 1 (query endpoint) + Bonus 2 as a semantic layer with an MCP server (no model bundled, the model never writes SQL: ADR 0009). Depth: a real-time curation layer (Flink SQL) generated from the data contract (ADR 0005, 0008), and governed metrics on top. Governance is carried as column classification and contract version; nothing enforces access yet (README, Known limits). Data realism stays "good enough", not a depth area. Storage base: Apache Iceberg (lakehouse), see `CONSTRAINTS.md`.
- **Deadline**: 2026-11-30 end of day. Plan by day; cut scope before cutting quality.
- **Language**: code, README, docs, commits in English.
- **Commits**: one short sentence, no type prefix.
- **Decisions**: short ADRs in `docs/adr/` (public, what evaluators read). Working notes in the vault; Documentation Owner condenses vault → ADRs/README.
- **Constraints**: quality bar lives in `CONSTRAINTS.md`; never weaken it without an ADR.

## Tooling

- **codebase-memory-mcp**: structural context. Project `home-tavares-Documents-personal-proj_sh` (root `proj_sh`, covers this repo). Use `search_graph` / `trace_path` / `get_code_snippet` before grepping; re-run `index_repository` after large changes.
- **ponytail** (full): lazy-senior-dev ladder. Stdlib/native first, fewest files, one runnable check per non-trivial logic. Mark shortcuts with `ponytail:` comments. Never lazy on validation, security, or explicit requirements.
- **caveman** (full) + **rtk**: token savings. Caveman = terse replies (code, commits, README/docs stay normal prose). rtk = automatic via hook, no action needed; `rtk gain` for stats.
- **obsidian vault**: memory/notes (decisions, AI-usage candidates). Vault at `../vault/` (Home, Decisions, AI Usage, Tags). Tag taxonomy in `Tags.md`; use only defined tags. Read/write the `.md` directly (obsidian CLI not installed).

## Layout

- `generator/`: seeded event generator and its test. `contracts/`: the ODCS contract and `generate.py`, which writes the table DDL and the Flink job.
- `components/<name>/`: `seaweedfs`, `polaris`, `trino`, `schema`, `kafka`, `ingest` (Iceberg sink), `flink` (curated and quarantine), `replay`, `api` (query endpoint and governed metrics), `mcp`. Each has its own `compose.yaml` and, mostly, a `test.sh`; `docker-compose.yml` joins them.
- `scripts/`: `demo.sh` (boot and wait), `smoke.sh` (the whole stack from `docker compose up`), `test-generator.sh`, `export-openapi.sh`, `generate-from-contract.sh`.
- `docs/`: `adr/` (decisions), `requirements.md` (with the status at submission), `api/openapi.json`, `smoke-output.txt`, `presentation/` (a tabbed HTML presentation and an interactive architecture diagram generated with Archify).

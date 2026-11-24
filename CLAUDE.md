# CLAUDE.md

Take-home: AI-queryable health data system. Full spec in `../CONTEXT.md` — read it first.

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
- Keep the README's AI-usage section honest and updated as work proceeds.
- Never commit secrets; use `.env.example`.

## Layout

TBD as built.

# Constraints

Quality bar for this project. Do not weaken without an explicit decision (record it as an ADR).

| Dimension | Constraint |
|---|---|
| NL layer | No paid API required. Local model or free tier. If unavailable, the system still boots and the endpoint (Bonus 1) works; NL degrades gracefully. |
| Tests | One end-to-end smoke test, plus tests for non-trivial logic. No coverage-percentage target. |
| NL security | SELECT only, read-only access, query timeout, row limit. |
| Data | Small volume (e.g. 100 users × 30 days), reproducible via a fixed seed. |

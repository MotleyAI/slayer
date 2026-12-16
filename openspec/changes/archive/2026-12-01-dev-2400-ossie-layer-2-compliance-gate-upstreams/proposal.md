## Why

Upstream's `compliance/query` is Ossie's Layer 2 (Relational Query Interface) compliance suite. DEV-1768 vendors it and
runs it through `execute_slayer_sql` on SQLite and DuckDB only; the Layer 1 and Layer 3 suites already run on every
Tier-1 database in the compliance gate. Layer 2 needs the same gate, plus checks upstream's 43 cases are too few to
give: a generated differential check against the specification's reference strategy (C3, C4, C5) and its worked
examples.

## What Changes

- The scott data joins the gate's seed, and every upstream query case runs under `slayer` and `ossie-l2` on every
  Tier-1 database: SQLite and DuckDB on every pull request, the servers nightly, all nine weekly against upstream
  `main`.
- Every (query case, database) cell has one declared state; an undeclared or stale case fails the gate, so the
  weekly run fails when upstream adds a case.
- A generated differential check: deterministic Layer 2 queries over the scott model, single-relation and joined,
  compared with §9's reference strategy run on DuckDB, plus closure checks against an independently computed
  grouping domain. Joined queries are strict expected failures until joined relations land.
- Appendix A.1–A.7 run with exact rows over a fixture built for them; A.1 passes, the rest are strict expected
  failures owned by the changes that make them pass.
- The compliance page gains the Layer 2 section: what runs, per-database counts, every planned or refused case and
  the open claim conditions. Layer 2 stays "not claimed".

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `compatibility/ossie-compliance`: the gate gains the Layer 2 suites (upstream's query cases, the differential
  check, Appendix A) on every Tier-1 database, their declared cells, their schedule, and the page's Layer 2 section
  and claim rule.

## Impact

- Tests: `tests/_ossie_gate_fixtures.py`, `tests/_ossie_gate_suite.py`, `tests/test_ossie_gate.py`,
  `tests/integration/test_integration_ossie_gate.py`, `tests/test_ossie_query_cases.py`,
  `tests/test_dev2220_compliance_page.py`; new differential and Appendix A modules and fixture.
- CI: `.github/workflows/ossie-compliance.yml` (weekly in-process job).
- Docs: `docs/interfaces/ossie-compliance.md`.
- No production code is planned.
- Depends on DEV-1768 (PR #689), not yet on `main`.

## Why

`docs/interfaces/ossie-compliance.md` is behind the code (DEV-2710). It withholds the Layer 2 claim on a condition, "an aggregate over an exact numeric returns a float", that DEV-2697 met, and it lists two format rows that no longer hold against the frozen Ossie 0.3.0 spec (apache/ossie `225f0d1`). The condition was a hand-kept line with no executed check behind it, so nothing forced the page to follow the code.

## What Changes

- A new gate case, **exact aggregates**, runs on every Tier-1 database through SLayer SQL under both conformances: `SUM`, `MIN` and `MAX` of a `Decimal` field of a plain Ossie document, and `AGG` of a measure summing it, over values no double can tell apart. Each result must be a decimal, not only equal by value.
- The case is a declared Layer 2 cell. The "claim condition" concept is removed: Layer 2 is claimed on a database if and only if every Layer 2 cell there passes, the rule Layer 3 already follows.
- The page claims Layer 2 as "full, under `conformance="ossie-l2"`" on all nine databases, with the sentence that expressions inside a query are subject to the listed Layer 1 gaps; the page check requires that sentence.
- Row `l2-exact-numerics` is removed. The page states that `AVG` over a `Decimal` returns a `Float` and that Ossie does not fix its type.
- Row `format-metric-dialect` is removed: under 0.3.0 every `nonportable_dialects` entry is opaque and an implementation MAY ignore it. Its probe is kept, inverted, as a passing test. `docs/concepts/datasets.md` states that a metric with `sql` always runs its `sql`.
- Row `format-delimited-dataset-name` is removed: a dataset named `Order Lines` is read as `"Order Lines"`. The page states SLayer's reading of a point Ossie leaves open: a name's value is a plain string, so quote marks in a stored name are part of the name. Three passing probes pin the reading.
- The two `DateTimeTz` rows stay; their fixing issue is DEV-2700.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `compatibility/ossie-compliance`: the gate gains the exact-aggregates case and its declared cell; the page's Layer 2 claim follows the declared cells alone and carries the Layer 1 caveat; the claim-condition clauses are removed.

## Impact

- Docs: `docs/interfaces/ossie-compliance.md`, `docs/concepts/datasets.md`.
- Tests: `tests/_ossie_gate_fixtures.py`, `tests/_ossie_gate_suite.py`, `tests/test_ossie_gate.py`, `tests/integration/test_integration_ossie_gate.py`, `tests/_dev2220_compliance_gaps.py`, `tests/test_dev2220_compliance_gaps.py`, `tests/test_dev2220_compliance_page.py`.
- No production code, no architecture model or arc42 change. `system.arc42.md` §3 principle 13 (one SQL front end) is the principle the new case exercises.
- CI: the nightly and by-hand `ossie-compliance.yml` run gains the case on the seven server databases; pull requests gain it on SQLite and DuckDB.

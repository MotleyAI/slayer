## 1. Tests

Fixtures: `tests/_conditioned_fixtures.py`; DuckDB and SQLite. A query-backed target is built two ways: listed in the
engine's datasets (stored with no fields), and saved through `engine.save_dataset` (stored with its output columns).
The fixture's `plan_history` already declares a relationship named `plan` to `plans`, so a query-backed copy needs
another name for its own (`plan_in_effect`).

- [x] 1.1 Readers across a conditioned hop into a query-backed dataset equal the table-backed control: query filter,
  dimension, dataset filter, metric across the hop × plain and interval condition × with and without a range key ×
  both ways of storing the target; verify the new tests fail on `main` for the fieldless target and pass after.
- [x] 1.2 An interval hop into a range-keyed query-backed dataset is judged to-one, and a following `as_of()`
  relationship reads its instant: dimension and filter return the control's rows (Basic 140, Basic+ 50, Pro 500, none
  60; filter on Pro 500), both ways of storing the target; verify they fail on `main` with `MissingInstantError`.
- [x] 1.3 A relationship a query declares, with a condition, into a query-backed dataset returns the control's rows;
  verify it passes after the change (not probed on `main` for a fieldless target).
- [x] 1.4 Stored columns that lag the backing query: the condition binds a column only the backing query shows.
- [x] 1.5 A condition with a dialect entry into a query-backed target, plain and interval.
- [x] 1.6 Save checks with a fieldless stored target, through `engine.save_dataset` and raw `storage.save_dataset`: a
  valid condition saves; a condition reading a missing column is refused; a range key naming a missing column is
  refused; a range key over a declared field saves.
- [x] 1.7 Query-time backstop: a stored condition reading a missing field of its query-backed target refuses a query
  crossing it and not one that does not; a stored range key naming a missing column refuses a query reading its
  dataset.
- [x] 1.8 The unresolved-edge branch: an edge whose end is still a stored query-backed definition fails with the
  typed "not resolved" error when walked.
- [x] 1.9 Each condition is resolved once per statement across several stages and plan attempts (count-based, small).
- [x] 1.10 No condition resolver context variable remains: extend the existing law test on engine principle 3 if one
  fits, else a test that `slayer.core.relationship_condition` exports no resolver.
- [x] 1.11 Calibration: the metric reader across an interval hop into `tier_qb` hits DEV-2986 (an associated
  aggregation over a keyless query-backed dataset drops its rows holding a NULL grain value); those cases are strict
  xfails against it. After section 3, keep the xfail only on the cases that still fail (every case without a range
  key; a range-keyed case only if its to-one hop still reads by association).

## 2. One resolution, in the plan

- [x] 2.1 Resolve each pending conditioned relationship of a stage's bundle against its target as the bundle reads it,
  memoised per statement, from `_StagePlanner._universe`; verify 1.1, 1.3, 1.5 and 1.9.
- [x] 2.2 Remove resolution with the declaring dataset (`resolved_relationships` and its call in `resolved_dataset`);
  verify the seven existing conditioned and range-key test files still pass.
- [x] 2.3 Remove the statement-build resolver: `ConditionResolver`, `_RESOLVER`, `condition_resolver`,
  `resolve_condition`, `condition_resolver_for`, both wrappers in `query_engine.py`; `conditioned_joins._resolved`
  only refuses an unresolved edge; verify 1.8 and 1.10, and `la-arch-check`.

## 3. A query-backed dataset read with its range keys

- [x] 3.1 Carry the stored dataset's range keys onto the as-read form in `dataset_from_stage_schema`; verify 1.2.
- [x] 3.2 Run the range-key check on the as-read form; verify 1.7's range-key case and that a range key over a
  declared field is kept (1.6).

## 4. Save time

- [x] 4.1 In storage save validation, check a condition's target-side names against a query-backed target's backing
  query columns and declared fields; verify 1.6 and 1.4.
- [x] 4.2 In storage save validation, check a query-backed dataset's own range keys against its backing query columns
  and declared fields when it holds no output column; verify 1.6.
- [x] 4.3 In the engine save's relationship key check (`_validate_relationship_keys`, `slayer/engine/query_engine.py`),
  read a fieldless query-backed target's key columns from its backing query columns and declared fields, as 4.1 does;
  verify 1.6's engine-door cases.

## 5. Docs and gates

- [x] 5.1 `docs/concepts/`: one sentence each on the relationship-conditions and range-keys pages saying both work
  into a query-backed dataset; verify the pages build and are in `zensical.toml` nav.
- [x] 5.2 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors), `poetry run la-arch-check`,
  and the local test scope from `la-affected-tests --base main`; verify all green.

## Why

A late review of DEV-1997's code (a filter comparing a row-level field with an attached aggregate) raised five findings, and reproducing them on `main` found two more. Together: one filter shape returns wrong counts, four emit SQL a database refuses or hit an internal assertion, the `queries/positions` spec states an equivalence the engine refuses, and a test helper can hide a missing column.

## What Changes

- **Spec equivalence** (finding 1). The `queries/positions` requirement "A filter over attached constituents equals the computed-dimension route" names the grounded form: an aggregate in the conjunct that declares no grain is written with the query's dimensions as its `partition_by=`. The engine is unchanged; the ungrained computed dimension stays a type error.
- **Semi-join-only attachments never reach the plan's rows** (finding 2). An attached value that only a pushed semi-join reads is no longer joined to the outer rows through another attachment's join key. Today that join can pull in a fanning hop and multiply the restricted rows.
- **Attached-value metadata is scoped to the plan that attached it** (finding 3). A generator holds none after a render.
- **A list hop an attachment join reads stays in the subquery** (finding 4). Today the query fails with an assertion or an unknown alias.
- **An attachment join inside the subquery never reads the outer row directly** (found in reproduction). Today DuckDB refuses the correlated outer join.
- **Attachments join in grain-dependency order everywhere** (found in reproduction). Today an attachment keyed by another attached value can be joined before it, which DuckDB and SQLite refuse.
- **The `cell` test helper requires the column it matches on** (finding 5).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/positions`: the requirement "A filter over attached constituents equals the computed-dimension route" names the grounded computed dimension, and states that restriction by association holds whatever the constituents' grain members read.

## Impact

- `slayer/sql/generator.py`: semi-join lowering (`_semi_join_only_attaches`, `_joins_plan_rows`, `_driving_relation`, `_leaf_list_predicates`, `_spine_projection`, `_semi_join_spine`, `_build_semi_join_exists`), row-attach rendering (`_prepare_regroup_attaches`), per-plan render state (`_generate_from_planned_impl`).
- `tests/_dev1997_fixtures.py` (`cell`), new `tests/test_dev2537_*.py`.
- `openspec/specs/queries/positions/spec.md`.
- No API, storage, docs or architecture-harness change. Queries that failed start working; one shape that returned inflated counts returns correct ones.
- Out of scope: the duplicated identical producer CTE these shapes emit (DEV-2539).

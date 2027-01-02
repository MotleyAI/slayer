## Why

A metric's name, or the alias of one of the query's own metrics, written in dimension position is refused with advice
to add `partition_by=` to an aggregate the writer never wrote and cannot reach (DEV-2954). One spelling, a bare
dimension naming a query metric's alias, is not refused at all: it ends in `RecursionError` or an internal planner
error. A SLayer SQL writer whose statement converts to such a query is shown the native flag
`distinct_dimension_values`.

## What Changes

- A dimension or time dimension whose ungrained aggregate came from a name is refused by that name, as the query
  wrote it, with the fix that applies to a name. The error types stay `ComputedDimensionError` and, in a raw-row
  query, `DistinctDimensionValuesError`, as `queries/saved-measures` › Position parity and resolution order requires.
- The names covered: a dataset metric, a related dataset's metric, a model-scoped metric, and the alias of a metric
  entry of the same query; as the whole entry, inside a larger expression, or under a transform.
- A bare dimension naming a query metric's alias gets a typed refusal, never an internal error.
- A written aggregate without `partition_by=` keeps its refusal byte for byte. A metric whose formula declares
  `partition_by=`, or is row-level, stays a legal dimension.
- The refusal restated for a SLayer SQL statement names the reference as the statement wrote it and gives its fix in
  statement terms.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/computed-dimensions`: adds the refusal of an ungrained aggregate behind a name, and the typed refusal of a
  dimension naming a query metric's alias.
- `lang/entry-point`: adds the statement rendering of that refusal.

## Impact

- `slayer/engine/binding.py`, `slayer/ir/bound.py`: binding records each reference it resolved to a metric or a metric
  entry's alias.
- `slayer/engine/legacy_references.py`, `slayer/engine/model_scoped.py`, `slayer/core/query.py`: each step that rewrites
  an entry's reference before binding notes on the entry the spelling it replaced.
- `slayer/engine/elaborate_env.py` (`check_computed_dimension`), `slayer/engine/bind_inputs.py`
  (`_declared_dimension`, `_check_time_dimension`): wording by that record; routing of a metric alias.
- `slayer/core/errors.py`, `slayer/lang/remedies.py`: new remedy kinds with native and statement texts.
- `tests/_dev1871_raise_ledger.py`: rows for the new wordings.
- No API, storage or dependency change. Merges after DEV-2841.

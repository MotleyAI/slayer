## Why

A query whose dimension or time-dimension alias equals another entry's field name, or that projects one value
under two spellings, fails with an internal `AssertionError` as soon as a transform needs a combined producer
(DEV-2703). The query is valid under `queries/references` and runs without the transform, so the failure is a
defect, and it hits a JSON query and its SLayer SQL spelling alike.

## What Changes

- Such a query runs under every metric and returns the rows of the same query written with a distinct alias.
- Its result keys are unchanged: `orders.status` and `status` natively, `status` and `status_1` from a SLayer SQL
  statement (`lang/result-names`).
- No name SLayer makes up to tell two internal columns apart appears in a result key or a stage column.
- Two entries declaring the same alias stay refused, and so does a named stage whose entries flatten to one
  column name.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/references`: adds the requirement "An alias may equal another entry's field name".

## Impact

- `slayer/engine/compile/stages.py`: the builder of a synthesized producer's bind product, and any reader of its
  grain columns by name.
- Tests: `tests/test_slayer_sql_round_trip.py` gets the crashing query as an `@example`; new tests for the
  requirement's scenarios on DuckDB and SQLite.
- No API, storage, documentation or architecture-model change. `queries` is already a cross-cutting spec group.

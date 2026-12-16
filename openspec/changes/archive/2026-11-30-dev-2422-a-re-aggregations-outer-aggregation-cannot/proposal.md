## Why

An aggregate is a dataset (Axiom 6), and a re-aggregation's outer aggregation is homed on that operand
dataset (Axiom 2.4), yet the outer aggregation refuses `window=` and `FILTER (WHERE …)` — well-typed
terms, so the refusals are closure violations (Axiom 9). The same refusals reach `first` / `last` over an
aggregate, and over rows a ranked aggregation or a joined-condition star count refuses `window=` together
with `FILTER`, although the FILTER requirement says the clause composes with `window=`.

## What Changes

- `FILTER (WHERE c)` on a second-order aggregation aggregates only the operand cells where `c` holds:
  it restricts the cell value, every cell-picked parameter, the ranking key of `first` / `last` and every
  cell a custom formula reads. `c` must be determined by the operand grain (judged on the whole
  condition through dependency closures, exactly as an outer parameter is); otherwise it is an
  `AggregationFilterError` naming the column, the grain and the `partition_by=` remedy. `FILTER` never
  re-homes the aggregation onto rows.
- `window=` on a second-order aggregation aggregates, per output cell, the operand cells whose time
  bucket lies in `[bucket_end − window, bucket_end)`; the operand grain must contain the query's active
  bucket, else a `TimeAxisError`. The windowed outer keeps the bucket in its grain.
- `window=` and `FILTER` compose on every aggregation, over rows and over cells: the refusal of a
  carried filter beside `window=` (ranked aggregations, star counts over a joined condition) is lifted.
- The former fail-closed pins (outer window, outer filter; window and FILTER on `first` / `last` over an
  aggregate) are retired.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/partitioned-aggregates`: the re-aggregation requirement accepts an outer `window=` and
  `FILTER`, with their typing and errors, and its fail-closed scenario is retired.
- `queries/semantics`: `first` / `last` over an aggregate accept `window=` and `FILTER`; the refusal
  scenario is retired.
- `aggregations/functional-form`: the FILTER requirement reads an operand dataset's cells as its rows and
  composes with `window=` on ranked and carried-filter aggregations.
- `aggregations/trailing-window`: a trailing window over an operand dataset reads its cells, a cell's
  window time being its bucket; windowed `first` / `last` honour `FILTER`.

## Impact

- `slayer/engine/binding.py` (filtered-aggregation binding), `slayer/engine/compile/stages.py`
  (re-aggregation synthesis and the trailing-window kernel), `slayer/engine/elaborate_env.py`
  (checkers), the IR producer kernel of a re-aggregation.
- Tests: new executed scenarios on SQLite and DuckDB; the fail-closed pins in
  `tests/test_dev1847_gate.py`, `tests/test_dev2436_ranked_aggregation.py`,
  `tests/test_dev1976_dimension_values.py` and `tests/_dev1871_raise_ledger.py` are aligned.
- Docs: `docs/concepts/expressions.md` (FILTER, re-aggregation, `first` / `last` over an aggregate).
- No API, storage or dependency change.

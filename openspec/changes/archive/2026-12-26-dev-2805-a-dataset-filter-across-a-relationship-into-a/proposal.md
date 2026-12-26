## Why

A model filter that crosses a relationship into a query-backed model is never joined: the statement reads the
column `"buyers.tier"`, which DuckDB rejects and SQLite reads as a string, silently returning no rows (DEV-2805).
`models/model-filters` already requires such a filter to work; the planner's record of what a stage reads leaves
out what its models' filters read, so the query-backed model is never spliced or declared.

## What Changes

- A stage's reads are closed under **row reads**: reading a model reads every model its filters read, through the
  derived and windowed columns they name, at any depth. A query-backed model read only through a filter is spliced
  and declared like one the query names.
- The same closure decides filter cycles, and passes through a query-backed model's stages: a filter reading a
  query-backed model computed from the filtered model is refused with the filter-cycle error, at save and at query
  time.
- A filter qualifier naming a relationship whose target the statement lacks is refused with a typed error on every
  engine instead of being emitted as a column.
- The engine and the renderer resolve a row definition's qualifier with one resolver.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `models/model-filters`: a filter's reads into a query-backed model are spliced; a filter cycle may close through
  a query-backed model's stages; an unloaded relationship target in a filter is refused.

## Impact

- `slayer/engine/field_dependency.py` (the row-read closure, the filter-cycle check), `slayer/engine/plan.py`
  (stage reads), `slayer/sql/field_expansion.py` (the shared qualifier resolver, the backstop).
- Datasets that save today with a filter cycle through a query-backed dataset are refused at save; they already
  fail or answer wrongly at query time.
- No API, stored-format or arc42 change.

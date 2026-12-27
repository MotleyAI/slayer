## Why

A comparison on a value the field never holds — wrong case (`orders.status = 'Completed'`) or a value that does not
exist (`'returned'`) — returns 0 rows with no hint, and an agent reports "there are no completed orders" as fact.
SLayer often holds the field's complete value list in its samples, but the query path never reads it.

## What Changes

- A query whose own comparisons (`=`, `!=`/`<>`, `IN`, `NOT IN`, and list membership: `contains`, `contains_any`,
  `contains_all`, `x in list`, `x = ANY(list)`, `list.value = x`, and their negations) test a text value missing from
  the field's complete sample list gets a new `absent_value` warning, with a "did you mean" suggestion when one is
  close. The query still runs unchanged: a warning, never a refusal.
- Both the query object and SLayer SQL get it; in SQL the warning names its place in the statement as written.
- "Missing" follows the database's default text equality: exact on most Tier-1 databases; on MySQL, MariaDB and
  SQL Server a value matching a sample once case, accents and trailing spaces are ignored is not missing.
- Query execution reads samples without profiling: no samples or an incomplete list means no warning. Under a
  row-level-security policy only samples the engine profiled through that policy are read, never the stored ones.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `queries/string-matching`: adds the requirement that a comparison with a value the field does not hold is
  announced.
- `models/sample-profiling`: adds the requirement that query execution reads samples without profiling, and only
  the samples the caller may see.

## Impact

- `slayer/core/warnings.py`: new `AbsentValueWarning` payload (`kind: absent_value`), its `UserWarning` twin, and
  its entry in `AnySlayerWarning`.
- `slayer/engine/profiling.py`: a cache-only read of the caller-visible samples.
- `slayer/engine/query_engine.py`, `slayer/engine/bundle_builder.py`: the loaded datasets carry exactly the
  caller-visible samples.
- `slayer/engine/bind_inputs.py`, `slayer/engine/elaborate_env.py`: the check over the query's final bound keys;
  `slayer/ir/prebound.py`, `slayer/ir/planned.py`, `slayer/engine/plan.py`: carrying the warnings to the response.
- `slayer/engine/slayer_sql.py`: a SQL statement's warnings named at the statement part as written.
- The per-dialect default text-equality table (location decided at implementation; any new model arrow is asked
  first).
- Docs: `docs/concepts/queries.md`, `docs/concepts/filters.md`.

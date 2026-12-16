## Why

A query whose order names one sorted value more than once — by default, when it selects a dimension both bare
and aliased, or explicitly — emits a statement-level `ORDER BY` that repeats a term. SQL Server refuses that
(error 169), so upstream's wide-table case `a09_aliases` fails there while every other Tier-1 database answers it.

## What Changes

- The planned order names each sorted value (slot) at most once: a later order entry on a value an earlier entry
  already sorts by is dropped, the first keeping its direction and NULL placement. Row order is unchanged on every
  database; the redundant term disappears from every emitted `ORDER BY`.
- A planned query refuses an order that repeats a value, so no planner path can reintroduce the repeat.
- The `a09_aliases` SQL Server gap in the Ossie gate is removed.
- Repeats in `OVER (ORDER BY …)`, `PARTITION BY` and `GROUP BY` are untouched (SQL Server accepts them), as are
  two distinct sorted values over one field (`x asc, x desc` on an unprojected grouped field sorts by `MIN(x)`,
  then `MAX(x)`).

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/result-order`: adds the requirement that a value named more than once in an order sorts by its first
  entry and answers on every Tier-1 database.

## Impact

- `slayer/engine/compile/stages.py` (order-entry construction), `slayer/ir/planned.py` (`PlannedQuery` order
  validation).
- Tests: a new unit module, the SQL Server integration suite, `tests/_ossie_gate_suite.py` `CASE_STATES`.
- Docs: `docs/concepts/queries.md` (OrderItem section); `docs/interfaces/ossie-compliance.md` (Layer 3 certified on
  SQL Server).

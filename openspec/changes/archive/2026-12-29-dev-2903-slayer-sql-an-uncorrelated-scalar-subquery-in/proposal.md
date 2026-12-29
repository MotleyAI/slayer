## Why

A share written with an uncorrelated scalar subquery as its total —
`SELECT deptno, SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp) AS share FROM scott_model.emp GROUP BY 1` — fails
with a `PositionTypingError` naming an internal stage column (DEV-2903). The subquery lowers to a read of a one-row
stage, a **singleton**, and the algebra types a singleton's column only as a row-level read: nothing says a grain
determines it. The same gap refuses the native measure `emp.sum_sal / s.v` over a one-row stage `s`. Standard SQL and
Ossie Layer 2 read an uncorrelated scalar subquery as a constant, valid at any grain.

## What Changes

- A singleton's column is determined by every grain (semantics Axiom 5). A reference reading only singleton columns
  and literals is legal outside an aggregation in a measure, an order key and a measure filter, and as a partition key
  of a rank or a measure window, in native queries and in SLayer SQL alike.
- It reads the singleton's value in every result cell, NULL when the singleton has no row, and never adds, removes or
  multiplies a cell; it supplies no rows to an inferred population and raises no `unrelated_dataset` warning.
- SLayer SQL accepts an uncorrelated scalar subquery in an aggregated select list, `HAVING` and `ORDER BY`, alone or
  combined with aggregates, under every conformance.
- **BREAKING** (narrow): a filter conjunct mixing aggregates with a singleton's column types as a measure filter, as
  `emp.sum_sal > 1000` does, instead of a field filter over attached values. The kept cells are the same; a sibling
  measure at a coarser grain is then computed over all rows, not only the surviving cells' rows.
- The SQL lowering's separate path for a constant select item reading a singleton is removed: such an item is an
  ordinary measure.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/unrelated-datasets`: "A singleton is read row-level across a product hop" also covers positions at a
  grain.
- `queries/positions`: "Declared measures type at query grain" admits a singleton's column beside a dimension's
  value.
- `lang/subqueries`: "A subquery is accepted in every expression position" gains the aggregated-statement scenarios.

## Impact

- `slayer/engine`: position typing, the grain witness, and the planning of a measure that reads a singleton.
- `slayer/lang/lower.py`: the `row_constants` path goes.
- `architecture/semantics.arc42.md`: Axiom 5 (approved wording in design.md).
- Tests: `tests/test_unrelated_singletons.py`, `tests/test_slayer_sql_subqueries.py`.
- No API, storage or docs change.

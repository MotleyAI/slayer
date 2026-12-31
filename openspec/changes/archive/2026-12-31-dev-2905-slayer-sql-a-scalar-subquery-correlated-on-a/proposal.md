## Why

A share written with a scalar subquery correlated on a grouping key —
`SELECT deptno, SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno) AS share FROM
scott_model.emp e GROUP BY deptno` — is valid standard SQL, and Ossie Layer 2 carries subqueries over as written, yet
it is refused under both conformances (DEV-2905). The subquery lowers to a read over a query-local relationship keyed
on the correlation column: a field the grain's members pin over a to-one hop, which the grain determines (semantics
Axiom 5). Measure typing accepts a row-level reference outside an aggregation only when it is a dimension's value or a
singleton's column, and the `ossie` grouping-key check judges the lowered read instead of the written correlation. The
same gap refuses a native measure reading any field the dimensions pin, and the same SQL shape returns wrong rows under
`ROLLUP` today.

## What Changes

- A row-level reference outside an aggregation is legal in a measure, an order key and a measure filter exactly when
  the query grain determines it (Axiom 5), in native queries and in SLayer SQL alike.
- Such a reference is read once per result cell, after aggregation, at the value its cell pins: never a grouping key,
  never an aggregate, unaffected by query field filters, NULL where the pinned row is absent. It supplies no rows. A
  singleton's column is the case with no pinning member.
- Where the pin rests on a key Axiom 4 does not let the planner trust (a declared key the database does not enforce),
  a cell whose member tuple holds several values of the field reads NULL; a result row is never multiplied.
- SLayer SQL judges a subquery's reads of the enclosing rows by its correlation columns as written. Under `ossie`, a
  subquery of any kind (scalar, `EXISTS`, `IN`, quantified) correlated only on grouping keys is accepted in an
  aggregated select list, `HAVING` and `ORDER BY`; one correlated on another column is refused under every
  conformance, naming that column as written, never a generated `sql_rel_N` / `_N` name.
- In a grouping set that does not group a correlation column, the column reads NULL, so the subquery reads no inner
  row. This fixes `ROLLUP` grand totals that are split per subquery value or kept where `HAVING` is NULL.
- **BREAKING** (narrow): a filter conjunct mixing aggregates with a field the query grain determines types as a
  measure filter instead of a field filter over attached values (Axiom 14's order). The kept cells are the same; a
  sibling measure at a coarser grain is then computed over all rows, not only the surviving cells' rows.
- `docs/concepts/expressions.md`: a metric may read, outside an aggregation, a field the dimensions fix to one value.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/positions`: "Declared measures type at query grain" admits every field the query grain determines, read
  once per cell.
- `lang/subqueries`: "A correlated subquery is evaluated per outer row" gains the aggregated-statement and
  grouping-set rules and scenarios.

## Impact

- `slayer/engine`: position typing (`elaborate_env`), the planning of a determined read (`compile/stages.py`,
  generalising the singleton read).
- `slayer/lang`: the grouping-key check (`lower.py`), correlation in grouping-set branches, the respelling of refusals
  (`remedies.py`).
- `architecture/semantics.arc42.md`: one enforcement tag on Axiom 5 (approved, design.md).
- Tests: a new `tests/test_grain_determined_reads.py`; `tests/test_slayer_sql_subqueries.py`.
- `docs/concepts/expressions.md`: one sentence. No API or storage change.

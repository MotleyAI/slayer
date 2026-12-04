# SLayer SQL

SLayer SQL is a SQL statement language over a semantic model. It implements [Ossie](https://github.com/apache/ossie)'s
Layer 2, the relational query interface: ordinary SQL plus **measure columns**, evaluated with `AGG(m)`. Every
statement converts to a SLayer query (or a list of stages) and runs through the engine unchanged, so session
policies, caching and every dialect apply as for any other query.

```python
response = await engine.execute_slayer_sql(
    "SELECT deptno, AGG(sum_sal) AS payroll FROM scott_model.emp WHERE job <> 'CLERK' GROUP BY deptno ORDER BY deptno"
)
response.columns  # ['deptno', 'payroll']
```

`execute_slayer_sql(text, variables=None, *, dry_run=False, explain=False, data_source=None, conformance="slayer")`
is async; `execute_slayer_sql_sync` is its twin. MCP, REST, the CLI and the SQL facades do not take SLayer SQL yet.

## Relations and columns

- A relation is a dataset, named `<semantic model>.<dataset>` or by its bare name when only one semantic model has a
  dataset of that name (`data_source=` narrows the search to one datasource). A standalone dataset belongs to its
  datasource's model, named like the datasource.
- A relation's columns are its dataset's fields and its **measures**: the dataset's metrics. A model-scoped metric is
  not a column.
- In an expression, a dotted name resolves to a `FROM` alias, then the relation's name, then (under `slayer` only) a
  relationship path. An alias hides the relation's own name.
- `FROM` joins relations: `[INNER] JOIN`, `LEFT`, `RIGHT` and `FULL [OUTER] JOIN` with `ON`, `USING (…)` or `NATURAL`,
  `CROSS JOIN`, parenthesised joins, and a subquery or CTE as a relation. The rows are SQL's rows. A bare column two
  relations have is ambiguous; a `USING` or `NATURAL` key read bare is the value SQL gives it (`COALESCE` of both sides
  under `FULL`). A measure in `ON`, or as a `USING` or `NATURAL` key, is refused (`MeasureTypeError`).
- A `SELECT` without `FROM` is one row of its constant items, usable as a relation or a subquery
  (`… NATURAL JOIN (SELECT 2 AS sal) b`).
- `GROUP BY` reads a column before a select alias; `ORDER BY` reads a select alias before a column. A number names a
  select item.

## Measures

- `AGG(m)` evaluates measure `m` over the rows of its group left after `WHERE`; an empty group keeps the measure's
  empty-input value (`COUNT` 0, others NULL).
- `GROUP BY ALL` groups by every select item that is no measure or aggregate.
- Over a join, `AGG(e.m)` counts each row of relation `e` once per group, its null-padded rows adding nothing;
  an ordinary aggregate (`SUM(e.sal)`) counts the joined rows:

```sql
SELECT SUM(m.sal) AS naive, AGG(m.sum_sal) AS managers_sal
FROM scott_model.emp AS e JOIN scott_model.emp AS m ON e.mgr = m.empno
-- (43650, 19275): each manager's salary once per report, then once
```

- A measure passes through a subquery or CTE by name, renamed, or through `*`; the subquery's `WHERE` and `LIMIT`
  restrict the rows it is evaluated over, a measure reading another dataset included.
- `METRIC(<aggregate>) [AS] name` defines a measure in a subquery or CTE, from aggregates or `AGG` calls, as a whole
  select item of a `SELECT` that does not aggregate, over a join too:

```sql
WITH v AS (SELECT deptno, METRIC(AGG(sum_sal) / AGG(emp_count)) AS avg_pay FROM scott_model.emp)
SELECT deptno, AGG(avg_pay) AS avg_pay FROM v GROUP BY deptno
```

- `<aggregate> TO MEASURE AS name` is the deprecated spelling of `METRIC`: read under `slayer` with a deprecation
  warning, refused under `ossie-l2`.
- An ordinary aggregate reads the evaluated values of a subquery: `SELECT AVG(s) FROM (SELECT deptno, AGG(sum_sal) AS s
  FROM scott_model.emp GROUP BY deptno) d`.
- A query-backed dataset's metrics are its measure columns, evaluated over the rows of its final stage.

Refused under both conformances (`MeasureTypeError`): `AGG` of a field or of an expression (write
`AGG(a) + AGG(b)`), `AGG(m) FILTER (WHERE …)`, `METRIC` over a non-aggregate, inside an expression or in an
aggregated `SELECT`, a measure or aggregate in `GROUP BY`, `DISTINCT` over an unevaluated measure in a subquery, and a
set operation over one.

## Grouping sets

`GROUP BY` takes `ROLLUP (…)`, `CUBE (…)`, `GROUPING SETS (…)`, parenthesised composite keys and `()`, mixed with plain
keys. The result is the `UNION ALL` of the statement grouped by each set, a key absent from a set reading NULL there.
Each measure is evaluated per set over that set's own rows, so a rollup total is never an average of averages.
`GROUPING(k1, …)` returns the bitmask of the keys absent from a row's set, the leftmost the most significant.

```sql
SELECT deptno, AGG(avg_sal) AS avg_sal FROM scott_model.emp GROUP BY ROLLUP (deptno) ORDER BY deptno NULLS LAST
```

## Set operators

`UNION`, `INTERSECT` and `EXCEPT`, each with `ALL` or `DISTINCT` (the default), return SQL's rows; `INTERSECT` binds
tighter. Inputs match by position: the result takes the first input's column names and each column the inputs' common
type; a count or type mismatch fails with a `SetOperationError` naming the operator and column. A trailing `ORDER BY`
names result columns. A database without `INTERSECT ALL` / `EXCEPT ALL` runs an emulation with the same rows.

## Subqueries

A parenthesised query is a value anywhere an expression is, and an operand of `EXISTS`, `IN`, `NOT IN` and
`<op> ANY | SOME | ALL`, all with SQL's three-valued results; so is a row value `(a, b) IN (…)`. Its `AGG` calls
evaluate over its own rows. A subquery may read columns of any enclosing query anywhere — in a range comparison,
inside `OR` or `NOT`, in an expression, in its select list, `GROUP BY`, `HAVING` or `ORDER BY`, or several levels
out: its value is then per outer row (`0` for a count over no rows), and its `ORDER BY` / `LIMIT` apply per outer row.
A NULL outer value matches nothing. A scalar subquery returning two rows for a row the statement keeps fails with a
`SubqueryCardinalityError`, and one of two columns with a `SubqueryShapeError`.

A correlation on a measure of the enclosing query, a correlated set operation, and a statement reading two
datasources fail with an `UnsupportedSlayerSqlError`.

## Conformances

`conformance="slayer"` (the default) answers every Layer 2 query with Layer 2's result, and also these forms Layer 2
rejects:

| Form | Reading |
|---|---|
| A bare measure where it is evaluated (`SELECT`, `HAVING`, `ORDER BY`, arithmetic) | `AGG` of it |
| A select item outside `GROUP BY`, or no `GROUP BY` beside an aggregate | A grouping key |
| A top-level `SELECT *` | The fields only |
| Top-level `DISTINCT` over measures | The measures evaluated first |
| A measure or aggregate in `WHERE` | A filter on the groups, like `HAVING` |
| Any native expression: transforms (`cumsum`), keyword arguments (`percentile(x, p=0.5)`), relationship paths, `{variable}` placeholders, window functions, model-scoped metrics | As in a native query |

A bare measure in a subquery's select list is carried unevaluated, as Layer 2 reads it.

`conformance="ossie-l2"` accepts Layer 2 queries only: each form in the table is refused with an
`OssieL2RefusalError` naming the construct and its clause, and every expression must be Ossie Layer 1.

## Results

Columns come back in select-list order. A column is named by its alias, else the last segment of a plain reference
(`sum_sal` for `AGG(sum_sal)`), else its text with whitespace collapsed. A repeated name, ignoring case, takes a
numeric suffix: `deptno`, `deptno_1`.

## Not supported yet

Aggregates over aggregates or `AGG` calls, and a statement reading no dataset (`SELECT 1`) in a catalog of several
datasources, are read and refused with an `UnsupportedSlayerSqlError` naming the construct. An aggregate over a decimal field returns a float. For what SLayer claims of Ossie, see
[Ossie compliance](ossie-compliance.md).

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
- `METRIC(<aggregate>) AS name` defines a measure in a subquery or CTE, from aggregates or `AGG` calls, over a join
  too:

```sql
WITH v AS (SELECT deptno, METRIC(AGG(sum_sal) / AGG(emp_count)) AS avg_pay FROM scott_model.emp)
SELECT deptno, AGG(avg_pay) AS avg_pay FROM v GROUP BY deptno
```

`<aggregate> TO MEASURE AS name` is its deprecated spelling under `slayer` (a warning naming `METRIC`; removed in 3.0),
refused under `ossie-l2`.

Refused under both conformances (`MeasureTypeError`): `AGG` of a field or of an expression (write
`AGG(a) + AGG(b)`), `AGG(m) FILTER (WHERE …)`, `METRIC` over a non-aggregate or inside an expression, a measure or
aggregate in `GROUP BY`, and `DISTINCT` over an unevaluated measure in a subquery.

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

Grouping sets (`ROLLUP`, `CUBE`, `GROUPING SETS`), set operators (`UNION`, `INTERSECT`, `EXCEPT`), subqueries
inside expressions, aggregates over `AGG` results, and statements without `FROM` are read and refused with an
`UnsupportedSlayerSqlError` naming the construct. An aggregate over a decimal field returns a float. For what SLayer claims of Ossie, see
[Ossie compliance](ossie-compliance.md).

# SLayer SQL

## When to use it

The `query` tool also takes a SLayer SQL statement as `sql`, instead of `query`: pass exactly one of the two. A
statement is plain SQL over the datasets: `SELECT … FROM <model>.<dataset> WHERE … GROUP BY … ORDER BY … LIMIT …`.
Prefer it when the question reads naturally as SQL — set operations (`UNION`, `INTERSECT`, `EXCEPT`), subqueries,
CTEs, `ROLLUP` / `CUBE` / `GROUPING SETS`, `CASE`, joins written out — or when you already hold SQL to adapt. Prefer a
query object for everything the query object's fields describe: it is checked field by field and needs no SQL.

```
query(sql="SELECT deptno, AGG(sum_sal) AS payroll FROM scott_model.emp GROUP BY deptno ORDER BY deptno")
```

`FROM` takes `<datasource>.<dataset>`, the id `search` and `inspect` show (`FROM query.emp`), `<model>.<dataset>`
(`FROM scott_model.emp`) or the bare dataset name. Evaluate a saved metric with `AGG(<metric>)` at the statement's
grain. `DESCRIBE <model>.<dataset>` returns one row per field, metric and relationship, with the columns
`column_name`, `data_type` and `comment`.

## Values

- `{name}` placeholders take `variables`, written unquoted: `WHERE job = {j}` with `variables={"j": "CLERK"}`. A
  placeholder binds a literal of its value's type, as `$1` does: a JSON string is text (`"007"` included; pass a number
  for a number), a number or boolean itself, a list only as the whole right-hand side of `IN`. `'{j}'` is the text
  `{j}`, never a variable.
- `$1`, `$2`, … (or `?`, numbered in order) take `parameters`, a list in placeholder order:
  `WHERE deptno = $1 AND sal > $2` with `parameters=[10, 1500]`. A value is bound as a literal, never spliced as text.
- A parameter is a JSON string, number, boolean or `null`, or a typed value
  `{"type": "date", "value": "1981-06-01"}`; the types are `date`, `time`, `timestamp` (no zone), `timestamptz`
  (with its offset, `"1981-06-01T10:00:00+02:00"`) and `decimal` (its exact text). A JSON string is always text,
  never read as a date or a number.

## Conformance

- `conformance="slayer"` (the default) reads SLayer's whole superset: bare metrics, `{name}` placeholders, native
  expressions, `WITH (…)` settings, extensions, and `GROUP BY customers.*` (each customer's row, no column).
- `conformance="ossie"` reads Ossie Layer 2 only: a metric only under `AGG(…)`, every expression Ossie's, and no
  `{name}` placeholders — pass values as `parameters`.

## Worth knowing

Over a written join an ordinary aggregate keeps SQL's meaning: `SUM(m.sal)` adds a row once per match, and the reply
warns (`repeated_rows`) when the join may repeat its rows. `AGG(SUM(m.sal))` counts each row of the tables it reads
once; `to_many_handling = 'error'` refuses the ordinary form.

A look-back window (`change`, `time_shift`, a trailing window) still reads rows `WHERE` excludes: `change(m)` over
`WHERE hiredate >= DATE '1981-01-01'` compares 1981 with 1980. A refusal names the statement's part and its fix in
SQL.

## Rows

Without its own `LIMIT` or `FETCH`, a statement returns at most 20 rows; add a `LIMIT` to the statement for more.
`dry_run`, `explain`, `show_sql` and `format` shape the reply as for a query object; `data_source` narrows the names
the statement reads to one datasource.

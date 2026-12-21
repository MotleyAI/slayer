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

`execute_slayer_sql(text, variables=None, *, parameters=None, dry_run=False, explain=False, data_source=None,
conformance="slayer", row_cap=None)` is async; `execute_slayer_sql_sync` is its twin. `row_cap` bounds the rows of a
statement whose outermost query sets no `LIMIT` or `FETCH` of its own, the response cut short carrying a truncation
warning.

Every surface runs a statement through it:

| Surface | How |
|---|---|
| Python engine | `engine.execute_slayer_sql(...)` |
| Python client | `client.execute_slayer_sql(...)` and `execute_slayer_sql_sync`, over a storage or a server's URL ([Python client](../reference/python-client.md)) |
| REST | `POST /sql` with `{"sql": ..., "parameters": [...], "variables": {...}, "data_source": ..., "dry_run": ..., "explain": ...}` and `?conformance=` ([REST API](../reference/rest-api.md#slayer-sql)) |
| MCP | the `query` tool's `sql` argument, instead of `query`, with `parameters` and `data_source` ([MCP](../reference/mcp.md)) |
| CLI | `slayer query --sql "<statement>"`, `--sql @file` or `--sql -`, with `--parameters` and `--data-source` ([CLI](../reference/cli.md)) |
| SQL API, Flight SQL | every data statement ([SQL API](pg-facade.md), [Flight SQL](flight-sql.md)) |

Over JSON (REST, MCP, the CLI's `--parameters`, the remote client) a positional value is a JSON string, number,
boolean or `null`, or a typed value `{"type": "date" | "time" | "timestamp" | "timestamptz" | "decimal", "value":
"<text>"}`: an ISO date, an ISO time or timestamp without a zone, an ISO timestamp with its zone offset, or a decimal's
exact text. A JSON string always binds as text. The remote client writes each `date`, `time`, `datetime` and `Decimal`
as its typed value, and refuses a `time` with a zone offset.

## Positional placeholders

`$N` and `?` stand wherever a literal does: an operand, a function argument, an `IN` list element, a `BETWEEN` bound,
and `LIMIT`, `OFFSET` and `FETCH` counts. `?` placeholders are numbered by their order in the text; a statement uses
one spelling or the other, and numbers run from 1 to 65535. `parameters` gives one value per placeholder number, and each takes part as a literal of
its type (boolean, integer, decimal, float, text, date, time, timestamp, zoned timestamp or NULL) under every
conformance. A missing or surplus value is refused before any database is read. `{name}` variables are unchanged and
may stand in the same statement.

```python
await engine.execute_slayer_sql(
    "SELECT ename FROM scott_model.emp WHERE deptno = $1 AND sal > $2 ORDER BY ename LIMIT $3",
    parameters=[10, 2000, 1],
)
```

## Discovery

`DESCRIBE <relation>` returns the rows `(column_name, data_type, comment)` of a relation: its fields in dataset order,
its measures (`DECIMAL MEASURE`), then its relationships
(`MANY_TO_ONE RELATIONSHIP TO scott_model.dept ON deptno = deptno`). It reads no database. Hidden fields, and
relationships to hidden datasets, are not listed.

`describe_slayer_sql(text, *, data_source=None, conformance="slayer")` returns a statement's result columns in order,
each with its name, its datatype and whether it is a measure column, without reading a database or running any part
of the statement. `describe_slayer_sql_sync` is its twin.

## Postgres and BI spellings

Beside `LIMIT n OFFSET m`, a row limit may be written `OFFSET m LIMIT n` or `OFFSET m ROWS FETCH FIRST n ROWS ONLY`.
`timestamp with time zone '…'` and `timestamptz '…'` are the zoned literal `CAST('…' AS timestamptz)`;
`timestamp without time zone '…'` is `timestamp '…'`. `TIMESTAMP_TRUNC(x, MONTH)` is `date_trunc('month', x)`. A
dollar-quoted body (`$$…$$`) is a string. `TO_DATE('2024-01-15', 'YYYY-MM-DD')` and `TO_TIMESTAMP` of a literal with
an ISO format are that literal cast (a `$N` bound to a string counts as a literal); `EXTRACT(DOW FROM x)` is Postgres's
weekday (Sunday = 0) and `EXTRACT(EPOCH FROM x)` the seconds since 1970; `x + n * INTERVAL '1 DAY'` is
`date_add(x, n, 'day')`. A quoted name holds any characters (`"sum:sal:ok"`, `"Custom SQL Query"`) as the alias of a
select item, a subquery or a CTE, and is never read as an expression.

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
- `UNNEST(<path>) [AS] alias [(column)]` is a join operand of `CROSS JOIN`, `[INNER] JOIN … ON` and `LEFT JOIN … ON`,
  or a subquery's `FROM`, `<path>` reading a relation to its left or an enclosing query (`slayer` only). Over a list
  field it is one row per non-NULL element, repeats kept, its one column named `column`, else `alias`; over a
  relationship path, of one hop or several, it is the rows of the dataset the path reaches, with that dataset's columns. The rows are SQL's,
  and `AGG` of a relation's measure still counts each of its rows once:

```sql
SELECT tag, COUNT(*) AS n, AGG(c.customer_count) AS k
FROM customers c CROSS JOIN UNNEST(c.tags) AS u(tag) GROUP BY tag
```

- A `SELECT` without `FROM` is one row of its constant items, usable as a relation or a subquery
  (`… NATURAL JOIN (SELECT 2 AS sal) b`).
- `GROUP BY` reads a column before a select alias; `ORDER BY` reads a select alias before a column. A number names a
  select item. An `ORDER BY` name that two different select items carry, as an alias or a column's own name, is
  refused as ambiguous.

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
  warning, refused under `ossie`.
- An ordinary aggregate reads the evaluated values of a subquery: `SELECT AVG(s) FROM (SELECT deptno, AGG(sum_sal) AS s
  FROM scott_model.emp GROUP BY deptno) d`.
- A query-backed dataset's metrics are its measure columns, evaluated over the rows of its final stage.
- Under `slayer`, an aggregate over aggregates, `AGG` calls or bare measures is the native nested aggregation in every
  position: `AVG(SUM(sal))` is the native `avg(sum(emp.sal))`, each inner aggregate at its native default grain
  (regroup it with `PER`, below); under `ossie` it is refused.
- A dataset metric whose formula holds no aggregate (a row-level or `partition_by=` formula) is a per-row column, read
  as its formula is.

Refused under both conformances (`MeasureTypeError`): `AGG` of a field or of an expression (write
`AGG(a) + AGG(b)`), `METRIC` over a non-aggregate, inside an expression or in an
aggregated `SELECT`, a measure or aggregate in `GROUP BY`, `DISTINCT` over an unevaluated measure in a subquery, and a
set operation over one.

## Grouping sets

`GROUP BY` takes `ROLLUP (…)`, `CUBE (…)`, `GROUPING SETS (…)`, parenthesised composite keys and `()`, mixed with plain
keys. The result is the `UNION ALL` of the statement grouped by each set, a key absent from a set reading NULL there.
Each measure is evaluated per set over that set's own rows, so a rollup total is never an average of averages.
`GROUPING(k1, …)` returns the bitmask of the keys absent from a row's set, the leftmost the most significant. A window
over aggregates, in the select list, `ORDER BY` or `QUALIFY`, reads the groups `HAVING` keeps, every set's together.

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
| A top-level `SELECT *` | The explicit list: the fields, then the measure columns (bare, so evaluated) |
| Top-level `DISTINCT` over measures | The measures evaluated first |
| A measure or aggregate in `WHERE` | A filter on the groups, like `HAVING` |
| `FILTER (WHERE …)` on a measure, on `AGG(m)` or on an expression over measures | The measure's definition with the condition on every aggregation it reads |
| Any native expression: transforms (`cumsum`), keyword arguments (`percentile(x, p=0.5)`), relationship paths, datasets reached from the relation (`dept.dname`), `count(emp.*)`, `{variable}` placeholders, window functions, model-scoped metrics | As in a native query |
| A select alias in `WHERE` or `HAVING` (`HAVING total > 9000`), when no column has that name | The aliased item |
| An aggregate with `partition_by=` | A per-row value: a grouping key when `GROUP BY` names it, else a metric |
| An aggregate over aggregates, `AGG` calls or measures | The native nested aggregation |
| `UNNEST` in `FROM` | A list's elements or a relationship's rows, as a joined operand |
| A statement without `FROM` | A native query with no population: rows inferred from what it reads |
| Every extension below | As described there |

A bare measure in a subquery's select list is carried unevaluated, as Layer 2 reads it.

`conformance="ossie"` accepts Layer 2 queries only: each form in the table is refused with an
`OssieL2RefusalError` naming the construct and its clause (a statement without `FROM` with an
`UnsupportedSlayerSqlError`), and every expression must be Ossie Layer 1. The earlier spelling `ossie-l2` is still
read as `ossie`, with a deprecation warning; `ossie-l3` is refused, Ossie Layer 3 having no SQL query representation.

## Extensions

These spell what a native query can say and Layer 2 cannot. They use syntax Layer 2 leaves undefined, so a Layer 2
query never changes meaning. Each extension is refused under `ossie`.

**Trailing settings.** A query (the statement or a CTE body) takes one `WITH (k = v, …)` after `ORDER BY`, `LIMIT` and
`OFFSET`. The keys set the native query's fields of the same name: `name` (outermost query only), `ontology`,
`main_time_dimension`, `whole_periods_only`, `distinct_dimension_values`, `to_many_handling`, `time_zone`, `variables`,
`population_inferred`, plus `native_names`. The `variables` argument of a run overrides `variables` given here.
`ontology` makes the query a [concept query](../concepts/ontologies.md#queries-by-concept), its `FROM` naming a concept,
and is read only with `native_names = TRUE`:
`SELECT Carrier.name, count(Flight.*) AS n FROM Carrier GROUP BY 1 WITH (ontology = 'Flights', native_names = TRUE)`.

```sql
SELECT AGG(emp.emp_count) AS n FROM scott_model.emp WHERE emp.deptno = {d}
WITH (name = 'headcount', time_zone = 'UTC', variables = (d = 10))
```

**Item metadata.** A select item takes `WITH (…)` after its expression and alias: `label` on a dimension; `label`,
`date_range` and `dimension` on a time dimension (a `date_trunc` item); `label`, `description`, `type` (the datatype)
and `meta` on a metric. `dimension = TRUE` keeps a `date_trunc` item a dimension holding that expression, as a native
`{"field": "date_trunc('quarter', emp.hiredate)", "alias": "q"}` entry is, rather than a time dimension.

```sql
SELECT date_trunc('year', emp.hiredate) AS y WITH (date_range = ['1981', '1982']),
       AGG(emp.sum_sal) AS s WITH (label = 'Payroll', type = 'Float', meta = (unit = 'USD'))
FROM scott_model.emp GROUP BY 1
```

A `WITH (…)` directly after the last select item, with no clause after the select list, is that item's metadata when
all its keys are item keys and the query's settings when all are settings keys. An alias named `with` is written
`"with"`.

**Query-scoped metrics and relationships.** `EXTEND <dataset> (…)` in a query's `WITH` list adds what a native
`extensions` entry adds, visible in that query only:

```sql
WITH EXTEND emp (METRIC top_sal AS max(sal) WITH (label = 'Top'),
                 RELATIONSHIP home TO dept ON (deptno) = (deptno))
SELECT emp.home.dname, AGG(emp.top_sal) AS t FROM scott_model.emp GROUP BY 1
```

A metric's expression may instead be a map, `METRIC m WITH (expression = (sql = 'max(sal)', nonportable_dialects =
[(dialect = 'ORACLE', expression = 'MAX(sal)')]))`. A relationship takes `join_type`, `cardinality`, `trusted`, `description` and
`meta`.

**`NULLS DEFAULT`.** An `ORDER BY` item with `NULLS DEFAULT` places NULLs as a native order entry with no `nulls` does
(last in both directions, save on SQL Server). With no placement written, NULL is the largest value, as in Layer 1.

**Statements without `FROM`.** `SELECT AGG(emp.emp_count) AS n, count(dept.*) AS d` is the native query with no
population: one row here, `(14, 4)`. A select list of constants (`SELECT 1 AS n`) is one row, under either
conformance; under `ossie` a statement without `FROM` that reads a dataset is refused.

**`native_names = TRUE`.** The query reads every expression as a native query reads it, with the `FROM` relation as
the population: a bare name is never a column by SQL scope, `GROUP BY` names select items, an aggregate over an
aggregate has its native meaning, and a `{name}` binds as in native text, inside a string or out. Each expression,
filter conjunct and bucketed value is passed on as written. A CTE carrying it has its stage's native column names
(`s.sal_sum` for `sum(emp.sal)`).

**`PER`.** `<aggregate>(<expr> PER (<key>, …))` groups every aggregate of `<expr>` by the enclosing grain plus the
keys (the native `partition_by=plus(…)`), then aggregates those values back: a nested `PER` adds its keys to the
enclosing one's, and an aggregate with its own `partition_by=` keeps it. A key written `<key> WITH FILL FROM (<query>)`
gives the inner aggregates a cell for each distinct non-NULL value the one-column query returns (the native
`fill(k, V)`); `WITH FILL` alone fills a field, or a time bucket of one, from its own values, and a time-spine bucket
(`date_trunc('year', time_spine.timestamp)`) from the spine within the statement's bounds on `time_spine.timestamp`.
A fill never adds a statement row.

```sql
SELECT deptno, AVG(SUM(sal) PER (job)) AS avg_job_payroll FROM scott_model.emp GROUP BY deptno
SELECT AVG(COALESCE(AGG(emp_count), 0) PER (deptno WITH FILL FROM (SELECT deptno FROM scott_model.dept))) AS a
FROM scott_model.emp
```

**`PARTITION BY EXCLUDING`.** A window over aggregates written `OVER (PARTITION BY EXCLUDING k, …)` partitions by the
statement's grain less the keys (the native `except(…)`); a row-level window refuses it.

**`QUALIFY`.** `QUALIFY <condition>` after `HAVING` filters after the windows and before `DISTINCT`, `ORDER BY` and
the row limit; it reads names as `HAVING` does. A select alias named `qualify` written without `AS` is quoted.

```sql
SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno QUALIFY RANK() OVER (ORDER BY AGG(sum_sal) DESC) = 1
```

**Values** in a `WITH (…)` are `'text'` (`''` for a quote), numbers (`2` an integer, `2.0` a float), `TRUE`,
`FALSE`, `NULL`, lists `[…]` and maps `(k = v, …)`, nested.

## Native queries as SLayer SQL

`slayer.lang.to_slayer_sql(query_or_stages)` writes a native query, its dict form, or a list of stages (the final query
last) as one statement. It reads no catalog, storage or database.

```python
from slayer.lang import to_slayer_sql

to_slayer_sql({"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["emp.sum_sal"],
               "order": [{"field": "emp.deptno", "direction": "asc", "nulls": "last"}]})
# SELECT emp.deptno, AGG(emp.sum_sal) FROM emp GROUP BY 1 ORDER BY emp.deptno ASC NULLS LAST
```

The statement converts back to a query that generates the same SQL, up to the order of `AND` and `OR` operands.
Stages print as CTEs named by their stage names, a stage after the stage it reads as its population. Where SQL scoping
could read a name otherwise (a stage list, a concept query, a bare name, an order entry naming no expression, a nested
aggregate, a `{name}`, or a `{{` or `}}` in a string), the printer adds `native_names = TRUE`. A joined population
prints as its `FROM`, an unnest operand as `UNNEST(<path>) AS <alias>[(<column>)]`, and a filter reading a window (with,
beside a window over aggregates, the aggregate filters) in `QUALIFY`. A query with metrics, no dimensions and a metric that is no aggregate by its syntax prints
`GROUP BY ()`.

## Results

Columns come back in select-list order. A column is named by its alias, else the last segment of a plain reference
(`sum_sal` for `AGG(sum_sal)`), else its text with whitespace collapsed. A repeated name, ignoring case, takes a
numeric suffix: `deptno`, `deptno_1`. An alias is the name whatever it holds: `SUM(sal) AS "SUM(sal)"` is the column
`SUM(sal)`.

## Not supported yet

`UNNEST` with several arguments, `WITH ORDINALITY` or of a literal, and a statement reading no dataset (`SELECT 1`) in a catalog of several datasources, are read and refused with an
`UnsupportedSlayerSqlError` naming the construct.
An aggregate over a decimal field returns a float. For what SLayer claims of Ossie, see
[Ossie compliance](ossie-compliance.md).

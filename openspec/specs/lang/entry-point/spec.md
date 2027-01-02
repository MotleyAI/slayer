# lang/entry-point Specification

## Purpose
The Python entry point that runs a SLayer SQL statement: its arguments, how a statement reaches the
database, and what it shares with a native query run.

## Requirements

### Requirement: The engine runs a SLayer SQL statement
The engine SHALL offer `execute_slayer_sql(text, variables=None, *, parameters=None, dry_run=False, explain=False,
data_source=None, conformance="slayer", row_cap=None, forgiving=False)` and a synchronous twin, returning the response
type `execute` returns. `forgiving`, when true, SHALL make the readings `lang/readings` › A forgiving run reads the
statement requires; when false, the default, a statement SHALL be refused exactly as before. `variables`, `dry_run`,
`explain` and `data_source` SHALL mean what they mean on `execute`:
placeholder values, the generated SQL without running it, the database's plan, and the datasource names
resolve in. `parameters` SHALL be the values of the statement's positional placeholders, in order
(`lang/statements`); giving more values than the statement has placeholders SHALL be refused with a typed error
naming both counts. `conformance` SHALL be `slayer` or `ossie` (`lang/conformance`). The value `ossie-l2` SHALL be
read as `ossie`, the response carrying one deprecation warning naming `ossie`; any other value, `ossie-l3` included,
SHALL be refused with an error naming `slayer` and `ossie`, before the statement is read. `row_cap`, when given,
SHALL bound the rows of a statement whose own outermost query sets no row limit (`LIMIT` or `FETCH`, a placeholder
count included): it returns at most `row_cap` rows, the limit reaching the database as `row_cap + 1` rows so a cut is
detected without reading the rest, and a response cut short SHALL carry a truncation warning whose hint says to add a
`LIMIT` to the statement. Whether the outermost query sets a row limit SHALL be judged from the converted statement,
never from its text: a limit inside a subquery, a CTE or a set operation's input does not count, and an `OFFSET`
alone sets none. A statement answered without a database (`DESCRIBE`, a select list of constants) SHALL be cut to
`row_cap` rows the same way. A dry run and an explain plan SHALL never be cut nor carry the truncation warning.
The Postgres wire and Flight SQL SHALL run their data statements through this entry point
(`facade/statements`), and so SHALL MCP, REST, the CLI and the Python client (`lang/surfaces`).

#### Scenario: A statement runs
- **WHEN** `execute_slayer_sql("SELECT AGG(emp_count) AS n FROM scott_model.emp")` and its synchronous twin run
- **THEN** each returns a response whose columns are `n` and whose one row holds `14`

#### Scenario: A dry run
- **WHEN** the same statement runs with `dry_run=True`
- **THEN** the response carries the generated SQL and no rows, and no query reaches the database

#### Scenario: An unknown conformance
- **WHEN** a statement runs with `conformance="ossie-l3"` or `conformance="strict"`
- **THEN** it fails with an error naming `slayer` and `ossie`, and the statement is not read

#### Scenario: The native entry point does not take ossie-l2
- **WHEN** `execute(query, conformance="ossie-l2")` runs
- **THEN** it fails as `queries/ossie-l3-binding` › The conformance is chosen beside the query requires, naming `slayer` and `ossie`

#### Scenario: Positional values
- **WHEN** `execute_slayer_sql("SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = $1", parameters=[10])` runs, and again with `parameters=[10, 20]`
- **THEN** the first returns `n = 3`, and the second fails naming one placeholder and two values

#### Scenario: A value never reaches the database as statement text
- **WHEN** the first call runs with `dry_run=True`
- **THEN** the generated SQL compares `deptno` with the literal `10`, built as the SQL of a literal `10` in the statement is

#### Scenario: The deprecated spelling
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno` runs with `conformance="ossie-l2"`
- **THEN** it returns the rows it returns with `conformance="ossie"`, and the response carries exactly one deprecation warning naming `ossie`

#### Scenario: A row cap bounds a statement without a limit
- **WHEN** `SELECT empno FROM scott_model.emp ORDER BY empno` runs with `row_cap=5`, then with `dry_run=True` and `row_cap=5`
- **THEN** the first returns 5 rows and a truncation warning whose hint names `LIMIT`, and the second's SQL limits the rows to 6 and carries no truncation warning

#### Scenario: A statement's own limit is trusted
- **WHEN** `SELECT empno FROM scott_model.emp ORDER BY empno LIMIT 10` runs with `row_cap=5`, and so does the same statement with `LIMIT $1` and `parameters=[10]`
- **THEN** each returns 10 rows and no truncation warning

#### Scenario: Only the outermost limit counts
- **WHEN** `SELECT empno FROM (SELECT empno FROM scott_model.emp ORDER BY empno LIMIT 10) e`, `SELECT empno FROM scott_model.emp UNION ALL (SELECT empno FROM scott_model.emp LIMIT 1)` and `SELECT empno FROM scott_model.emp ORDER BY empno OFFSET 2` each run with `row_cap=5`
- **THEN** each returns 5 rows and a truncation warning

#### Scenario: A statement answered without a database is cut too
- **WHEN** `DESCRIBE scott_model.emp` runs with `row_cap=3`
- **THEN** it returns the first 3 of its rows and a truncation warning

#### Scenario: Forgiving is off unless asked for
- **WHEN** over the list model of `lang/readings`, `SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1 ORDER BY 1` runs through `execute_slayer_sql` and its synchronous twin, with no `forgiving`, and with `forgiving=True`
- **THEN** the first two fail with `DistinctDimensionValuesError` whose fix names `AGG(SUM(orders.amount))`, and the last returns `(gold, 10.0)`, `(silver, 20.0)` with one `read_as` warning

### Requirement: A statement runs as a native query
Every statement SHALL be converted to a native query, or to a list of native query stages, and SHALL reach a
database only as that query runs: nothing of the statement's text SHALL be sent to a database. Dataset
filters, row-level security, the session's restrictions and the query cache SHALL therefore apply to a
statement exactly as to the native query it converts to. A statement SHALL be refused, never partly run,
when its conversion fails.

#### Scenario: A session policy restricts a statement
- **WHEN** a session policy limits `emp` to `deptno = 10`, and `SELECT AGG(emp_count) AS n FROM scott_model.emp` runs in that session
- **THEN** it returns `n = 3`

#### Scenario: Conversion is equivalent to the native query
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp WHERE job = 'CLERK' GROUP BY deptno` runs with `dry_run=True`, and the native query with population `emp`, dimension `emp.deptno`, metric `AGG(emp.sum_sal)` and filter `emp.job = 'CLERK'` does too
- **THEN** both generate SQL returning the same rows

#### Scenario: A refused statement reads nothing
- **WHEN** `SELECT AGG(sal) FROM scott_model.emp` runs
- **THEN** it fails with its typed error and no query reaches the database

### Requirement: A refusal of a statement names its place and its fix in SQL
When the native query a statement converts to is refused by the engine's checks, the error SHALL keep the error type
and summary line the native query's refusal has, and SHALL name where it fails and how to fix it in SQL terms. Its
place SHALL be the statement's own part, as written: a select item by its alias, else by its text; a condition of
`WHERE` or `HAVING` by its text; an `ORDER BY` item by its text — in the outer query, a CTE, a subquery or a set
operation's input alike. A refusal with no single such part SHALL name no place, and SHALL never name a name the
engine minted. Its fix SHALL be spelled as the statement spells it: a grouping key as `GROUP BY`, a time bucket as a
`date_trunc('<unit>', <date>)` item, the time axis as the `main_time_dimension` statement setting, the population as
the `FROM` dataset, an ungrouped read as a statement without `GROUP BY`, an earlier stage as a CTE or subquery, and a
value as a `{name}` variable or a positional placeholder. Its place and its fix SHALL name no part of a query object a
statement does not spell (`dimensions`, `time_dimensions`, `metrics`, `filters`, `population`, `order`,
`distinct_dimension_values`, `source_queries`). This SHALL hold under every conformance, for a statement run,
dry-run, explained or described (its result columns or its placeholders typed), through every SQL door. A native
query's refusal SHALL keep its text unchanged, byte for byte.

#### Scenario: A transform with no time axis
- **WHEN** `SELECT deptno, cumsum(sum_sal) FROM scott_model.emp GROUP BY deptno` runs
- **THEN** it fails with `TimeAxisError` and the native query's summary line, placed at `cumsum(sum_sal)`; its fix names a `date_trunc(…)` item in `GROUP BY` and the `main_time_dimension` setting, and neither its place nor its fix names `time_dimensions` or `dimensions`

#### Scenario: A partition key not in GROUP BY
- **WHEN** `SELECT deptno, sum(sal, partition_by=job) AS x FROM scott_model.emp GROUP BY deptno` runs
- **THEN** it fails with `PartitionKeyError`, placed at `x`; its fix says to add `job` to `GROUP BY` or partition by `deptno`, and neither its place nor its fix names `dimensions` or `time_dimensions`

#### Scenario: A row-level reference beside a measure
- **WHEN** `SELECT deptno, AGG(sum_sal) + sal FROM scott_model.emp GROUP BY deptno` runs
- **THEN** it fails with `PositionTypingError`, placed at `AGG(sum_sal) + sal` and never at `emp.sum_sal_sal`; its fix says to add `sal` to `GROUP BY` or aggregate it, and neither its place nor its fix names `dimensions`

#### Scenario: A refusal inside a CTE
- **WHEN** `WITH t AS (SELECT deptno, cumsum(sum_sal) AS c FROM scott_model.emp GROUP BY deptno) SELECT * FROM t` runs
- **THEN** it fails with `TimeAxisError` placed at `c`, with the same SQL fix as the outer-query case

#### Scenario: Every door and every path
- **WHEN** the transform statement above runs through MCP, REST, the CLI, the Python client, the Postgres wire and Flight SQL, and is dry-run and described
- **THEN** each refusal carries the same place and the same SQL fix

#### Scenario: A native query's refusal is unchanged
- **WHEN** `{"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["cumsum(emp.sum_sal)"]}` runs
- **THEN** it fails with `TimeAxisError` whose text is exactly today's, naming `time_dimensions` and `main_time_dimension`

### Requirement: A statement's list refusal or warning reads the elements with UNNEST
When the native query a statement converts to is refused for reading a list field as a scalar — an aggregation other
than `count` or `count_distinct` over it, a comparison with a scalar or by `<`, `<=`, `>`, `>=` or `BETWEEN`, `IN` a
list of scalars, a scalar function's argument, or an `ORDER BY` key — the refusal's fix SHALL read the field's elements
with `CROSS JOIN UNNEST(<field>) AS <element>` in `FROM` and apply the refused operation to the element, the field
spelled as the statement writes it in the query, CTE or subquery that reads it. When the refused operand is no field
(an expression or a call returning a list), the fix SHALL say to read the list's elements, naming no spelling. A
statement grouping by a list field or counting its distinct element sets SHALL carry the element alternative of its
warning in the same form. The refusal's place SHALL name the list field as written, never its element spelling. Neither
the fix, the place nor the warning SHALL name `<field>.value`, a query object's key or a name SLayer minted. A native
query's refusal and warning SHALL keep the element spelling `<field>.value`.

#### Scenario: An aggregate over a list
- **WHEN** a dataset `products` holds the list field `ratings` of `DOUBLE` elements and `SELECT category, AVG(ratings) AS r FROM products GROUP BY 1` runs, on a database with native lists
- **THEN** it fails with the list type error, its fix naming `CROSS JOIN UNNEST(ratings)` and an `AVG` over the element, and not naming `ratings.value`

#### Scenario: A qualified field in a CTE
- **WHEN** `WITH t AS (SELECT p.category, MAX(p.ratings) AS m FROM products p GROUP BY 1) SELECT * FROM t` runs
- **THEN** its fix names `CROSS JOIN UNNEST(p.ratings)`

#### Scenario: An ORDER BY key that is a list
- **WHEN** a dataset `customers` holds the list field `tags` and `SELECT tags AS tag, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1` runs
- **THEN** it fails with the list type error naming `tags` as the order key, never `tags.value`, its fix naming `CROSS JOIN UNNEST(tags)`

#### Scenario: A comparison, IN and a function over a list
- **WHEN** `SELECT id FROM customers WHERE tags > 'a'`, `SELECT id FROM customers WHERE tags IN ('a', 'b')` and `SELECT upper(tags) AS u FROM customers` run
- **THEN** each fails with the list type error whose fix names `CROSS JOIN UNNEST(tags)` and not `tags.value`

#### Scenario: An operand that is no field
- **WHEN** a statement aggregates `MAX` over an expression returning a list
- **THEN** it fails with the list type error whose fix says to read the list's elements and names neither `UNNEST(` nor `.value`

#### Scenario: Grouping by a list warns in SQL terms
- **WHEN** `SELECT tags AS tag, COUNT(*) AS n FROM customers GROUP BY 1` runs
- **THEN** it returns rows and its warning names `CROSS JOIN UNNEST(tags)` and not `tags.value`

#### Scenario: A native query keeps the element spelling
- **WHEN** `{"population": "products", "dimensions": ["products.category"], "metrics": ["avg(products.ratings)"]}` runs
- **THEN** it fails with the list type error whose fix names the element spelling `ratings.value`, as today

### Requirement: A naked aggregate over a to-many path in a joined FROM names AGG and UNNEST
In a statement whose `FROM` joins relations, an ordinary aggregate, outside `AGG(…)`, whose argument reads a
relationship path that may reach several rows SHALL fail with the native refusal's error type
(`DistinctDimensionValuesError`), before any database is read: the joined rows hold no value for such a path. Its
place SHALL be the select item, the `HAVING` condition or the `ORDER BY` item holding the aggregate, as written. Its
fix SHALL name both spellings that read those rows, each as the statement writes its path: `AGG(<the aggregate>)`,
and `CROSS JOIN UNNEST(<the path up to its last relationship>)` in `FROM` with the aggregate over that operand's
column. Neither its summary, its place nor its fix SHALL name a name SLayer minted or a part of a query object a
statement does not spell (`lang/entry-point` › A refusal of a statement names its place and its fix in SQL). This
SHALL hold for a statement run, dry-run and described. A path read outside any aggregate SHALL keep the refusal and
the fix it has today.

#### Scenario: A naked sum over a to-many path
- **WHEN** a dataset `customers` holds the list field `tags` and reaches `orders` over a to-many relationship, and `SELECT e AS tag, SUM(customers.orders.amount) AS s FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1` runs, is dry-run and is described
- **THEN** each fails with `DistinctDimensionValuesError` placed at `s`, its fix naming `AGG(SUM(customers.orders.amount))` and `CROSS JOIN UNNEST(customers.orders)`, and no part of the error names `__slayer_`, `sql_stage_`, `_r1` or `distinct_dimension_values`

#### Scenario: Through an alias
- **WHEN** `SELECT e AS tag, SUM(c.orders.amount) AS s FROM customers c CROSS JOIN UNNEST(c.tags) AS e GROUP BY 1` runs
- **THEN** its fix names `AGG(SUM(c.orders.amount))` and `CROSS JOIN UNNEST(c.orders)`

#### Scenario: A path outside an aggregate
- **WHEN** `SELECT e AS tag, c.orders.amount AS a FROM customers c CROSS JOIN UNNEST(c.tags) AS e` runs
- **THEN** it fails with `DistinctDimensionValuesError` whose fix is today's: read the finer dataset in `FROM`, declare the cardinality, or aggregate with `GROUP BY`

### Requirement: A statement's errors and warnings use no internal term
No error and no warning of a statement SHALL contain "Mode A", "Mode B" or a hyphenated form of either; an expression
of a statement that cannot be read SHALL be reported as an expression of the statement, quoted as written. A native
query's errors SHALL be exactly today's. The refusal of an unknown `date_trunc` unit in a statement SHALL list the
built-in units and, by name, every granularity the statement's datasource defines; with none defined, or no datasource
resolved, it SHALL list the built-in units only.

#### Scenario: An unknown unit over a datasource with its own granularity
- **WHEN** a datasource defines the granularity `quarter_hour` and `SELECT date_trunc('15 minutes', order_date) AS b, COUNT(*) AS n FROM orders GROUP BY 1` runs
- **THEN** it fails naming `'15 minutes'`, lists `quarter_hour` among the units, and contains no "Mode"

#### Scenario: An unknown unit with no datasource granularity
- **WHEN** the same statement runs over a datasource that defines none
- **THEN** it fails listing the built-in units and contains no "Mode"

#### Scenario: Every unreadable expression
- **WHEN** a statement holds, in turn, an empty parenthesis, an unbalanced one, a reserved function, a function outside the allowed set, a wrong `date_trunc` shape and a malformed interval
- **THEN** each fails with an error that contains neither "Mode A" nor "Mode B" in any spelling

#### Scenario: A native query's error is unchanged
- **WHEN** a native query's dimension is `date_trunc('15 minutes', orders.order_date)`
- **THEN** its error is exactly today's

### Requirement: A statement's warnings name a statement part
Every warning of a statement that carries a place — a normalization, broadcast, associated, unrelated-dataset,
degenerate re-aggregation, pushed semi-join, whole-periods, absent-value or repeated-rows warning — SHALL name it as a
part of the statement: the select item as written when exactly one select item carries the warned metric or
expression, else the CTE by its name or the subquery by its alias when the warned query is one, else the statement. Its
metric SHALL be named as the statement names it. Neither its place nor its sentence SHALL name a stage by its index, a
query object's key or a name SLayer minted. A native query's warnings SHALL be exactly today's.

#### Scenario: An associated warning
- **WHEN** `SELECT tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1` runs
- **THEN** its associated warning names `n` and a part of the statement, and neither `stages[` nor a minted name

#### Scenario: A warning inside a CTE
- **WHEN** `WITH t AS (SELECT tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1) SELECT tag, n FROM t` runs
- **THEN** its associated warning names the CTE `t`

#### Scenario: Two select items of one metric
- **WHEN** a statement returns the warned metric under two select items
- **THEN** the warning names the statement, not one of the items

#### Scenario: A warning with no metric
- **WHEN** `SELECT name FROM customers WHERE tags.value = 'b'` runs
- **THEN** its pushed semi-join warning names the condition as written and no `stages[`

#### Scenario: Every located kind
- **WHEN** each warning kind that carries a place is restated for a statement
- **THEN** its place is a statement part or the statement

#### Scenario: A native query's warning is unchanged
- **WHEN** the native query those statements convert to runs
- **THEN** its warnings name `stages[0]`, as before this change

### Requirement: A statement's refusal of an ungrained aggregate behind a name is in statement terms
When the native query a statement converts to is refused because a grouping key or a listed value reads an ungrained
aggregate through a name (`queries/computed-dimensions` › An ungrained aggregate behind a name is refused by that
name), the statement's error SHALL keep the native refusal's error type, SHALL be placed at the statement's own part
("A refusal of a statement names its place and its fix in SQL"), and SHALL name the reference as the statement wrote
it. Its summary and its fix SHALL be in statement terms: neither SHALL name `dimensions`, `time_dimensions`, `metrics`
or `distinct_dimension_values`. The fix of a grouped statement SHALL be to select the name outside `GROUP BY`, or to
write its aggregate out with `partition_by=`; the fix of a statement that lists rows SHALL be to remove the reference
or aggregate the statement with `GROUP BY`. This SHALL hold where the refused entry sits in the outer query and in a
CTE alike.

Which statements convert to such a query is decided by the converter (`lang/conformance`), not here: these scenarios
restate the native refusal for a conversion and assert no statement is refused.

#### Scenario: A whole select item
- **WHEN** the refusal of a native query whose dimension is the model-scoped metric `revenue_per_customer` is restated for the conversion of a statement whose select item is `revenue_per_customer`
- **THEN** the error is a `ComputedDimensionError` placed at that select item, names `revenue_per_customer`, says to select it outside `GROUP BY` or write its aggregate out with `partition_by=`, and names none of `dimensions`, `metrics`, `time_dimensions`

#### Scenario: A name inside an item, and under a transform
- **WHEN** the refusals of native queries whose dimension `b` is `CASE WHEN revenue > 50 THEN 1 ELSE 0 END`, and whose dimension `r` is `rank(orders.revenue, direction='desc')`, are restated for the conversions of statements holding those items
- **THEN** each error is placed at its item, names the reference as the statement wrote it, and says to write its aggregate out with `partition_by=`

#### Scenario: A statement that lists rows
- **WHEN** the raw-row refusal of a native query whose dimension is `revenue_per_customer` is restated for the conversion of a statement with no aggregate and no `GROUP BY`
- **THEN** the error is a `DistinctDimensionValuesError` naming `revenue_per_customer`, says to remove the reference or aggregate the statement with `GROUP BY`, and does not contain `distinct_dimension_values`

#### Scenario: An item of a CTE
- **WHEN** the refused entry sits in the stage a CTE converts to
- **THEN** the error is placed at the CTE's item, with the same fix as in the outer query

# lang/statements Specification

## Purpose
The statement forms SLayer SQL reads: one grammar for the whole language, keywords that never reserve an
identifier in an expression, and a typed refusal for each form whose meaning a later change supplies.

## Requirements

### Requirement: One statement grammar is read whole
SLayer SQL SHALL read one statement of this form, its expressions being Mode B expressions
(`queries/expression-grammar`) with an aggregate call's argument ending in `PER (…)` and a window's
`PARTITION BY EXCLUDING …` (`lang/extensions`), and its extensions those of `lang/extensions`:

```
statement   := <query> | DESCRIBE <relation name>
<query>     := [WITH <entry>, …] <term> [(UNION | EXCEPT) [ALL | DISTINCT] <term>]…
               [ORDER BY <expr | alias | ordinal> [ASC | DESC] [NULLS FIRST | NULLS LAST | NULLS DEFAULT], …]
               [<row limit>]
               [WITH (<settings>)]
<row limit> := (LIMIT n | LIMIT ALL) [OFFSET m [ROW | ROWS]]
               | OFFSET m [ROW | ROWS] [LIMIT n | LIMIT ALL | FETCH (FIRST | NEXT) [n] (ROW | ROWS) ONLY]
               | FETCH (FIRST | NEXT) [n] (ROW | ROWS) ONLY
<entry>     := name AS (<query>) | EXTEND <dataset> (<extension entry>, …)
<term>      := <primary> [INTERSECT [ALL | DISTINCT] <primary>]…
<primary>   := <select> | (<query>)
<select>    := SELECT [DISTINCT] <item>, …
               [FROM <from-item>]
               [WHERE <predicate>]
               [GROUP BY ALL | <element>, …]
               [HAVING <predicate>]
               [QUALIFY <predicate>]
<from-item> := <relation> [[AS] alias] | ( <from-item> )
               | UNNEST(<expr>, …) [WITH ORDINALITY] [[AS] alias [(column, …)]]
               | <from-item> [NATURAL] [INNER | LEFT [OUTER] | RIGHT [OUTER] | FULL [OUTER]] JOIN <from-item>
                   [ON <predicate> | USING (<field>, …)]
               | <from-item> CROSS JOIN <from-item>
<item>      := <expr> [[AS] alias] [WITH (<metadata>)] | METRIC(<expr>) [[AS] name] | <expr> TO MEASURE AS name
               | * | <relation>.*
<element>   := <expr | alias | ordinal> | () | (<expr>, …)
               | ROLLUP (<element>, …) | CUBE (<element>, …) | GROUPING SETS (<element>, …)
```

`INTERSECT` SHALL bind tighter than `UNION` and `EXCEPT`, which associate to the left. A `<relation>` SHALL be a
relation name (`lang/relations`), a CTE name, or a parenthesised `<query>`. A parenthesised `<query>` SHALL also be
read wherever an expression is, as a scalar subquery, after `EXISTS`, `IN` and `NOT IN`, and after a comparison
operator followed by `ANY`, `SOME` or `ALL`. A parenthesised list of two or more expressions `(<expr>, <expr>, …)`
SHALL be read as a row value before `IN` or `NOT IN` followed by a parenthesised `<query>`. A join other than a
`NATURAL` or `CROSS` one SHALL carry `ON` or `USING`; a `NATURAL` or `CROSS` join SHALL carry neither. `FETCH FIRST n
ROWS ONLY` SHALL mean `LIMIT n`, and `FETCH FIRST ROW ONLY` `LIMIT 1`; `n` and `m` SHALL each be an integer literal or
a positional placeholder. `DESCRIBE` SHALL be read as `lang/discovery` requires. Keywords SHALL be read in any letter
case. Text that is not one such statement SHALL fail with a typed syntax error giving the position and what was
expected; a second statement after `;` SHALL fail the same way. A `WITH (…)` SHALL attach as `lang/extensions` › A
WITH attaches by its position, and after the last select item by its keys requires; a `WITH (…)` anywhere else —
before `SELECT`, between clauses, a second trailing `WITH (…)`, or after a star — SHALL fail with the typed syntax
error.

#### Scenario: Every clause is read
- **WHEN** `WITH EXTEND emp (METRIC top_sal AS max(sal)), s AS (SELECT deptno, sum_sal AS payroll FROM scott_model.emp WHERE job = 'CLERK') SELECT DISTINCT deptno WITH (label = 'Dept'), AGG(payroll) AS p FROM s GROUP BY deptno HAVING AGG(payroll) > 0 QUALIFY RANK() OVER (ORDER BY AGG(payroll)) > 0 ORDER BY p DESC NULLS DEFAULT LIMIT 5 OFFSET 0 WITH (time_zone = 'UTC')` is read
- **THEN** it is read without a syntax error

#### Scenario: Grouping elements, set operators and subqueries are read
- **WHEN** statements hold `GROUP BY deptno, ROLLUP ((deptno, job), mgr), CUBE (job), GROUPING SETS ((deptno), ())`, `(SELECT deptno FROM scott_model.emp ORDER BY deptno LIMIT 2) INTERSECT ALL SELECT deptno FROM scott_model.dept`, `WHERE sal > ALL (SELECT sal FROM scott_model.emp WHERE deptno = 30)` and `SELECT deptno, METRIC(SUM(sal)) AS payroll FROM scott_model.emp`
- **THEN** each is read without a syntax error

#### Scenario: Every join form is read
- **WHEN** statements hold `LEFT JOIN scott_model.dept d ON e.deptno = d.deptno`, `JOIN scott_model.dept USING (deptno)`, `NATURAL JOIN (SELECT 2 AS sal) b`, `CROSS JOIN scott_model.emp m`, `RIGHT OUTER JOIN`, `FULL JOIN`, `scott_model.emp e LEFT JOIN (scott_model.pet p JOIN scott_model.emp o ON p.empno = o.empno) ON e.empno = o.empno`, `CROSS JOIN UNNEST(c.tags) AS u(tag)`, `LEFT JOIN UNNEST(c.orders) o ON TRUE` and `FROM UNNEST(c.orders) AS o` in a subquery
- **THEN** each is read without a syntax error

#### Scenario: Forms lowered later are still read
- **WHEN** a statement holds `CROSS JOIN UNNEST(c.tags) WITH ORDINALITY AS u(tag, n)`, another `UNNEST(c.tags, c.codes)`, and another `AVG(SUM(sal) PER (job, deptno WITH FILL FROM (SELECT deptno FROM scott_model.dept)))` with `OVER (PARTITION BY EXCLUDING job)`
- **THEN** each is read without a syntax error; the first two fail only as `lang/relations` › UNNEST reads a list's elements or a relationship's rows as a joined operand requires

#### Scenario: Text that is not a statement
- **WHEN** `SELECT deptno FROM`, `SELECT 1 FROM scott_model.emp; SELECT 2 FROM scott_model.emp`, `SELECT 1 FROM scott_model.emp e JOIN scott_model.dept d`, `SELECT 1 FROM scott_model.emp e NATURAL JOIN scott_model.dept d ON e.deptno = d.deptno`, `SELECT deptno FROM scott_model.emp QUALIFY` and `SELECT AVG(SUM(sal) PER ()) FROM scott_model.emp` are read
- **THEN** each fails with the typed syntax error, naming the position

#### Scenario: A misplaced WITH
- **WHEN** `WITH (time_zone = 'UTC') SELECT deptno FROM scott_model.emp`, `SELECT deptno FROM scott_model.emp WITH (time_zone = 'UTC') WHERE deptno = 10`, `SELECT deptno FROM scott_model.emp WITH (time_zone = 'UTC') WITH (name = 'q')` and `SELECT * WITH (label = 'x') FROM scott_model.emp` are read
- **THEN** each fails with the typed syntax error, naming the position of the misplaced `WITH`

#### Scenario: Row limits in every spelling
- **WHEN** `SELECT ename FROM scott_model.emp ORDER BY ename` is followed, in turn, by `LIMIT 2 OFFSET 1`, `OFFSET 1 LIMIT 2`, `OFFSET 1 ROWS FETCH FIRST 2 ROWS ONLY` and `OFFSET 1 ROW FETCH NEXT 2 ROWS ONLY`, and runs under each conformance
- **THEN** each returns `ALLEN`, `BLAKE`

#### Scenario: Two row limits
- **WHEN** a statement ends `LIMIT 2 FETCH FIRST 2 ROWS ONLY`
- **THEN** it fails with the typed syntax error

### Requirement: Statement keywords reserve no identifier in an expression
Adding the statement grammar SHALL NOT change how any expression is read outside a statement: every Mode B
expression SHALL be read as before. Inside a statement, a statement keyword SHALL end an expression only
where a clause can begin; a field, alias or relation whose name is a statement keyword SHALL be usable in
double quotes everywhere, and bare wherever the grammar leaves no second reading. `agg`, `metric`, `measure`,
`all`, `any`, `some`, `grouping`, `rollup`, `cube`, `extend`, `relationship`, `variables`, `per`, `fill`,
`excluding`, `unnest` and `ordinality` as bare field names or aliases SHALL be read as such where no call or clause
form applies. Inside a statement, `with` SHALL end an expression wherever it stands outside parentheses, so a field,
alias or relation alias named `with` SHALL be written in double quotes there; `qualify` SHALL end an expression where
a clause can begin, so a select alias named `qualify` written without `AS`, and a relation alias named `qualify`,
SHALL be written in double quotes.

#### Scenario: A native query still reads keyword-named fields
- **WHEN** a native query's dimensions are fields named `select`, `from`, `union`, `limit`, `all`, `measure`, `to`, `with`, `extend`, `metric`, `relationship`, `variables`, `per`, `qualify`, `unnest` and `excluding`, written bare
- **THEN** each is read as a field reference, as before this change

#### Scenario: Keyword-named fields inside a statement
- **WHEN** a statement selects `"select"`, `"from"` and `"limit"` from a relation with those fields, another selects bare `measure`, `agg`, `extend`, `metric`, `relationship`, `variables`, `per`, `fill`, `excluding` and `unnest` fields and aggregates `SUM(per)`, and another selects `"with"` and filters `WHERE "with" > 0 AND extend + 1 > 0`
- **THEN** each is read as a field reference, while the same statement with a bare `with` in its `WHERE` fails with the typed syntax error

#### Scenario: An alias named metric
- **WHEN** upstream case `a12_aggregate_over_agg_values`, which names a column `metric` and orders by it, is read
- **THEN** `metric` is read as the alias in the select list and in `ORDER BY`

#### Scenario: An alias named qualify
- **WHEN** `SELECT sal AS qualify FROM scott_model.emp WHERE qualify > 0`, `SELECT sal "qualify" FROM scott_model.emp` and `SELECT sal qualify FROM scott_model.emp` are read
- **THEN** the first two read `qualify` as the alias and as the field it names; the third fails with the typed syntax error naming `QUALIFY`

### Requirement: A form lowered by a later change is refused by name
Under `ossie` a statement with no `FROM` that reads a dataset SHALL fail, before any database is read, with one typed
error naming the missing `FROM` and stating that SLayer SQL does not support it under that conformance; under
`slayer` it is a root-less query (`lang/extensions`). An aggregate whose argument holds an aggregate or `AGG` call
SHALL be read as `lang/measures` › An aggregate over aggregates reads as the native nested aggregation requires.

#### Scenario: A join
- **WHEN** `SELECT d.dname, AGG(e.sum_sal) FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno GROUP BY d.dname` runs
- **THEN** it is not refused, and returns `(ACCOUNTING, 8750.00)`, `(RESEARCH, 10875.00)`, `(SALES, 9400.00)` as a multiset

#### Scenario: Grouping sets, set operators, subqueries and nested aggregates
- **WHEN** statements hold `GROUP BY ROLLUP (deptno)`, `UNION ALL`, `WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp)` and `AVG(AGG(sum_sal))`, under `slayer`
- **THEN** each runs (`lang/grouping-sets`, `lang/set-operations`, `lang/subqueries`, `lang/measures`); under `ossie` the last fails with the typed error naming its construct

#### Scenario: No FROM
- **WHEN** `SELECT AGG(emp.emp_count) AS n` and `SELECT 1 AS n` run under `ossie`, and under `slayer`
- **THEN** under `ossie` the first fails with the typed error naming the missing `FROM`, and under `slayer` it returns `n = 14`; the second returns the one row `(1)` under both

### Requirement: A SELECT without FROM is one row
A `SELECT` without `FROM` SHALL read no relation: its select items, each a constant expression, SHALL be evaluated
once, returning one row, and a parenthesised such `SELECT` SHALL be a relation of that one row wherever a relation or
a subquery is read. An item reading a column or a measure SHALL fail with the typed column error naming it.
A statement reading no dataset at all SHALL run on the datasource `data_source` names, else on the catalog's one datasource; with several datasources and none named, or none at all, it SHALL be refused with the typed unsupported-construct error naming `FROM`.

#### Scenario: A one-row relation joined
- **WHEN** `SELECT b.sal FROM (SELECT sum_sal FROM scott_model.emp) t NATURAL JOIN (SELECT 2 AS sal) b LIMIT 1` runs under each conformance
- **THEN** it returns the one row `(2)`

#### Scenario: A one-row relation in a scalar subquery
- **WHEN** `SELECT e.ename, (SELECT sum_sal FROM (SELECT 1 AS sum_sal) t) AS n FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno ORDER BY e.ename LIMIT 1` runs under each conformance
- **THEN** it returns `(ADAMS, 1)`

#### Scenario: No dataset over several datasources
- **WHEN** `SELECT 1 AS n` runs over a catalog of two datasources, first naming neither, then naming one as `data_source`
- **THEN** the first is refused naming `FROM`, and the second returns `(1)`

### Requirement: Positional placeholders stand where literals do
SLayer SQL SHALL read `$N` (N an integer from 1 to 65535) and `?` as positional placeholders wherever it reads a literal: an
operand, a function argument, an element of an `IN` list, a bound of `BETWEEN`, and `LIMIT`, `OFFSET` and `FETCH`
counts. `?` placeholders are numbered by their order in the text; a statement mixing `$N` and `?` SHALL fail with the
typed syntax error, as SHALL one holding a `$N` outside that range or more than 65535 `?`. A placeholder SHALL NOT be read inside a string literal, a quoted identifier or a comment, nor in a
trailing `WITH (…)`, item metadata or `WITH EXTEND`, where it SHALL fail with the typed syntax error. A statement SHALL
run with one value per placeholder number, each value taking part as a literal of its type does, under every
conformance; a statement run with a value missing SHALL fail with a typed error naming the placeholder, before any
database is read. `{name}` placeholders (`lang/conformance`) are unchanged and MAY stand in the same statement.

#### Scenario: A bound statement
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno = $1 AND sal > $2 ORDER BY ename LIMIT $3` runs with the values `10`, `2000`, `1`, under `slayer` and under `ossie`
- **THEN** each returns `CLARK`

#### Scenario: Question marks
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno IN (?, ?) AND job = upper(?) ORDER BY ename` runs with `10`, `20`, `'clerk'`
- **THEN** it returns `ADAMS`, `MILLER`, `SMITH`

#### Scenario: A value is a literal, whatever it holds
- **WHEN** `SELECT ename FROM scott_model.emp WHERE job = $1` runs with the text `CLERK' OR '1'='1`
- **THEN** it returns no row

#### Scenario: Placeholders where none is read
- **WHEN** `SELECT '$1' AS a FROM scott_model.emp LIMIT 1`, `SELECT deptno FROM scott_model.emp WITH (time_zone = $1)` and `SELECT ename FROM scott_model.emp WHERE deptno = $1 AND sal > ?` are read
- **THEN** the first has no placeholder and returns the text `$1`; the other two fail with the typed syntax error

#### Scenario: A missing value
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno = $2` runs with one value
- **THEN** it fails with the typed error naming `$2`, and no database is read

#### Scenario: A placeholder number out of range
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno = $65536` and `SELECT ename FROM scott_model.emp WHERE deptno = $0` are read
- **THEN** each fails with the typed syntax error

### Requirement: Postgres and BI spellings are read
SLayer SQL SHALL read `timestamp with time zone '<text>'` and `timestamptz '<text>'` as the zoned timestamp literal
`CAST('<text>' AS timestamptz)` is, and `timestamp without time zone '<text>'` as `timestamp '<text>'` is. It SHALL
read `TIMESTAMP_TRUNC(<expr>, <unit>)`, `<unit>` a bare granularity name in any letter case, as
`date_trunc('<unit>', <expr>)` is read. It SHALL read `TO_DATE` and `TO_TIMESTAMP` of a string literal with an ISO
format as `queries/date-functions` gives, the date parts `dow` and `epoch` as `queries/date-functions` gives, and a
number times an interval added to or subtracted from a temporal value as `queries/date-functions` gives. A quoted
identifier SHALL be read as a name whatever characters it holds (spaces, `:`, `(`, `)`, `$`, `*`), as the alias of a
select item, a derived table or a CTE and as a reference to one, and SHALL never be read as an expression. Each SHALL
be accepted under `ossie` only where `lang/conformance` accepts the form it is read as.

#### Scenario: A zoned literal
- **WHEN** `SELECT COUNT(*) AS n FROM scott_model.emp WHERE hiredate >= timestamp with time zone '1981-06-01 00:00:00Z'` runs
- **THEN** it returns the count of employees hired on or after 1 June 1981

#### Scenario: TIMESTAMP_TRUNC
- **WHEN** `SELECT CAST(TIMESTAMP_TRUNC(hiredate, MONTH) AS DATE) AS m, COUNT(*) AS n FROM scott_model.emp GROUP BY 1` and the same statement with `date_trunc('month', hiredate)` run
- **THEN** both return the same rows

#### Scenario: Superset's time range
- **WHEN** `SELECT DATE_TRUNC('MONTH', hiredate) AS hiredate, SUM(sal) AS "SUM(sal)" FROM scott_model.emp WHERE hiredate >= TO_DATE('1981-01-01', 'YYYY-MM-DD') AND hiredate < TO_DATE('1982-01-01', 'YYYY-MM-DD') GROUP BY DATE_TRUNC('MONTH', hiredate) ORDER BY "SUM(sal)" DESC` runs
- **THEN** it returns the 1981 months with their salary sums under the columns `hiredate` and `SUM(sal)`, largest first

#### Scenario: Tableau's names
- **WHEN** `SELECT CAST("emp"."job" AS TEXT) AS "job", SUM("emp"."sal") AS "sum:sal:ok" FROM "scott_model"."emp" "emp" GROUP BY 1` and `SELECT "Custom SQL Query"."job" AS "TEMP(Domain)" FROM (SELECT job FROM scott_model.emp) "Custom SQL Query" GROUP BY 1` run
- **THEN** the first returns one row per job under the columns `job` and `sum:sal:ok`, and the second one row per job under `TEMP(Domain)`

#### Scenario: Tableau's week arithmetic
- **WHEN** `SELECT CAST((DATE_TRUNC('day', CAST(hiredate AS DATE)) + (-EXTRACT(DOW FROM hiredate) * INTERVAL '1 DAY')) AS DATE) AS wk, COUNT(*) AS n FROM scott_model.emp GROUP BY 1` runs
- **THEN** each `wk` is the Sunday on or before the hire dates it counts

### Requirement: Variable placeholders stand where literals do
In every query of a statement, a `{name}` placeholder outside a string literal
SHALL bind its value as a literal of the value's JSON type, as a positional placeholder does: a string as a string
literal whatever it holds, a numeric string included; a number or a boolean as itself; a list only as the whole
right-hand side of `IN` or as a list-function argument. The value SHALL come from the variables the statement runs
with and the `WITH (variables = …)` settings of its queries, with the precedence a native query's variables take
(`queries/variables`), so a saved query-backed dataset the statement reads binds its own placeholders as it does
under a native query. A placeholder with no value SHALL fail with a typed error naming it, before any database is
read. A placeholder in a name position SHALL fail with the literal-values error (`queries/variables`); a refusal of a
placeholder's value in a statement SHALL say to write it unquoted, never to put it inside quotes. A string literal
SHALL stay verbatim: a `{name}` inside it is text. When a string literal of such a query holds `{name}` and `name` is
among the variables that query's placeholders bind from — given to the run or set by a `WITH (variables = …)` that
reaches that query — the response SHALL carry one warning per such variable naming it and its unquoted spelling, and
the statement's result SHALL be unchanged. No setting SHALL change how a placeholder or a string literal is read.
Under `ossie` a `{name}` placeholder SHALL stay refused (`lang/conformance`).

A concatenation of string literals and placeholders (`'%' || {q} || '%'`, `concat('x', {n})`) SHALL be one string
literal: each placeholder SHALL contribute the text a native query's placeholder inside a string literal contributes
for the same value (`queries/variables`), and a value a native query refuses there SHALL be refused. A placeholder
SHALL stand where a function takes a date-unit literal, its value read as that unit. An `IN` list holding
placeholders among its items SHALL stay one `IN` list.

#### Scenario: A text variable
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = $1 AND job <> {j}` runs with the parameter `10` and `variables={"j": "CLERK"}`, through MCP, REST, the CLI and the Python client
- **THEN** each returns `n = 2`

#### Scenario: A numeric string is text
- **WHEN** `SELECT {v} AS v FROM scott_model.emp LIMIT 1` runs with `variables={"v": "007"}` and then with `variables={"v": 7}`
- **THEN** the first returns the text `007`, the second the number `7`

#### Scenario: A number and a list
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE sal > {s}` runs with `variables={"s": 1500}`, and `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE job IN ({jobs})` with `variables={"jobs": ["CLERK", "ANALYST"]}`
- **THEN** the first returns `n = 7`, the second `n = 6`

#### Scenario: A placeholder in a join condition
- **WHEN** `SELECT e.ename, m.ename AS boss FROM scott_model.emp e LEFT JOIN scott_model.emp m ON e.mgr = m.empno AND m.job = {j} ORDER BY 1` runs with `variables={"j": "MANAGER"}`
- **THEN** each employee's `boss` is filled only where that manager's job is `MANAGER`, as with the literal `'MANAGER'`

#### Scenario: A hostile value stays one literal
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE job = {j}` runs with `variables={"j": "CLERK' OR '1'='1"}`
- **THEN** it returns `n = 0`

#### Scenario: A statement's own variables
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE job = {j} WITH (variables = (j = 'CLERK'))` runs with no variables, and again with `variables={"j": "ANALYST"}`
- **THEN** the first returns `n = 4`, the second `n = 2`

#### Scenario: A quoted look-alike stays text and warns
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = $1 AND job <> '{j}'` runs with the parameter `10` and `variables={"j": "CLERK"}`, and again with no variables
- **THEN** both return `n = 3`; the first carries one warning naming `j` and `{j}`, the second none

#### Scenario: A placeholder with no value
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE job = {k}` runs with no variables
- **THEN** it fails with the typed error naming `k`, and no database is read

#### Scenario: A saved query-backed dataset's own placeholder
- **WHEN** a query-backed dataset `clerks` saved over `emp` filters its stored query on `emp.job = '{j}'`, and `SELECT COUNT(*) AS n FROM clerks` runs with `variables={"j": "CLERK"}`
- **THEN** it returns the count the native query `{"population": "clerks", "metrics": ["count(clerks.*)"]}` returns with the same variables

#### Scenario: A concatenation is one literal
- **WHEN** `SELECT COUNT(*) AS n FROM orders WHERE status LIKE '%' || {q} || '%'` runs with `variables={"q": "ai"}`, and the native query with the filter `orders.status like '%{q}%'` runs with the same variables
- **THEN** both return the same count and generate the same SQL, the pattern one literal `'%ai%'`

#### Scenario: Each kind of value in a concatenation
- **WHEN** `SELECT DISTINCT 'x' || {n} AS d FROM orders` runs with `n` in turn `10`, `10.0`, `true`, a text holding a quote, a text holding `%` and `_`, and a list
- **THEN** each returns the value, or the refusal, of the native query whose dimension is `'x{n}'` with the same variable: `x10` and `x10.0` for the first two, for `true` whatever that query returns, the text as one literal for the next two, and the native refusal for the list

#### Scenario: A hostile value in a concatenation
- **WHEN** `SELECT COUNT(*) AS n FROM orders WHERE status = 'p' || {s}` runs with `variables={"s": "aid' OR '1'='1"}`
- **THEN** it returns `0`

#### Scenario: A placeholder as a date unit
- **WHEN** `SELECT COUNT(*) AS n FROM orders WHERE date_diff({u}, created_at, created_at) > -1` runs with `variables={"u": "day"}`, and again with `variables={"u": "fortnights"}`
- **THEN** the first returns what the same statement with `'day'` returns, and the second fails with the unit refusal the literal gets

#### Scenario: An IN list holding placeholders
- **WHEN** `SELECT DISTINCT status FROM orders WHERE id IN (1, {b}, {c})` runs with `variables={"b": 2, "c": 5}`
- **THEN** it generates the SQL of the native query with the filter `orders.id IN (1, {b}, {c})`: one `IN (1, 2, 5)`

#### Scenario: The deprecated setting changes no reading
- **WHEN** `SELECT COUNT(*) AS n FROM orders WHERE status = '{s}' WITH (variables = (s = 'paid'), native_names = TRUE)` runs
- **THEN** `'{s}'` is the text `{s}`, as without the setting, and the response carries the deprecation warning naming `{s}` unquoted as the spelling to write

### Requirement: A keyword where a relation name stands suggests the fix
Where a relation name stands (after `FROM`, `JOIN` or `DESCRIBE`) and a keyword is written in its place, the statement
SHALL fail with the typed syntax error at the keyword's position, as today, carrying a suggestion: to write the keyword
in double quotes when a dataset in scope has that name ignoring letter case, else the guess `lang/relations` › A name
that names nothing suggests the closest visible name gives for a bare relation name; with neither, no suggestion.

#### Scenario: A keyword near a dataset name
- **WHEN** a store holds `orders` and `SELECT SUM(order_total) FROM order` is run
- **THEN** it fails with the typed syntax error at the offset of `order`, suggesting `Did you mean 'orders'?`

#### Scenario: A keyword that names a dataset
- **WHEN** a store holds a dataset named `order` and `SELECT COUNT(*) AS n FROM order` is run
- **THEN** it fails with the typed syntax error at the offset of `order`, suggesting to write `"order"` in double quotes

#### Scenario: A keyword in a join
- **WHEN** `SELECT 1 AS x FROM customers JOIN order ON TRUE` is run in a store holding `customers` and `orders`
- **THEN** it fails with the typed syntax error at the offset of `order`, suggesting `Did you mean 'orders'?`

### Requirement: An unknown function is refused at its call
A call whose name no function, aggregation, custom aggregation, transform or granularity of the statement's datasource
resolves SHALL fail as the unknown-function error of
`aggregations/functional-form`, placed at the clause of the call, before any check of that clause: never as a `GROUP
BY` or `ORDER BY` ordinal naming an aggregate, a grouping key that is an aggregate, or an aggregate in `WHERE`. A call
of `UNNEST` in an expression SHALL instead fail at its clause with the typed construct error saying `UNNEST` is a
`FROM` item, its fix `CROSS JOIN UNNEST(<argument>) AS <element>` in `FROM` with the argument as written, and SHALL
list no known functions. Every other refusal of a call SHALL stay as it is.

#### Scenario: An unknown function under a GROUP BY ordinal
- **WHEN** `SELECT DATEPART('month', ordered_at), COUNT(*) FROM orders GROUP BY 1` runs
- **THEN** it fails with the unknown-function error naming `DATEPART`, at `SELECT`, suggesting `Did you mean 'date_part'?`, and never with the `GROUP BY` refusal

#### Scenario: An unknown function in every clause
- **WHEN** `DATEPART('month', ordered_at)` is written in `WHERE`, in `HAVING`, in `ORDER BY` and as a `GROUP BY` expression
- **THEN** each statement fails with the unknown-function error naming `DATEPART` at that clause

#### Scenario: No close function, no guess
- **WHEN** `SELECT XYZZY(order_total) AS x FROM orders` runs
- **THEN** it fails with the unknown-function error naming `XYZZY` and no `Did you mean`

#### Scenario: Custom aggregations still run
- **WHEN** a dataset of the datasource declares a custom aggregation `my_agg`, and one statement calls `my_agg(price)` while another adds the metric `my_top AS my_agg(price)` with `WITH EXTEND` and reads `AGG(my_top)`
- **THEN** each runs as before this change

#### Scenario: UNNEST called as a function
- **WHEN** a dataset `customers` holds the list field `tags` and `SELECT UNNEST(tags) AS tag, COUNT(*) AS n FROM customers GROUP BY 1` runs
- **THEN** it fails at `SELECT` with the typed construct error naming `UNNEST`, its fix naming `CROSS JOIN UNNEST(tags)` in `FROM`, and listing no known functions

#### Scenario: UNNEST called in every position
- **WHEN** `UNNEST(tags)` is called in `WHERE`, `GROUP BY`, `ORDER BY`, nested in another call, inside a CTE and inside a subquery
- **THEN** each statement fails with the same typed construct error at that clause

### Requirement: A keyword after AS is an alias
After an explicit `AS`, in the select list and in `FROM`, any statement keyword other than `with` SHALL be read bare as
the alias, under every conformance. Without `AS`, a keyword SHALL be read as before. The alias SHALL name its column or
relation as any other alias does, and a later read of it SHALL be written in double quotes wherever a clause can begin
with that keyword.

#### Scenario: A keyword-named select alias
- **WHEN** `SELECT name AS limit FROM customers` and `SELECT name AS nulls FROM customers` run
- **THEN** each returns the column named `limit` and `nulls`, as `AS "limit"` and `AS "nulls"` do

#### Scenario: A keyword-named relation alias
- **WHEN** `SELECT "order".id FROM orders AS order` runs
- **THEN** it returns the ids of `orders`

#### Scenario: Read back in quotes
- **WHEN** `SELECT name AS limit FROM customers ORDER BY "limit"` runs
- **THEN** it returns rows ordered by that column

#### Scenario: with stays quoted
- **WHEN** `SELECT name AS with FROM customers` runs
- **THEN** it fails with the typed syntax error naming `with`, as before this change

#### Scenario: Without AS
- **WHEN** `SELECT name limit 5 FROM customers` is read
- **THEN** it fails with the typed syntax error, as before this change

### Requirement: A keyword-named alias refused bare names its quoted form
Where a bare statement keyword is refused in a place that takes a name — an ordering key, a grouping key, or an alias
written without `AS` — and the statement defines an alias of that name, the typed syntax error SHALL say the word is a
keyword there and name the alias in double quotes.

#### Scenario: An ordering key
- **WHEN** `SELECT name AS limit FROM customers ORDER BY limit` runs
- **THEN** it fails with the typed syntax error at the key, saying `limit` is a keyword and naming `"limit"`

#### Scenario: A keyword that names no alias
- **WHEN** `SELECT name FROM customers ORDER BY limit` runs
- **THEN** it fails with the typed syntax error, as before this change

### Requirement: An undefined variable names the variables setting
A statement whose `{name}` placeholder has no value SHALL fail with the typed variable error naming the variable, the
part of the statement that reads it as written, and the fix: the trailing setting `WITH (variables = (<name> = …))`.
It SHALL name no query object's key and no field by a spelling the statement did not write. This SHALL hold for a
placeholder of the statement and for a required variable of a query-backed dataset it reads. A native query's error
SHALL be unchanged.

#### Scenario: A placeholder with no value
- **WHEN** `SELECT name FROM customers WHERE tier = {t}` runs with no variables
- **THEN** it fails naming `t` and `tier = {t}`, its fix naming `WITH (variables = (t = `, and names neither `filter` nor `customers.tier`

#### Scenario: A saved query's required variable
- **WHEN** a query-backed dataset `tier_revenue` requires `tier` and `SELECT * FROM tier_revenue` runs with no variables
- **THEN** it fails naming `tier`, its fix naming `WITH (variables = (tier = `

#### Scenario: The value given
- **WHEN** the same statements end `WITH (variables = (t = 'gold'))` and `WITH (variables = (tier = 'gold'))`
- **THEN** each returns rows, as before this change

#### Scenario: A native query
- **WHEN** a native query filters by `{t}` with no variables
- **THEN** its error is exactly today's

### Requirement: An UNNEST call's refusal names its argument as written
The refusal of `UNNEST(<x>)` written as a call (Requirement: An unknown function is refused at its call) SHALL name
`<x>` as the statement writes it, in its construct and in its fix, whether the query's `FROM` holds one relation or
joins and whether `<x>` is a field or a path, and SHALL name no name SLayer minted. The call SHALL be refused as a
`FROM` item written as a function before it is read as an aggregate: never as a plain aggregate over a path
(`lang/measures`). Every SQL door SHALL report the same error.

The scenarios read the list model of `lang/readings`.

#### Scenario: A call beside a join
- **WHEN** `SELECT UNNEST(tags) AS t FROM customers CROSS JOIN products` and `SELECT UNNEST(c.tags) AS t, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY 1` run
- **THEN** the first fails with the typed construct error naming `UNNEST(tags)`, its fix naming `CROSS JOIN UNNEST(tags)`, the second naming `UNNEST(c.tags)` and `CROSS JOIN UNNEST(c.tags)`, and neither names `_rows` or `_r1`

#### Scenario: Two calls beside a join
- **WHEN** `SELECT UNNEST(tags) AS t, UNNEST(ratings) AS r FROM customers CROSS JOIN products` runs
- **THEN** it fails with the typed construct error naming `UNNEST(tags)`, and names neither `_rows` nor `_r1`

#### Scenario: A call over a path
- **WHEN** `SELECT UNNEST(buyer.tags) AS t, COUNT(*) AS n FROM orders GROUP BY 1` runs
- **THEN** it fails with the typed construct error naming `UNNEST(buyer.tags)`, its fix naming `CROSS JOIN UNNEST(buyer.tags)`, and not with `DistinctDimensionValuesError`

# lang/extensions Specification

## Purpose
The SLayer SQL extensions: the statement syntax for what Ossie Layer 2 leaves out and a native query can say — query
settings, item metadata, query-scoped extensions, NULL placement, root-less statements and native name reading.

## Requirements

### Requirement: Trailing settings set a query's settings
A query — the outermost statement or a CTE body — SHALL take one trailing `WITH (k = v, …)` after its `ORDER BY`,
`LIMIT` and `OFFSET`, whose keys set the native query's fields of the same name: `name`, `main_time_dimension`,
`whole_periods_only`, `distinct_dimension_values`, `to_many_handling`, `time_zone`, `variables`,
`population_inferred` and `ontology`. A key
SHALL mean what the native field means. `name` SHALL be accepted only on the outermost statement; a CTE's name is its
stage's name. `ontology` SHALL name the catalog the query reads: its `FROM` relation, when it has one, and the head
of each of its names are then a concept of that ontology or an earlier CTE (`ontologies/concept-queries`); it SHALL
change no rule by which the statement is read. An unknown key, a repeated key, `name` in a CTE, or a value of the
wrong type SHALL fail with a typed
error naming the key, before any database is read. `variables` given here SHALL be overridden by the `variables`
argument of the run, as a native query's are.

The key `native_names` is deprecated and SHALL be removed in 3.0. Until then it SHALL be accepted with a boolean
value and SHALL change nothing: the statement SHALL be read, and SHALL return, exactly as without it. A query
carrying it SHALL get one deprecation warning naming the key and 3.0, and naming, for each of these the query holds,
the spelling to write: a placeholder inside a string literal (the placeholder unquoted, concatenated where the
string holds more); a bare name that a column of
`FROM` and a select alias or model-scoped metric both have (the column is read). The warning SHALL be written in
the statement's terms.

#### Scenario: Settings convert to their fields
- **WHEN** `SELECT AGG(emp.emp_count) AS n FROM scott_model.emp WITH (name = 'headcount', time_zone = 'UTC', whole_periods_only = TRUE, to_many_handling = 'error', variables = (d = 10))` is converted
- **THEN** the query's `name` is `headcount`, `time_zone` is `UTC`, `whole_periods_only` is true, `to_many_handling` is `error` and `variables` is `{"d": 10}`

#### Scenario: A setting applies as its native field does
- **WHEN** `SELECT AGG(emp.emp_count) AS n FROM scott_model.emp WHERE emp.deptno = {d} WITH (variables = (d = 10))` runs, and runs again with the argument `variables={"d": 20}`
- **THEN** the first returns `n = 3` and the second `n = 5`

#### Scenario: Refused settings
- **WHEN** statements carry `WITH (nosuch = 1)`, `WITH (time_zone = 'UTC', time_zone = 'UTC')`, `WITH (whole_periods_only = 'yes')`, and a CTE body carrying `WITH (name = 's')`
- **THEN** each fails with the typed error naming the key

#### Scenario: The ontology setting
- **WHEN** `SELECT Carrier.name, AGG(count(Flight.*)) AS n FROM Carrier GROUP BY 1 WITH (ontology = 'Flights')` and `SELECT Carrier.name, AGG(count(Flight.*)) AS n GROUP BY 1 WITH (ontology = 'Flights')` are converted and run
- **THEN** each gives a query whose `ontology` is `Flights`, the first with the population `Carrier` and the second with none, and each returns the rows of that JSON query

#### Scenario: A concept and a dataset in one statement
- **WHEN** a CTE carrying `WITH (ontology = 'Flights')` selects `Route.id AS route` and `avg(Flight.departure_delay) AS d`, and the outer query, with no setting, selects `max(per_route.d)` from it
- **THEN** it returns the largest per-route average, as the JSON stage list does

#### Scenario: The deprecated key
- **WHEN** `SELECT emp.deptno, sum(emp.sal) AS total FROM scott_model.emp GROUP BY 1 HAVING total > 9000 ORDER BY 1` runs with and without `WITH (native_names = TRUE)`, and with `WITH (native_names = 'yes')`
- **THEN** the first two return `(20, 10875.00)`, `(30, 9400.00)`, the run with the key adding one deprecation warning naming `native_names` and 3.0; the third fails with the typed error naming the key

#### Scenario: The warning names what the key used to change
- **WHEN** `SELECT COUNT(*) AS n FROM orders WHERE status = '{s}' WITH (variables = (s = 'paid'), native_names = TRUE)` runs
- **THEN** its warning names `'{s}'` and the spelling `{s}`, and holds no query-object term; and `SELECT sum(customers.id * 1) AS s FROM orders WITH (native_names = TRUE)` fails with the path refusal, its fix naming `AGG(sum(customers.id * 1))`

### Requirement: Item metadata sets an entry's metadata
A select item SHALL take `WITH (k = v, …)` after its expression and alias. A dimension SHALL take `label`; a time
dimension (a `date_trunc` item) `label`, `date_range` and `dimension`; a metric `label`, `description`, `type` and
`meta`, `type` being a datatype name. Each SHALL set the native entry's field of the same name (`type` sets
`datatype`), with its native meaning: `date_range` restricts the time dimension's buckets as a native `date_range`
does. `dimension = TRUE` SHALL make a `date_trunc` item a dimension whose field is the item's expression, as a native
`dimensions` entry in object form holding that text is, rather than a time dimension. A key the item's kind does not
take, or an unknown or repeated key, SHALL fail with a typed error naming the key and the item.

#### Scenario: Metadata on each kind
- **WHEN** `SELECT emp.deptno WITH (label = 'Department'), date_trunc('year', emp.hiredate) AS y WITH (date_range = ['1981', '1982']), AGG(emp.sum_sal) AS s WITH (label = 'Payroll', type = 'Float', meta = (unit = 'USD')) FROM scott_model.emp GROUP BY 1, 2` is converted
- **THEN** the dimension's `label` is `Department`, the time dimension's `date_range` is `["1981", "1982"]`, and the metric's `label`, `datatype` and `meta` are `Payroll`, `Float` and `{"unit": "USD"}`

#### Scenario: A date_trunc item kept as a dimension
- **WHEN** `SELECT date_trunc('quarter', emp.hiredate) AS q WITH (dimension = TRUE), AGG(emp.emp_count) AS n FROM scott_model.emp GROUP BY 1` is converted
- **THEN** `q` is the dimension `{"field": "date_trunc('quarter', emp.hiredate)", "alias": "q"}` and the query has no time dimension

#### Scenario: date_range restricts the buckets
- **WHEN** `SELECT date_trunc('year', emp.hiredate) AS y WITH (date_range = '1981'), AGG(emp.emp_count) AS n FROM scott_model.emp GROUP BY 1` runs
- **THEN** it returns the one row for 1981 with `n = 10`

#### Scenario: A key the item does not take
- **WHEN** `SELECT emp.deptno WITH (date_range = '1981') FROM scott_model.emp` and `SELECT AGG(emp.sum_sal) WITH (date_range = '1981') FROM scott_model.emp` run
- **THEN** each fails with the typed error naming `date_range` and the item

### Requirement: WITH EXTEND adds query-scoped metrics and relationships
The `WITH` list of a query SHALL take `EXTEND <dataset> (<entry>, …)` entries, each adding to `<dataset>` what a
native `extensions` entry adds, visible only in that query: `METRIC <name> AS <expr> [WITH (label, description, type,
meta)]` a metric, and `RELATIONSHIP [<name>] TO <dataset> ON (<column>, …) = (<column>, …) [WITH (join_type,
cardinality, trusted, description, meta)]` a relationship. A metric's expression MAY instead be given as `WITH
(expression = (sql = …, nonportable_dialects = [(dialect = …, expression = …), …]))`, holding `sql`,
`nonportable_dialects` or both; the deprecated `dialects` key still reads, converted with a deprecation warning. A
dataset extended twice in one query, an empty expression map, a metric with both `AS <expr>` and `expression`, and any
entry a native `extensions` entry refuses SHALL fail with a typed error, the last with the native error. An `EXTEND`
in a CTE's `WITH` list SHALL extend that stage only.

#### Scenario: A query-scoped metric
- **WHEN** `WITH EXTEND emp (METRIC top_sal AS max(sal)) SELECT emp.deptno, AGG(emp.top_sal) AS t FROM scott_model.emp GROUP BY 1 ORDER BY 1` runs
- **THEN** it returns `(10, 5000.00)`, `(20, 3000.00)`, `(30, 2850.00)`

#### Scenario: A query-scoped relationship
- **WHEN** `WITH EXTEND emp (RELATIONSHIP home TO dept ON (deptno) = (deptno)) SELECT emp.ename, emp.home.dname AS home FROM scott_model.emp WHERE emp.ename = 'SMITH'` runs
- **THEN** it returns `(SMITH, RESEARCH)`

#### Scenario: Refused extensions
- **WHEN** statements hold `WITH EXTEND emp (METRIC a AS max(sal)), EXTEND emp (METRIC b AS min(sal))`, `METRIC m WITH (expression = ())`, and `METRIC m AS max(sal) WITH (expression = (sql = 'max(sal)'))`
- **THEN** each fails with the typed error naming the entry

### Requirement: NULLS DEFAULT leaves the NULL placement to the native default
An `ORDER BY` item SHALL take `NULLS DEFAULT`, which SHALL convert to an order entry with no `nulls` and place NULLs as
a native order entry with no `nulls` does.

#### Scenario: NULLS DEFAULT converts to no placement
- **WHEN** `SELECT emp.deptno, AGG(emp.sum_comm) AS c FROM scott_model.emp GROUP BY 1 ORDER BY c DESC NULLS DEFAULT` is converted and run on SQLite and on DuckDB
- **THEN** its order entry has no `nulls`, and on both department `30` comes first and `10`, `20` follow

### Requirement: A statement with no FROM is a root-less query
Under `slayer`, a statement with no `FROM` that reads a dataset SHALL convert to a query with no `population` and SHALL
return what that native query returns, or fail as it fails: rows inferred from its dimensions and metrics, and one row
when it has metrics and no dimensions. A select list reading no dataset SHALL be one row, under either conformance
(`lang/statements` › A SELECT without FROM is one row).

#### Scenario: Root-less metrics and a literal
- **WHEN** `SELECT AGG(emp.emp_count) AS n, count(dept.*) AS d` and `SELECT 1 AS one` run under `slayer`
- **THEN** the first returns the one row `(14, 4)`, and the second the one row `(1)`

#### Scenario: Root-less dimension and metric
- **WHEN** `SELECT emp.deptno, AGG(emp.emp_count) AS n GROUP BY 1 ORDER BY 1` runs under `slayer`
- **THEN** it returns `(10, 3)`, `(20, 5)`, `(30, 6)`

### Requirement: A WITH attaches by its position, and after the last select item by its keys
A `WITH` after a select item's expression or alias SHALL begin that item's metadata, and a `WITH` after the `FROM`
relation or any later clause SHALL begin the trailing settings, so that an alias named `with` SHALL be written in
double quotes. A `WITH (…)` directly after the last select item of a query with no clause after its select list SHALL
be that item's metadata when all its keys are item keys, and the trailing settings when all its keys are settings keys;
mixed keys, or an empty `WITH ()`, SHALL fail with a typed error. No key SHALL be both an item key and a settings key.

#### Scenario: Metadata and settings in one statement
- **WHEN** `SELECT AGG(emp.emp_count) AS n WITH (label = 'Headcount') FROM scott_model.emp WITH (time_zone = 'UTC')` and `SELECT AGG(emp.emp_count) AS n WITH (label = 'Headcount') WITH (time_zone = 'UTC')` are converted
- **THEN** each gives the metric the `label` `Headcount` and the query the `time_zone` `UTC`

#### Scenario: Read by its keys
- **WHEN** `SELECT AGG(emp.emp_count) AS n WITH (time_zone = 'UTC')`, `SELECT AGG(emp.emp_count) AS n WITH (label = 'x', time_zone = 'UTC')` and `SELECT AGG(emp.emp_count) AS n WITH ()` are read
- **THEN** the first sets the query's `time_zone`, and the second and third fail with the typed error

#### Scenario: An alias named with
- **WHEN** `SELECT emp.deptno AS "with" WITH (label = 'x') FROM scott_model.emp` and `SELECT emp.deptno with FROM scott_model.emp` are read
- **THEN** the first names its column `with` and labels it `x`; the second fails with a syntax error

### Requirement: Values are literals, lists and maps
A value in a `WITH (…)` SHALL be a string literal in single quotes (`''` writing a quote), a number, `TRUE`, `FALSE`,
`NULL`, a list `[v, …]` or a map `(k = v, …)`, nested to any depth; a map key SHALL be an identifier or a
double-quoted identifier. A number written with a decimal point or exponent SHALL be a float, any other an integer.

#### Scenario: Nested values
- **WHEN** a statement sets `variables = (regions = ['EU', 'US'], n = 2, x = 2.0, flag = FALSE, none = NULL, "odd key" = (a = [1, NULL]))`
- **THEN** the query's `variables` is `{"regions": ["EU", "US"], "n": 2, "x": 2.0, "flag": false, "none": null, "odd key": {"a": [1, null]}}`

### Requirement: PER aggregates in two steps
`<aggregate>( <expr> PER ( <key>, … ) )` SHALL group every aggregate of `<expr>` — an aggregate, an `AGG` call or a
bare measure, outside any nested aggregate's own argument — by the enclosing grain plus the keys, and the outer
aggregate SHALL aggregate those values back to the enclosing grain. The enclosing grain SHALL be the nearest enclosing
aggregation's grain, else the statement's grouping keys (`queries/partitioned-aggregates`, its relative `plus` and `except` partitions); so a
nested `PER` adds its keys to the enclosing `PER`'s, and under grouping sets each set's own keys are the grain. An
`AGG(m)` or bare measure SHALL have every aggregate of `m`'s definition so grouped; an aggregate that declares its own
`partition_by=` SHALL keep it. A window inside `<expr>` SHALL run over the cells at the `PER`'s grain. `<expr>` SHALL
be any expression over aggregates and columns. Each key SHALL bind as a `GROUP BY` key does (`lang/relations` › Names
in an expression resolve by one order), and a key already in the enclosing grain SHALL change nothing. Refused with a
typed error naming `PER`, before any database is read: a `<expr>` that holds no aggregate, and `PER` anywhere but as
the end of an aggregate call's argument. Under `ossie`, `PER` SHALL be refused as an extension.

#### Scenario: One level
- **WHEN** `SELECT deptno, AVG(SUM(sal) PER (job)) AS a FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 2916.67)`, `(20, 3625)`, `(30, 3133.33)`, rounded to two places

#### Scenario: Without GROUP BY
- **WHEN** `SELECT MAX(SUM(sal) PER (job)) AS m FROM scott_model.emp` runs
- **THEN** it returns the one row `8275`

#### Scenario: Nested PER
- **WHEN** `SELECT AVG(MAX(SUM(sal) PER (job)) PER (deptno)) AS a FROM scott_model.emp` runs
- **THEN** it returns the one row `5533.33`, rounded to two places

#### Scenario: An expression over measures
- **WHEN** `SELECT AVG(AGG(sum_sal) - AGG(emp_count) PER (deptno)) AS a FROM scott_model.emp` runs
- **THEN** it returns the one row `9670.33`, rounded to two places

#### Scenario: Per grouping set
- **WHEN** `SELECT deptno, AVG(SUM(sal) PER (job)) AS a FROM scott_model.emp GROUP BY ROLLUP (deptno) ORDER BY deptno NULLS LAST` runs
- **THEN** it returns `(10, 2916.67)`, `(20, 3625)`, `(30, 3133.33)` and `(NULL, 5805)`, rounded to two places

#### Scenario: A key already grouped
- **WHEN** `SELECT deptno, SUM(SUM(sal) PER (deptno)) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 8750)`, `(20, 10875)`, `(30, 9400)`

#### Scenario: Misplaced PER
- **WHEN** `SELECT AVG(sal PER (job)) FROM scott_model.emp` and `SELECT deptno, AGG(sum_sal) PER (job) FROM scott_model.emp GROUP BY deptno` run
- **THEN** each fails with the typed error naming `PER`, before any database is read

### Requirement: WITH FILL fills a PER key
A `PER` key written `<key> WITH FILL [FROM ( <query> ) | FROM <field>]` SHALL give the inner aggregates a cell for every value of
the key in the fill set, combined with each value of the other `PER` keys and the enclosing grain, a cell with no rows
taking the aggregate's empty value; a fill SHALL change the `PER`'s values and never the statement's rows. The fill
set SHALL be the distinct non-NULL values of the one column `<query>` returns, after its own `WHERE`, `ORDER BY` and
row limit; with `FROM <field>`, a field of a dataset or a stage, it SHALL be the fill set of `fill(<key>, <field>)`
(`queries/partitioned-aggregates` › A filled inner level crosses its fill set with the other keys' tuples), the
statement's row filters reading the field's dataset, directly or over its to-one hops, restricting it; without `FROM`, a time-spine bucket (`date_trunc('<unit>', time_spine.timestamp)`) SHALL fill from the
spine within the statement's bounds on `time_spine.timestamp`, and any other key, a row-level expression with a home dataset, from its own values over that
dataset's rows. Refused with a typed error before any database is read: `WITH FILL`
without `FROM` on an aggregate-valued key or one with no home dataset, a `<query>` returning more than one column (`SubqueryShapeError`), and a correlated
`<query>`. A `<query>` returning no rows SHALL fill nothing. Under `ossie`, `WITH FILL` SHALL be refused as an
extension.

#### Scenario: From a subquery
- **WHEN** `SELECT AVG(COALESCE(AGG(emp_count), 0) PER (deptno WITH FILL FROM (SELECT deptno FROM scott_model.dept))) AS a FROM scott_model.emp` runs
- **THEN** it returns the one row `3.5`: department 40 counts as 0, where the same statement without `WITH FILL` returns `4.67`

#### Scenario: From a field's own values
- **WHEN** `SELECT AVG(COALESCE(AGG(emp_count), 0) PER (dept.deptno WITH FILL)) AS a FROM scott_model.emp` runs
- **THEN** it returns the one row `3.5`

#### Scenario: The fill set is distinct and non-NULL
- **WHEN** the subquery scenario's fill query is `SELECT deptno FROM scott_model.dept UNION ALL SELECT deptno FROM scott_model.dept UNION ALL SELECT NULL`, and then `SELECT deptno FROM scott_model.dept WHERE deptno > 100`
- **THEN** the first returns `3.5` and the second `4.67`

#### Scenario: Refused fills
- **WHEN** `PER (1 WITH FILL)`, `PER (deptno WITH FILL FROM (SELECT deptno, dname FROM scott_model.dept))` and a fill query reading a column of the enclosing statement run
- **THEN** each fails with the typed error naming the fill, before any database is read

#### Scenario: From an expression's own values
- **WHEN** `SELECT AVG(COALESCE(AGG(emp_count), 0) PER (dept.deptno * 1 WITH FILL)) AS a FROM scott_model.emp` runs
- **THEN** it returns the one row `3.5`: the key's values over `dept`'s rows include department 40

#### Scenario: From a field
- **WHEN** `SELECT AVG(COALESCE(AGG(emp_count), 0) PER (deptno WITH FILL FROM dept.deptno)) AS a FROM scott_model.emp` runs
- **THEN** it returns the one row `3.5`

### Requirement: PARTITION BY EXCLUDING partitions by the enclosing grain less its keys
A window over aggregates written `OVER (PARTITION BY EXCLUDING <key>, … …)` SHALL partition by every member of the
enclosing grain except the listed keys (`queries/partitioned-aggregates`, its relative `plus` and `except` partitions); `EXCLUDING` SHALL
apply to the whole list, and a listed key outside the grain SHALL change nothing but still bind. A row-level window
written with `EXCLUDING` SHALL fail with the typed error naming it, before any database is read. Under `ossie`,
`EXCLUDING` SHALL be refused as an extension.

#### Scenario: A department total on each job row
- **WHEN** `SELECT deptno, job, AGG(sum_sal) AS s, SUM(AGG(sum_sal)) OVER (PARTITION BY EXCLUDING job) AS t FROM scott_model.emp GROUP BY deptno, job` runs
- **THEN** each row's `t` is its department's payroll: `8750` on department 10's rows, `10875` on 20's, `9400` on 30's

#### Scenario: A row-level window
- **WHEN** `SELECT ename, SUM(sal) OVER (PARTITION BY EXCLUDING job) AS t FROM scott_model.emp` runs
- **THEN** it fails with the typed error naming `EXCLUDING`, before any database is read

### Requirement: QUALIFY filters after windows
A `SELECT` SHALL take `QUALIFY <condition>` after `HAVING`. It SHALL be applied in SQL's clause order: after `WHERE`,
grouping, `HAVING` and every window of the `SELECT`, before `DISTINCT`, `ORDER BY` and the row limit. Its condition
SHALL read what `HAVING` reads in an aggregated `SELECT` and what the select list reads otherwise, windows included,
and a select alias where no column has that name, as `HAVING` does; it SHALL take no ordinal. A `QUALIFY` holding no
window SHALL be a filter at that point. Under `ossie`, `QUALIFY` SHALL be refused as an extension.

#### Scenario: Over a row-level window
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno = 10 QUALIFY RANK() OVER (ORDER BY sal DESC) <= 2 ORDER BY ename` runs
- **THEN** it returns `CLARK`, `KING`

#### Scenario: Over a window of aggregates
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno QUALIFY RANK() OVER (ORDER BY AGG(sum_sal) DESC) = 1` runs
- **THEN** it returns `(20, 10875)`

#### Scenario: After HAVING
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno HAVING AGG(sum_sal) < 10000 QUALIFY RANK() OVER (ORDER BY AGG(sum_sal) DESC) = 1` runs
- **THEN** it returns `(30, 9400)`

#### Scenario: A select alias
- **WHEN** `SELECT ename, RANK() OVER (ORDER BY sal DESC) AS r FROM scott_model.emp QUALIFY r <= 2 ORDER BY ename` runs
- **THEN** it returns `FORD`, `KING`, `SCOTT`

#### Scenario: Before DISTINCT and LIMIT
- **WHEN** `SELECT DISTINCT deptno FROM scott_model.emp QUALIFY ROW_NUMBER() OVER (PARTITION BY deptno ORDER BY sal DESC, ename) = 1 ORDER BY deptno LIMIT 2` runs
- **THEN** it returns `10`, `20`

### Requirement: WITH FILL fills a GROUP BY key
A `GROUP BY` key written `<key> WITH FILL [FROM ( <query> )]` SHALL be a filled dimension (`queries/population` › A
filled dimension lists every value of its fill set as a row), its fill set taken as for a `PER` key (`WITH FILL fills a
PER key`), and SHALL return the rows the same query returns in JSON. Inside `GROUPING SETS`, `ROLLUP` or `CUBE` the key
SHALL be filled in each grouping set that holds it and in no other, where it reads the grouping NULL and nothing is
crossed. `WITH FILL` SHALL be told apart from the statement's trailing `WITH ( <settings> )`. A JSON query with filled
dimensions SHALL print as `GROUP BY … WITH FILL`, `fill(k, V)` for a field `V` as `k WITH FILL FROM V`, and parse back
to the same query. Refused with a typed error before any database is read: a `WITH` after a `GROUP BY` key followed by
neither `FILL` nor `(`, a `FROM` followed by neither a parenthesised query nor a field, a `<query>` returning more than one column (`SubqueryShapeError`), and a correlated `<query>`.
Under `ossie`, `WITH FILL` on a `GROUP BY` key SHALL be refused as an extension.

#### Scenario: Every department as a row
- **WHEN** `SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno WITH FILL FROM (SELECT deptno FROM scott_model.dept) ORDER BY deptno` runs, and then `SELECT dept.deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY dept.deptno WITH FILL ORDER BY 1`
- **THEN** each returns `(10, 3)`, `(20, 5)`, `(30, 6)`, `(40, 0)`, where the statements without `WITH FILL` return no department 40

#### Scenario: A field's own values
- **WHEN** `SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno WITH FILL ORDER BY deptno` runs
- **THEN** it returns departments 10, 20 and 30 only: `emp.deptno`'s own values hold no 40

#### Scenario: A fill from a field takes the statement's filters
- **WHEN** `SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp WHERE dept.loc <> 'BOSTON' GROUP BY deptno WITH FILL FROM dept.deptno ORDER BY deptno` runs, and again with `FROM (SELECT deptno FROM scott_model.dept)`
- **THEN** the first returns `(10, 3)`, `(20, 5)`, `(30, 6)`: the filter reads `dept`, so department 40 is no fill value; the second also returns `(40, 0)`, a subquery taking only its own `WHERE`

#### Scenario: The SQL matrix is the JSON matrix
- **WHEN** `SELECT tier_last_year, tier_this_year, COUNT(*) AS n FROM transitions GROUP BY tier_last_year WITH FILL, tier_this_year WITH FILL` runs over the grid seed (`queries/population`)
- **THEN** it returns the 16 rows of the JSON tier matrix, with the same values

#### Scenario: A filled key in ROLLUP
- **WHEN** `SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY ROLLUP (deptno WITH FILL FROM (SELECT deptno FROM scott_model.dept)) ORDER BY deptno NULLS LAST` runs
- **THEN** it returns `(10, 3)`, `(20, 5)`, `(30, 6)`, `(40, 0)`, `(NULL, 14)`: the grand total is not crossed with the departments

#### Scenario: A filled key in CUBE
- **WHEN** `SELECT deptno, job, GROUPING(deptno) AS g, AGG(emp_count) AS n FROM scott_model.emp GROUP BY CUBE (deptno WITH FILL FROM (SELECT deptno FROM scott_model.dept), job)` runs
- **THEN** the rows with `g = 1` are exactly those of the same statement without `WITH FILL`, and the rows with `g = 0` hold department 40 with `n = 0` for `job` NULL in the `(deptno)` set and for every job in the `(deptno, job)` set

#### Scenario: An empty input
- **WHEN** `SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = 99 GROUP BY ROLLUP (deptno WITH FILL FROM (SELECT deptno FROM scott_model.dept)) ORDER BY deptno NULLS LAST` runs
- **THEN** it returns `(10, 0)`, `(20, 0)`, `(30, 0)`, `(40, 0)` and the grand total `(NULL, 0)`: the filter reads `emp`, never the fill query

#### Scenario: WITH FILL before trailing settings
- **WHEN** the department statement ends `GROUP BY deptno WITH FILL FROM (SELECT deptno FROM scott_model.dept) WITH (time_zone = 'UTC')`
- **THEN** it returns the same four rows

#### Scenario: A JSON fill prints as SQL
- **WHEN** the JSON tier matrix, and the grid seed's `fill(orders.customer_id, customers.id)` by `count(orders.*)` filtered to `customers.region = 'N'`, are printed as SLayer SQL and parsed back
- **THEN** the first statement holds `GROUP BY transitions.tier_last_year WITH FILL, transitions.tier_this_year WITH FILL`, the second `GROUP BY orders.customer_id WITH FILL FROM customers.id`, and each parsed query equals its JSON query and returns its rows: customer 1 only for the second

#### Scenario: Malformed and refused fills
- **WHEN** `GROUP BY deptno WITH`, `GROUP BY deptno WITH FILL FROM SELECT deptno FROM scott_model.dept`, `GROUP BY deptno WITH FILL FROM (SELECT deptno, dname FROM scott_model.dept)`, a fill query reading a column of the enclosing statement, and the department statement under `ossie` run
- **THEN** each fails with its typed error before any database is read, the fourth naming the correlated fill and the last the extension

### Requirement: WITH EXTEND extends a composite dataset as the statement reads it
An `EXTEND` entry naming a composite dataset SHALL extend the dataset the statement reads under that name: a
relationship's keys SHALL name the fields the composite exposes, and the statement SHALL return what the native query
with the same `extensions` entry returns. An entry the native query refuses SHALL fail with the native error.

#### Scenario: A relationship keyed on a composite's field
- **WHEN** `WITH EXTEND pc (RELATIONSHIP TO customers ON (customer_id) = (id)) SELECT pc.customer_id FROM pc` runs, `pc` a composite dataset exposing `customer_id`, defined in turn by a key, by a shared field, and over a base member
- **THEN** each returns the rows of the native query with that extension

#### Scenario: A key the composite does not expose
- **WHEN** the same statement keys the relationship on `(no_such_field)`
- **THEN** it fails with the error the native query with that extension fails with

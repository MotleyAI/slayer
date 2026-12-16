# lang/extensions Specification

## Purpose
The SLayer SQL extensions: the statement syntax for what Ossie Layer 2 leaves out and a native query can say — query
settings, item metadata, query-scoped extensions, NULL placement, root-less statements and native name reading.

## Requirements

### Requirement: Trailing settings set a query's settings
A query — the outermost statement or a CTE body — SHALL take one trailing `WITH (k = v, …)` after its `ORDER BY`,
`LIMIT` and `OFFSET`, whose keys set the native query's fields of the same name: `name`, `main_time_dimension`,
`whole_periods_only`, `distinct_dimension_values`, `to_many_handling`, `time_zone`, `variables`,
`population_inferred` and `ontology`, plus `native_names` (`lang/extensions` › native_names reads a SELECT as a native query). A key
SHALL mean what the native field means. `name` SHALL be accepted only on the outermost statement; a CTE's name is its
stage's name. `ontology` SHALL be accepted only on a query that also sets `native_names = TRUE`, whose `FROM` relation
is then a concept or an earlier CTE (`ontologies/concept-queries`). An unknown key, a repeated key, `name` in a CTE,
`ontology` without `native_names = TRUE`, or a value of the wrong type SHALL fail with a typed
error naming the key, before any database is read. `variables` given here SHALL be overridden by the `variables`
argument of the run, as a native query's are.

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
- **WHEN** `SELECT Carrier.name, count(Flight.*) AS n FROM Carrier GROUP BY 1 WITH (ontology = 'Flights', native_names = TRUE)` is converted, and the same statement without `native_names` is converted
- **THEN** the first gives a query whose `ontology` is `Flights` and whose population is `Carrier`, and the second fails with the typed error naming `ontology`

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

### Requirement: native_names reads a SELECT as a native query
Under the setting `native_names = TRUE`, every expression of that query SHALL be read as a native query reads it in the
position it converts to, with the `FROM` relation as the population: a name SHALL NOT resolve to a column by SQL scope,
and a `GROUP BY` key SHALL name a select item. An aggregate whose argument holds an aggregate SHALL read with its native
meaning, and a `{name}` inside a string literal SHALL bind as it does in native text. A CTE whose own query carries `native_names = TRUE` SHALL have the
columns of its stage's native result, named as a later native stage reads them. An `AGG` of a measure carried through
a CTE SHALL fail with a typed error under it.

#### Scenario: A bare alias reads as the native query reads it
- **WHEN** `SELECT emp.deptno, sum(emp.sal) AS total FROM scott_model.emp GROUP BY 1 HAVING total > 9000 ORDER BY 1 WITH (native_names = TRUE)` runs
- **THEN** it returns `(20, 10875.00)`, `(30, 9400.00)`, as the native query with that alias and filter does

#### Scenario: A stage column by its native name
- **WHEN** `WITH s AS (SELECT emp.deptno, sum(emp.sal) FROM scott_model.emp GROUP BY 1 WITH (native_names = TRUE)) SELECT max(s.sal_sum) AS m FROM s WITH (native_names = TRUE)` runs
- **THEN** it returns `m = 10875.00`

### Requirement: Values are literals, lists and maps
A value in a `WITH (…)` SHALL be a string literal in single quotes (`''` writing a quote), a number, `TRUE`, `FALSE`,
`NULL`, a list `[v, …]` or a map `(k = v, …)`, nested to any depth; a map key SHALL be an identifier or a
double-quoted identifier. A number written with a decimal point or exponent SHALL be a float, any other an integer.

#### Scenario: Nested values
- **WHEN** a statement sets `variables = (regions = ['EU', 'US'], n = 2, x = 2.0, flag = FALSE, none = NULL, "odd key" = (a = [1, NULL]))`
- **THEN** the query's `variables` is `{"regions": ["EU", "US"], "n": 2, "x": 2.0, "flag": false, "none": null, "odd key": {"a": [1, null]}}`

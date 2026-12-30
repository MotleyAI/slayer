## MODIFIED Requirements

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

## ADDED Requirements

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

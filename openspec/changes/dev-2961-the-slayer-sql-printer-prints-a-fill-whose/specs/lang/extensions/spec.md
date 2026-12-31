## MODIFIED Requirements

### Requirement: WITH FILL fills a GROUP BY key
A `GROUP BY` key written `<key> WITH FILL [FROM ( <query> ) | FROM <field>]` SHALL be a filled dimension
(`queries/population` › A filled dimension lists every value of its fill set as a row), its fill set taken as for a
`PER` key (`WITH FILL fills a PER key`), and SHALL return the rows the same query returns in JSON. Inside
`GROUPING SETS`, `ROLLUP` or `CUBE` the key SHALL be filled in each grouping set that holds it and in no other, where
it reads the grouping NULL and nothing is crossed. `WITH FILL` SHALL be told apart from the statement's trailing
`WITH ( <settings> )`.

What follows `FROM` SHALL be read as a `PER` key's is: a parenthesis opens a fill query when the first word past the
opening parentheses is `SELECT` or `WITH`; anything else, save a bare `SELECT` or `WITH`, is one expression, the
fill's field.

A JSON query with filled dimensions SHALL print as `GROUP BY … WITH FILL`, `fill(k)` as `k WITH FILL` and `fill(k, V)`
as `k WITH FILL FROM V` for every `V`. `V` SHALL be written as the query reads it, comments dropped, as `lang/printer`
writes expression text, and in parentheses where a clause word or a comma of it would end it in a statement. A printed
query that runs SHALL convert back to a query generating the same SQL; one refused for its `V` SHALL print a statement
that parses and is refused when converted.

Refused with a typed error before any database is read: a `WITH` after a `GROUP BY` key followed by neither `FILL`
nor `(`; a `FROM` followed by a bare `SELECT` or `WITH`; a `FROM` expression that is no column the statement reads,
with the error a `PER` key's fill field gives, naming the fill and `WITH FILL FROM (<query>)` as the fix; a `<query>`
returning more than one column (`SubqueryShapeError`); and a correlated `<query>`.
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
- **WHEN** `GROUP BY deptno WITH`, `GROUP BY deptno WITH FILL FROM SELECT deptno FROM scott_model.dept`, `GROUP BY deptno WITH FILL FROM (SELECT deptno, dname FROM scott_model.dept)`, a fill query reading a column of the enclosing statement, `GROUP BY deptno WITH FILL FROM 1`, `GROUP BY deptno WITH FILL FROM dept.deptno + 1`, and the department statement under `ossie` run
- **THEN** each fails with its typed error before any database is read: the first two as syntax errors, the fourth naming the correlated fill, the fifth and sixth with the fill-field error naming the fill and `WITH FILL FROM (<query>)`, and the last naming the extension

#### Scenario: A fill field in parentheses, quoted, and on a time dimension
- **WHEN** on the spine seed (`queries/population`) queries by `count(orders.*)` listing, in turn, `fill(orders.customer_id, (customers.id))`, `fill(orders.customer_id, "customers"."id")`, and the time dimension `{"field": "fill(orders.order_date, calendar.date)", "granularity": "month"}` filtered to `calendar.date < '2025-04-01'`, are printed and converted back
- **THEN** the statements hold `WITH FILL FROM (customers.id)`, `WITH FILL FROM "customers"."id"` and `date_trunc('month', orders.order_date) WITH FILL FROM calendar.date`, and each converted query generates its original's SQL and returns its rows

#### Scenario: A fill whose values are no field prints and is refused when read
- **WHEN** `{"population": "emp", "dimensions": ["fill(emp.deptno, [10, 20])"], "metrics": ["count(*)"]}`, and the same with `fill(emp.deptno, dept.deptno + 1)` and with `fill(emp.deptno, order)`, are printed, and each statement is parsed and the first two are run
- **THEN** they hold `GROUP BY emp.deptno WITH FILL FROM ([10, 20])`, `GROUP BY emp.deptno WITH FILL FROM dept.deptno + 1` and `GROUP BY emp.deptno WITH FILL FROM (order)`, nothing is read while printing, each statement parses, and each of the first two fails with the fill-field error before any database is read, as its JSON query fails with its own

#### Scenario: Parentheses after FROM
- **WHEN** the department statement groups by `deptno WITH FILL FROM ((SELECT deptno FROM scott_model.dept))`, and then by `deptno WITH FILL FROM (dept.deptno)`
- **THEN** the first returns the four rows of the fill query, and the second the rows of `WITH FILL FROM dept.deptno`

#### Scenario: A fill field before trailing settings and in ROLLUP
- **WHEN** the department statement ends `GROUP BY deptno WITH FILL FROM dept.deptno WITH (time_zone = 'UTC')`, and another groups by `ROLLUP (deptno WITH FILL FROM dept.deptno)`
- **THEN** the first returns `(10, 3)`, `(20, 5)`, `(30, 6)`, `(40, 0)`, and the second those rows and the grand total `(NULL, 14)`

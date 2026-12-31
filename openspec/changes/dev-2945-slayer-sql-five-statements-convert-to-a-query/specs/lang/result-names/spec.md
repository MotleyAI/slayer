## ADDED Requirements

### Requirement: An alias is the converted query's alias
A select item's alias SHALL be the alias of the entry it converts to, whatever characters it holds, and every text of
the converted query that reads it — an order entry, a filter, a later stage reading the stage's column — SHALL name
it by that alias. Only an alias that repeats an earlier select item's alias, compared without regard to letter case,
or an alias reading as a dotted path, such as `a.b`, on a column of a stage the statement converts to, SHALL convert
to another alias, one no alias of the statement takes; the result column keeps the name
`A column is named by its alias, its reference, or its text` gives it.

#### Scenario: Aliases that are no identifiers
- **WHEN** `SELECT DISTINCT lib.s AS "a""b" FROM lib`, `SELECT sum(orders.amount) AS "Grand Total" FROM orders` and `SELECT count(t.*) AS "a.b%" FROM t` are converted
- **THEN** the entries are aliased `a"b`, `Grand Total` and `a.b%`

#### Scenario: An alias read by ORDER BY, HAVING and an outer query
- **WHEN** `SELECT orders.status, sum(orders.amount) AS "Grand Total" FROM orders GROUP BY 1 HAVING "Grand Total" > 0 ORDER BY "Grand Total" DESC` runs, and again wrapped as `SELECT "Grand Total" FROM (…) t ORDER BY "Grand Total"`, and both again with the alias `a.b%`
- **THEN** each returns the sums in descending order, in a column named by the alias, and no converted query holds another alias for it

#### Scenario: Two quoted aliases that repeat
- **WHEN** `SELECT job AS "x(y)", ename AS "X(Y)" FROM scott_model.emp` is converted and run
- **THEN** the first entry is aliased `x(y)`, the second an alias that is neither, and the columns are `x(y)` and `X(Y)_1`

#### Scenario: A dotted alias on a stage column
- **WHEN** `WITH s AS (SELECT deptno, SUM(sal) AS "a.b" FROM scott_model.emp GROUP BY deptno) SELECT s."a.b" FROM s`
  and `SELECT DISTINCT SUM(sal) AS "Total.salary" FROM scott_model.emp GROUP BY deptno` run
- **THEN** each returns its sums in a column named `a.b` and `Total.salary`

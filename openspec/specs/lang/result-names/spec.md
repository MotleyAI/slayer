# lang/result-names Specification

## Purpose
The names and order of the columns a SLayer SQL statement returns, so that a caller, a later SQL door and a
subquery's consumer all see the same column for the same select item.

## Requirements

### Requirement: Result columns follow the select list
A statement's result SHALL have one column per select item, in select-list order, `*` expanding in place to
its relation's columns in their declared order. The response's column list and every row SHALL use these
names and this order, under every conformance.

#### Scenario: Measures and fields interleaved
- **WHEN** `SELECT AGG(emp_count) AS n, deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno` runs
- **THEN** the columns are `n`, `deptno`, `s` in that order

#### Scenario: Star expands in place
- **WHEN** `SELECT loc AS place, * FROM scott_model.dept` runs under `slayer`
- **THEN** the columns are `place`, `deptno`, `dname`, `loc`

### Requirement: A column is named by its alias, its reference, or its text
A result column's name SHALL be: the select item's alias; else, for an item that is one column reference or
`AGG` of one, that column's name without qualifier; else the item's source text with every run of whitespace
and comments collapsed to one space and none at its ends. A name SHALL keep the letter case it was written
in. An alias SHALL be the name whatever characters it holds, and SHALL be read wherever SLayer SQL reads an
alias (`ORDER BY`, `GROUP BY`, an outer query) by that exact name, distinct from every field, every other alias and every other
name that differs from it only in characters an identifier cannot hold. Where a name repeats one earlier in the
select list, compared without regard to letter case, the later column SHALL be suffixed `_1`, `_2`, … with the
first number that makes it unique.

#### Scenario: Alias, reference and AGG of a reference
- **WHEN** `SELECT e.deptno, AGG(e.sum_sal), AGG(emp_count) AS headcount FROM scott_model.emp e GROUP BY e.deptno` runs
- **THEN** the columns are `deptno`, `sum_sal`, `headcount`

#### Scenario: An unaliased expression
- **WHEN** `SELECT deptno, AGG(sum_sal)  /  AGG(emp_count) FROM scott_model.emp GROUP BY deptno` runs
- **THEN** the second column is named `AGG(sum_sal) / AGG(emp_count)`

#### Scenario: A repeated name
- **WHEN** `SELECT deptno, deptno, sal AS DEPTNO FROM scott_model.emp` runs
- **THEN** the columns are `deptno`, `deptno_1`, `DEPTNO_2`

#### Scenario: A subquery's column is read by its name
- **WHEN** `SELECT hire_year FROM (SELECT EXTRACT(YEAR FROM hiredate) AS hire_year FROM scott_model.emp) t GROUP BY hire_year ORDER BY hire_year` runs
- **THEN** it returns `1980`, `1981`, `1982`, `1987`

#### Scenario: Aliases that are no identifiers
- **WHEN** `SELECT job AS "a b", COUNT(*) AS "a_b", SUM(sal) AS "SUM(sal)", MAX(sal) AS "sal" FROM scott_model.emp GROUP BY "a b" ORDER BY "SUM(sal)" DESC` runs, and again wrapped as `SELECT "a b", "SUM(sal)" FROM (…) t ORDER BY "a b"`
- **THEN** the columns are `a b`, `a_b`, `SUM(sal)`, `sal`, the rows are one per job ordered by salary sum, and the outer query returns `a b` and `SUM(sal)` ordered by job

#### Scenario: Two quoted aliases that repeat
- **WHEN** `SELECT job AS "x(y)", ename AS "X(Y)" FROM scott_model.emp` runs
- **THEN** the columns are `x(y)` and `X(Y)_1`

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

# lang/relations Specification

## Purpose
How a SLayer SQL statement names a relation, which columns a relation has, and how a name in an expression
resolves to a column, a relation or a relationship path.

## Requirements

### Requirement: A relation is a dataset named through its semantic model
In `FROM`, a relation name SHALL be `<model>.<dataset>` or the bare `<dataset>`, each part an identifier or a
double-quoted identifier. `<model>` SHALL be the name of the semantic model holding the dataset, the
datasource model included, and SHALL never be read as a relationship path. The datasource model, named as the
datasource, SHALL hold every dataset of the datasource that no semantic model declares; where a semantic model has
that name, those datasets SHALL be named through it beside the datasets it declares, and its model-scoped metrics
SHALL NOT apply to them. A bare name SHALL resolve as a
native query's `population` does. A name matching no dataset, a `<model>` that does not hold the dataset, and
a bare name matching datasets of several models with no rule choosing one SHALL each fail with a typed error
naming the name and the candidates. A semantic model's own name SHALL NOT be a relation. A CTE name SHALL shadow a
dataset of the same bare name for the rest of the statement.

#### Scenario: Two-part and bare names
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp` and `SELECT AGG(emp_count) AS n FROM emp` run on the scott model
- **THEN** both return the one row `n = 14`

#### Scenario: Quoted parts
- **WHEN** `SELECT AGG(emp_count) AS n FROM "scott_model"."emp"` runs
- **THEN** it returns `n = 14`

#### Scenario: Unknown relation and wrong model
- **WHEN** `SELECT 1 AS x FROM scott_model.nosuch` and `SELECT 1 AS x FROM other_model.emp` run
- **THEN** each fails with the typed error naming the name; the first lists the model's datasets

#### Scenario: A semantic model is not a relation
- **WHEN** `SELECT AGG(sum_sal) AS sum_sal FROM scott_model` runs
- **THEN** it fails with the typed error naming `scott_model`, before any database is read

#### Scenario: A CTE shadows a dataset
- **WHEN** `WITH emp AS (SELECT deptno FROM scott_model.dept) SELECT deptno FROM emp` runs
- **THEN** it returns the four department numbers, read from the CTE

#### Scenario: A standalone dataset beside a model named like its datasource
- **WHEN** datasource `sales` holds a semantic model `sales` declaring `orders`, a dataset `returns` is then saved with no semantic model, and `SELECT COUNT(*) AS n FROM sales.returns`, `SELECT COUNT(*) AS n FROM returns` and `SELECT COUNT(*) AS n FROM sales.orders` run
- **THEN** each returns its dataset's count; `returns` is a member of `sales` (its datasource model), so a model-scoped metric of `sales` applies to it as to `orders`

### Requirement: A relation's columns are its fields and its measures
A dataset relation SHALL have one column per field and one measure column per dataset metric, of type `T
measure` where `T` is the metric's type; a query-backed dataset is such a relation, the view of Layer 2 §7.7, its
fields the columns of its final stage and its measure columns the metrics it declares
(`queries/query-backed-inline`). A model-scoped metric SHALL NOT be a column of any relation. A
subquery or CTE SHALL have one column per select item, named as `lang/result-names` names it; a select item
that carries or defines a measure SHALL be a measure column, and every other item a field. A CTE whose own query
carries `native_names = TRUE` SHALL instead have the columns of its stage's native result, named as a later native
stage reads them (`lang/extensions`). Two columns of one subquery with the same name SHALL make a reference to that
name fail as ambiguous.

#### Scenario: A metric is a measure column
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno` runs
- **THEN** `deptno` resolves to the field and `sum_sal` to the measure column, and the rows are `(10, 8750.00)`, `(20, 10875.00)`, `(30, 9400.00)`

#### Scenario: An unknown column
- **WHEN** `SELECT nosuch FROM scott_model.emp` runs
- **THEN** it fails with a typed error naming `nosuch` and listing the relation's columns

#### Scenario: A view's measure column
- **WHEN** a query-backed dataset `clerks` holds the raw rows `empno`, `deptno`, `sal` of `emp` where `job = 'CLERK'` and declares the metric `clerk_sal` as `SUM(sal)`, and `SELECT deptno, AGG(clerk_sal) AS s FROM clerks GROUP BY deptno ORDER BY deptno` runs under each conformance
- **THEN** it returns `(10, 1300.00)`, `(20, 1900.00)`, `(30, 950.00)`

#### Scenario: A native-named CTE column
- **WHEN** `WITH s AS (SELECT emp.deptno, sum(emp.sal) FROM scott_model.emp GROUP BY 1 WITH (native_names = TRUE)) SELECT s.deptno, s.sal_sum FROM s ORDER BY 1` runs under `slayer`
- **THEN** it returns `(10, 8750.00)`, `(20, 10875.00)`, `(30, 9400.00)`

### Requirement: Names in an expression resolve by one order
A bare name in an expression SHALL resolve to the one column of `FROM`'s relations that has it, else (where
`lang/conformance` allows) as a native query resolves a bare name in the position the expression converts to: a select
alias of the statement in any clause, then a model-scoped metric. A bare name that two columns of `FROM` have SHALL
fail with a typed error naming the relations; a `USING` or `NATURAL` key SHALL be one column, and the two columns it
merges SHALL be read only qualified. A dotted name `a.b…` SHALL resolve, first match winning: `a` as a `FROM` alias;
`a` as the name of a relation of `FROM` that has no alias; `a.b` as `<model>.<dataset>` naming a relation of `FROM`;
else, where `lang/conformance` allows, as a native query resolves it: a relationship path from the relation, a dataset
reached from it, `<dataset>.*` as that dataset's row, or a column of a stage by its native name. An alias SHALL hide
its relation's own name. In `ORDER BY`, a bare name SHALL resolve to a select alias first, then to a column; in
`GROUP BY`, to a column first, then to a select alias. A whole-number literal in `GROUP BY` or `ORDER BY` SHALL name
the select item at that 1-based position; one outside the select list SHALL fail with a typed error. Under
`native_names = TRUE` every name SHALL instead resolve as a native query resolves it (`lang/extensions`).

#### Scenario: Alias, relation name and model-qualified name
- **WHEN** `SELECT e.deptno FROM scott_model.emp e`, `SELECT emp.deptno FROM scott_model.emp` and `SELECT scott_model.emp.deptno FROM scott_model.emp` run
- **THEN** each returns the fourteen `deptno` values

#### Scenario: An alias hides the relation name
- **WHEN** `SELECT emp.deptno FROM scott_model.emp e` runs under `ossie-l2`
- **THEN** it fails with a typed error naming `emp`

#### Scenario: A column two relations have
- **WHEN** `SELECT deptno FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno` runs
- **THEN** it fails with the typed error naming `deptno`, `e` and `d`

#### Scenario: A column one relation has
- **WHEN** `SELECT dname, AGG(emp_count) AS n FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno GROUP BY dname ORDER BY dname` runs
- **THEN** `dname` resolves to `d.dname` and `emp_count` to `e`'s measure, and the rows are `(ACCOUNTING, 3)`, `(RESEARCH, 5)`, `(SALES, 6)`

#### Scenario: Ordinals and aliases as keys
- **WHEN** `SELECT EXTRACT(YEAR FROM hiredate) AS hire_year, AGG(emp_count) AS emp_count FROM scott_model.emp GROUP BY 1 ORDER BY hire_year` runs
- **THEN** it returns `(1980, 1)`, `(1981, 10)`, `(1982, 1)`, `(1987, 2)` in that order

#### Scenario: An ordinal outside the select list
- **WHEN** `SELECT deptno FROM scott_model.emp ORDER BY 3` runs
- **THEN** it fails with the typed error naming the ordinal

#### Scenario: A select alias equal to a field name
- **WHEN** `SELECT sal * 2 AS sal FROM scott_model.emp WHERE sal > 2900 ORDER BY sal` runs
- **THEN** `WHERE` reads the field `sal` and `ORDER BY` the alias, and the rows are `5950.00`, `6000.00`, `6000.00`, `10000.00`

#### Scenario: A select alias in HAVING and WHERE
- **WHEN** `SELECT emp.deptno, sum(emp.sal) AS total FROM scott_model.emp GROUP BY 1 HAVING total > 9000 ORDER BY 1` and the same with `WHERE total > 9000` in place of the `HAVING` run under `slayer`
- **THEN** each returns `(20, 10875.00)`, `(30, 9400.00)`

#### Scenario: A row count and a reached dataset
- **WHEN** `SELECT dept.dname, count(emp.*) AS n FROM scott_model.emp GROUP BY 1 ORDER BY 1` runs under `slayer`
- **THEN** it returns `(ACCOUNTING, 3)`, `(RESEARCH, 5)`, `(SALES, 6)`

### Requirement: FROM joins relations
A `FROM` holding joins SHALL be the joined relation of `queries/joined-relations` › A population may be a joined
relation, each operand a dataset relation, a CTE or a subquery under its alias, with SQL's rows
(`queries/joined-relations` › A joined relation's rows are SQL's rows). A relation without an alias SHALL be named by
its dataset or CTE name; two relations of one `FROM` with the same name SHALL fail with a typed error naming it. `ON`
SHALL read the relations to its left and its own. `USING (k, …)` SHALL join on the equality of each `k` of the two
sides, and `NATURAL` on every column name both sides share; each such `k` SHALL then be one column of the joined
relation, read unqualified, holding the left side's value for `INNER` and `LEFT`, the right side's for `RIGHT`, and the
first non-NULL of the two for `FULL`, while each side's own `k` stays readable qualified. A relation's columns SHALL be
readable through `<alias>.*` and, with `*`, every relation's columns in `FROM` order, each `USING` or `NATURAL` key once.

#### Scenario: A join of two datasets
- **WHEN** `SELECT d.dname, AGG(e.sum_sal) AS sum_sal, AGG(e.emp_count) AS emp_count FROM scott_model.emp AS e JOIN scott_model.dept AS d ON e.deptno = d.deptno GROUP BY d.dname ORDER BY d.dname` runs
- **THEN** it returns `(ACCOUNTING, 8750.00, 3)`, `(RESEARCH, 10875.00, 5)`, `(SALES, 9400.00, 6)`

#### Scenario: USING merges its key
- **WHEN** `SELECT deptno, AGG(e.emp_count) AS n FROM scott_model.dept d LEFT JOIN scott_model.emp e USING (deptno) GROUP BY deptno ORDER BY deptno` runs
- **THEN** it returns `(10, 3)`, `(20, 5)`, `(30, 6)`, `(40, 0)`

#### Scenario: NATURAL with no shared field
- **WHEN** `SELECT b.sal FROM (SELECT sum_sal FROM scott_model.emp) t NATURAL JOIN (SELECT 2 AS sal) b LIMIT 1` runs
- **THEN** it returns the one row `2`: `t`'s only column is a measure, which is no join key, so the join is a product

#### Scenario: Two relations with one name
- **WHEN** `SELECT 1 AS x FROM scott_model.emp JOIN scott_model.emp ON emp.mgr = emp.empno` runs
- **THEN** it fails with the typed error naming `emp`

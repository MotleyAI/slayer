## MODIFIED Requirements

### Requirement: A relation's columns are its fields and its measures
A dataset relation SHALL have one column per field and one measure column per dataset metric, of type `T
measure` where `T` is the metric's type; a query-backed dataset is such a relation, the view of Layer 2 §7.7, its
fields the columns of its final stage and its measure columns the metrics it declares
(`queries/query-backed-inline`). A model-scoped metric SHALL NOT be a column of any relation. A
subquery or CTE SHALL have one column per select item, named as `lang/result-names` names it; a select item
that carries or defines a measure SHALL be a measure column, and every other item a field. Under `slayer`, a column
of a CTE SHALL also be read by the name a later stage of a JSON query reads it by (`queries/references`), where the
CTE has no column of that name. Under `slayer`, unaliased select items of a CTE that share a column name SHALL each
be named as a later stage of a JSON query reads it (`queries/references`), so no two share a name. Otherwise, two
columns of one subquery with the same name SHALL make a reference to that name fail as ambiguous.
A stage the statement converts a subquery, a CTE or a set operation to SHALL name each column the statement names by
that name: a select item's by its `lang/result-names` name, a set operation's by its first input's
(`lang/set-operations`). Only a column whose name cannot be a stage column's SHALL take a generated name: one of two
columns of one operand whose names a later stage reads as one (the same name in another case, or the same name once a
dot in it is flattened), and one whose quoted name contains a dot. A quoted name holding a space SHALL be kept. A
column added to hold a field a carried measure reads SHALL be named after that field by the same rule. A generated
name SHALL differ from every name written in its stage. A column the statement does not name (a correlation key, a
rank, a hidden sort key) is outside this rule. Naming a column SHALL change no result row and no result column name.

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
- **WHEN** `WITH s AS (SELECT emp.deptno, sum(emp.sal) FROM scott_model.emp GROUP BY 1) SELECT s.deptno, s.sal_sum FROM s ORDER BY 1` runs under `slayer`, with no setting
- **THEN** it returns `(10, 8750.00)`, `(20, 10875.00)`, `(30, 9400.00)`

#### Scenario: Unaliased CTE items sharing a column name
- **WHEN** `orders` relates many-to-one to `customers`, and `WITH s AS (SELECT orders.id, customers.id FROM orders GROUP BY 1, 2) SELECT s.id, s.customers__id FROM s ORDER BY 1` runs under `slayer`
- **THEN** it returns the rows of the JSON stage list whose stage `s` has dimensions `orders.id` and `customers.id` and whose final query reads `s.id` and `s.customers__id`

#### Scenario: A joined subquery's stage keeps its column names
- **WHEN** `SELECT d.dname, e.job, sum(e.sal) AS x FROM scott_model.dept d JOIN (SELECT deptno, job, sal FROM scott_model.emp) e ON e.deptno = d.deptno GROUP BY 1, 2` is converted
- **THEN** the stage read as `e` has the columns `deptno`, `job` and `sal`, the join condition reads `e.deptno = d.deptno`, and the statement returns the rows it returned before this change

#### Scenario: Every operand shape
- **WHEN** a statement joins a subquery with `ON`, `USING` or `NATURAL`, a CTE written `SELECT *`, a CTE or subquery selecting a measure, a subquery of a subquery, or two or three such operands, and is converted
- **THEN** each operand's stage names every column the statement names by that name

#### Scenario: Renamed and computed columns
- **WHEN** the operand is `(SELECT deptno, upper(job) AS j, sal * 2 AS s FROM scott_model.emp) e`
- **THEN** its stage has the columns `deptno`, `j` and `s`

#### Scenario: A name over one of the dataset's own fields
- **WHEN** the operand is `(SELECT deptno, sal, ename AS j, job AS ename FROM scott_model.emp) e`
- **THEN** its stage has the columns `deptno`, `sal`, `j` and `ename`, and `e.ename` reads `job`

#### Scenario: A quoted name with a space
- **WHEN** the operand, as a subquery and as a CTE, is `SELECT deptno, sal, job AS "My Job" FROM scott_model.emp`
- **THEN** its stage has the column `My Job`, and `e."My Job"` reads it

#### Scenario: Names that cannot both be stage columns
- **WHEN** the operand selects `job` and `ename AS "JOB"`, or `job AS "a.b"` and `ename AS a__b`, or `job AS "a.b"` alone
- **THEN** at most one column of each clashing pair keeps its name, each other one and each dotted one takes a generated name that no column of that stage has, and each column still reads the value it read

#### Scenario: A column named like a generated name
- **WHEN** the operand is `(SELECT deptno AS _1, job AS _2, sal AS _3, sum_sal FROM scott_model.emp) e` and the statement reads `e._1`, `e._2`, `e._3` and `AGG(e.sum_sal)`
- **THEN** its stage keeps `_1`, `_2` and `_3`, no generated column of that stage has one of those names, and the statement returns the rows the same statement with those columns named `a`, `b` and `c` returns

#### Scenario: A field a carried measure reads
- **WHEN** the operand is `(SELECT deptno, job, METRIC(SUM(sal)) AS rev FROM scott_model.emp) e` and, in a second statement, `(SELECT deptno, ename AS sal, METRIC(SUM(sal)) AS rev FROM scott_model.emp) e`, each joined to `scott_model.dept d` with `AGG(e.rev)` grouped by `d.dname`
- **THEN** each returns `(ACCOUNTING, 8750.00)`, `(RESEARCH, 10875.00)`, `(SALES, 9400.00)`; the first's stage holds the field the measure reads as `sal`, and the second's under a generated name beside the written `sal`

#### Scenario: A column the statement does not name
- **WHEN** a statement with a correlated subquery, a scalar subquery, an `IN` subquery, a `LIMIT` per key or a sort key outside its select list is refused by the engine's checks
- **THEN** its refusal shows no generated name

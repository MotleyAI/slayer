# lang/statements Specification

## Purpose
The statement forms SLayer SQL reads: one grammar for the whole language, keywords that never reserve an
identifier in an expression, and a typed refusal for each form whose meaning a later change supplies.

## Requirements

### Requirement: One statement grammar is read whole
SLayer SQL SHALL read one statement of this form, its expressions being Mode B expressions
(`queries/expression-grammar`) and its extensions those of `lang/extensions`:

```
statement   := <query>
<query>     := [WITH <entry>, …] <term> [(UNION | EXCEPT) [ALL | DISTINCT] <term>]…
               [ORDER BY <expr | alias | ordinal> [ASC | DESC] [NULLS FIRST | NULLS LAST | NULLS DEFAULT], …]
               [LIMIT n | LIMIT ALL] [OFFSET m]
               [WITH (<settings>)]
<entry>     := name AS (<query>) | EXTEND <dataset> (<extension entry>, …)
<term>      := <primary> [INTERSECT [ALL | DISTINCT] <primary>]…
<primary>   := <select> | (<query>)
<select>    := SELECT [DISTINCT] <item>, …
               [FROM <relation> [[AS] alias]
                 [[INNER | LEFT [OUTER] | RIGHT [OUTER] | FULL [OUTER]] JOIN <relation> [[AS] alias] ON <predicate>
                  | CROSS JOIN <relation> [[AS] alias]]…]
               [WHERE <predicate>]
               [GROUP BY ALL | <element>, …]
               [HAVING <predicate>]
<item>      := <expr> [[AS] alias] [WITH (<metadata>)] | METRIC(<expr>) [[AS] name] | <expr> TO MEASURE AS name
               | * | <relation>.*
<element>   := <expr | alias | ordinal> | () | (<expr>, …)
               | ROLLUP (<element>, …) | CUBE (<element>, …) | GROUPING SETS (<element>, …)
```

`INTERSECT` SHALL bind tighter than `UNION` and `EXCEPT`, which associate to the left. A `<relation>` SHALL be a
relation name (`lang/relations`), a CTE name, or a parenthesised `<query>`. A parenthesised `<query>` SHALL also be
read wherever an expression is, as a scalar subquery, after `EXISTS`, `IN` and `NOT IN`, and after a comparison
operator followed by `ANY`, `SOME` or `ALL`. A parenthesised list of two or more expressions `(<expr>, <expr>, …)`
SHALL be read as a row value before `IN` or `NOT IN` followed by a parenthesised `<query>`. Keywords SHALL be read in
any letter case. Text that is not one such statement SHALL fail with a typed syntax error giving the position and
what was expected; a second statement after `;` SHALL fail the same way. A `WITH (…)` SHALL attach as
`lang/extensions` › A WITH attaches by its position, and after the last select item by its keys requires; a `WITH
(…)` anywhere else — before `SELECT`, between clauses, a second trailing `WITH (…)`, or after a star — SHALL fail
with the typed syntax error.

#### Scenario: Every clause is read
- **WHEN** `WITH EXTEND emp (METRIC top_sal AS max(sal)), s AS (SELECT deptno, sum_sal AS payroll FROM scott_model.emp WHERE job = 'CLERK') SELECT DISTINCT deptno WITH (label = 'Dept'), AGG(payroll) AS p FROM s GROUP BY deptno HAVING AGG(payroll) > 0 ORDER BY p DESC NULLS DEFAULT LIMIT 5 OFFSET 0 WITH (time_zone = 'UTC')` is read
- **THEN** it is read without a syntax error

#### Scenario: Grouping elements, set operators and subqueries are read
- **WHEN** statements hold `GROUP BY deptno, ROLLUP ((deptno, job), mgr), CUBE (job), GROUPING SETS ((deptno), ())`, `(SELECT deptno FROM scott_model.emp ORDER BY deptno LIMIT 2) INTERSECT ALL SELECT deptno FROM scott_model.dept`, `WHERE sal > ALL (SELECT sal FROM scott_model.emp WHERE deptno = 30)` and `SELECT deptno, METRIC(SUM(sal)) AS payroll FROM scott_model.emp`
- **THEN** each is read without a syntax error

#### Scenario: Forms lowered later are still read
- **WHEN** a statement holds `LEFT JOIN scott_model.dept d ON e.deptno = d.deptno`
- **THEN** it is read without a syntax error, and fails only as `lang/statements` › A form lowered by a later change is refused by name requires

#### Scenario: Text that is not a statement
- **WHEN** `SELECT deptno FROM` or `SELECT 1 FROM scott_model.emp; SELECT 2 FROM scott_model.emp` is read
- **THEN** each fails with the typed syntax error, naming the position

#### Scenario: A misplaced WITH
- **WHEN** `WITH (time_zone = 'UTC') SELECT deptno FROM scott_model.emp`, `SELECT deptno FROM scott_model.emp WITH (time_zone = 'UTC') WHERE deptno = 10`, `SELECT deptno FROM scott_model.emp WITH (time_zone = 'UTC') WITH (name = 'q')` and `SELECT * WITH (label = 'x') FROM scott_model.emp` are read
- **THEN** each fails with the typed syntax error, naming the position of the misplaced `WITH`

### Requirement: Statement keywords reserve no identifier in an expression
Adding the statement grammar SHALL NOT change how any expression is read outside a statement: every Mode B
expression SHALL be read as before. Inside a statement, a statement keyword SHALL end an expression only
where a clause can begin; a field, alias or relation whose name is a statement keyword SHALL be usable in
double quotes everywhere, and bare wherever the grammar leaves no second reading. `agg`, `metric`, `measure`,
`all`, `any`, `some`, `grouping`, `rollup`, `cube`, `extend`, `relationship` and `variables` as bare field names or
aliases SHALL be read as such where no call or clause form applies. Inside a statement, `with` SHALL end an
expression wherever it stands outside parentheses, so a field, alias or relation alias named `with` SHALL be written
in double quotes there.

#### Scenario: A native query still reads keyword-named fields
- **WHEN** a native query's dimensions are fields named `select`, `from`, `union`, `limit`, `all`, `measure`, `to`, `with`, `extend`, `metric`, `relationship` and `variables`, written bare
- **THEN** each is read as a field reference, as before this change

#### Scenario: Keyword-named fields inside a statement
- **WHEN** a statement selects `"select"`, `"from"` and `"limit"` from a relation with those fields, another selects bare `measure`, `agg`, `extend`, `metric`, `relationship` and `variables` fields, and another selects `"with"` and filters `WHERE "with" > 0 AND extend + 1 > 0`
- **THEN** each is read as a field reference, while the same statement with a bare `with` in its `WHERE` fails with the typed syntax error

#### Scenario: An alias named metric
- **WHEN** upstream case `a12_aggregate_over_agg_values`, which names a column `metric` and orders by it, is read
- **THEN** `metric` is read as the alias in the select list and in `ORDER BY`

### Requirement: A form lowered by a later change is refused by name
A statement holding any of these SHALL fail, under every conformance, with one typed error naming the
construct as written and stating that SLayer SQL does not support it yet: a `JOIN` of any type; an aggregate whose
argument holds an aggregate or `AGG` call, save under `native_names` (`lang/extensions`). Under `ossie-l2` a
statement with no `FROM` SHALL fail the same way; under `slayer` it is a root-less query (`lang/extensions`). The
refusal SHALL be raised before any database is read.

#### Scenario: A join
- **WHEN** `SELECT d.dname, AGG(e.sum_sal) FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno GROUP BY d.dname` runs
- **THEN** it fails with the typed error naming `JOIN`

#### Scenario: Grouping sets, set operators, subqueries and nested aggregates
- **WHEN** statements hold `GROUP BY ROLLUP (deptno)`, `UNION ALL`, `WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp)` and `AVG(AGG(sum_sal))`
- **THEN** only the last fails, with the typed error naming its construct; the others run (`lang/grouping-sets`, `lang/set-operations`, `lang/subqueries`)

#### Scenario: No FROM
- **WHEN** `SELECT AGG(emp.emp_count) AS n` runs under `ossie-l2`, and under `slayer`
- **THEN** under `ossie-l2` it fails with the typed error naming the missing `FROM`, and under `slayer` it returns `n = 14`

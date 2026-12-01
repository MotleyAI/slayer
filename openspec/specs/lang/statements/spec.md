# lang/statements Specification

## Purpose
The statement forms SLayer SQL reads: one grammar for the whole language, keywords that never reserve an
identifier in an expression, and a typed refusal for each form whose meaning a later change supplies.

## Requirements

### Requirement: One statement grammar is read whole
SLayer SQL SHALL read one `SELECT` statement of this form, its expressions being Mode B expressions
(`queries/expression-grammar`):

```
[WITH name AS (SELECT …), …]
SELECT [DISTINCT] <expr> [[AS] alias] | <expr> TO MEASURE AS name | * | <relation>.* , …
[FROM <relation> [[AS] alias]
  [[INNER | LEFT [OUTER] | RIGHT [OUTER] | FULL [OUTER]] JOIN <relation> [[AS] alias] ON <predicate>
   | CROSS JOIN <relation> [[AS] alias]]…]
[WHERE <predicate>]
[GROUP BY <expr | alias | ordinal>, … | ALL | () | GROUPING SETS (…) | CUBE (…) | ROLLUP (…)]
[HAVING <predicate>]
[ORDER BY <expr | alias | ordinal> [ASC | DESC] [NULLS FIRST | NULLS LAST], …]
[LIMIT n | LIMIT ALL] [OFFSET m]
[UNION [ALL] | INTERSECT | EXCEPT <select>]…
```

A `<relation>` SHALL be a relation name (`lang/relations`), a CTE name, or a parenthesised `SELECT`. A
parenthesised `SELECT` SHALL also be read wherever an expression is, as a scalar subquery, and after `IN` and
`EXISTS`. Keywords SHALL be read in any letter case. Text that is not one such statement SHALL fail with a
typed syntax error giving the position and what was expected; a second statement after `;` SHALL fail the
same way.

#### Scenario: Every clause is read
- **WHEN** `WITH s AS (SELECT deptno, sum_sal AS payroll FROM scott_model.emp WHERE job = 'CLERK') SELECT DISTINCT deptno, AGG(payroll) AS p FROM s GROUP BY deptno HAVING AGG(payroll) > 0 ORDER BY p DESC NULLS LAST LIMIT 5 OFFSET 0` is read
- **THEN** it is read without a syntax error

#### Scenario: Forms lowered later are still read
- **WHEN** a statement holds `LEFT JOIN scott_model.dept d ON e.deptno = d.deptno`, `GROUP BY ROLLUP (deptno)`, `UNION ALL SELECT …`, or `WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp)`
- **THEN** each is read without a syntax error, and fails only as `lang/statements` › A form lowered by a later change is refused by name requires

#### Scenario: Text that is not a statement
- **WHEN** `SELECT deptno FROM` or `SELECT 1 FROM scott_model.emp; SELECT 2 FROM scott_model.emp` is read
- **THEN** each fails with the typed syntax error, naming the position

### Requirement: Statement keywords reserve no identifier in an expression
Adding the statement grammar SHALL NOT change how any expression is read outside a statement: every Mode B
expression SHALL be read as before. Inside a statement, a statement keyword SHALL end an expression only
where a clause can begin; a field, alias or relation whose name is a statement keyword SHALL be usable in
double quotes everywhere, and bare wherever the grammar leaves no second reading. `agg`, `measure` and `all`
as bare field names SHALL be read as fields where no call or clause form applies.

#### Scenario: A native query still reads keyword-named fields
- **WHEN** a native query's dimensions are fields named `select`, `from`, `union`, `limit`, `all`, `measure` and `to`, written bare
- **THEN** each is read as a field reference, as before this change

#### Scenario: Keyword-named fields inside a statement
- **WHEN** a statement selects `"select"`, `"from"` and `"limit"` from a relation with those fields, and another selects bare `measure` and `agg` fields
- **THEN** each is read as a field reference

### Requirement: A form lowered by a later change is refused by name
A statement holding any of these SHALL fail, under every conformance, with one typed error naming the
construct as written and stating that SLayer SQL does not support it yet: a `JOIN` of any type; `GROUPING
SETS`, `CUBE` or `ROLLUP`; `UNION`, `INTERSECT` or `EXCEPT`; a subquery inside an expression (scalar, `IN`,
`EXISTS`, correlated or not); an aggregate whose argument holds an aggregate or `AGG` call; a statement with
no `FROM`. The refusal SHALL be raised before any database is read.

#### Scenario: A join
- **WHEN** `SELECT d.dname, AGG(e.sum_sal) FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno GROUP BY d.dname` runs
- **THEN** it fails with the typed error naming `JOIN`

#### Scenario: Grouping sets, set operators, subqueries and nested aggregates
- **WHEN** statements hold `GROUP BY ROLLUP (deptno)`, `UNION ALL`, `WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp)` and `AVG(AGG(sum_sal))`
- **THEN** each fails with the typed error naming its construct

#### Scenario: No FROM
- **WHEN** `SELECT 1` runs
- **THEN** it fails with the typed error naming the missing `FROM`

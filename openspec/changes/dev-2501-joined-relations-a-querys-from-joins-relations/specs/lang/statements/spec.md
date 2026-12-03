## MODIFIED Requirements

### Requirement: One statement grammar is read whole
SLayer SQL SHALL read one `SELECT` statement of this form, its expressions being Mode B expressions
(`queries/expression-grammar`):

```
[WITH name AS (SELECT …), …]
SELECT [DISTINCT] <expr> [[AS] alias] | METRIC(<expr>) [[AS] alias] | <expr> TO MEASURE AS name | * | <relation>.* , …
[FROM <from-item>]
[WHERE <predicate>]
[GROUP BY <expr | alias | ordinal>, … | ALL | () | GROUPING SETS (…) | CUBE (…) | ROLLUP (…)]
[HAVING <predicate>]
[ORDER BY <expr | alias | ordinal> [ASC | DESC] [NULLS FIRST | NULLS LAST], …]
[LIMIT n | LIMIT ALL] [OFFSET m]
[UNION [ALL] | INTERSECT | EXCEPT <select>]…

<from-item> ::= <relation> [[AS] alias] | ( <from-item> )
  | <from-item> [NATURAL] [INNER | LEFT [OUTER] | RIGHT [OUTER] | FULL [OUTER]] JOIN <from-item>
      [ON <predicate> | USING (<field>, …)]
  | <from-item> CROSS JOIN <from-item>
```

A `<relation>` SHALL be a relation name (`lang/relations`), a CTE name, or a parenthesised `SELECT`. A
parenthesised `SELECT` SHALL also be read wherever an expression is, as a scalar subquery, and after `IN` and
`EXISTS`. A join other than a `NATURAL` or `CROSS` one SHALL carry `ON` or `USING`; a `NATURAL` join SHALL carry
neither. Keywords SHALL be read in any letter case. Text that is not one such statement SHALL fail with a typed syntax
error giving the position and what was expected; a second statement after `;` SHALL fail the same way.

#### Scenario: Every clause is read
- **WHEN** `WITH s AS (SELECT deptno, sum_sal AS payroll FROM scott_model.emp WHERE job = 'CLERK') SELECT DISTINCT deptno, AGG(payroll) AS p FROM s GROUP BY deptno HAVING AGG(payroll) > 0 ORDER BY p DESC NULLS LAST LIMIT 5 OFFSET 0` is read
- **THEN** it is read without a syntax error

#### Scenario: Every join form is read
- **WHEN** statements hold `LEFT JOIN scott_model.dept d ON e.deptno = d.deptno`, `JOIN scott_model.dept USING (deptno)`, `NATURAL JOIN (SELECT 2 AS sal) b`, `CROSS JOIN scott_model.emp m`, `RIGHT OUTER JOIN`, `FULL JOIN` and `scott_model.emp e LEFT JOIN (scott_model.pet p JOIN scott_model.emp o ON p.empno = o.empno) ON e.empno = o.empno`
- **THEN** each is read without a syntax error

#### Scenario: METRIC is read
- **WHEN** `WITH v AS (SELECT deptno, METRIC(SUM(sal)) AS payroll FROM scott_model.emp) SELECT deptno, AGG(payroll) AS p FROM v GROUP BY deptno` is read
- **THEN** it is read without a syntax error

#### Scenario: Forms lowered later are still read
- **WHEN** a statement holds `GROUP BY ROLLUP (deptno)`, `UNION ALL SELECT …`, or `WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp)`
- **THEN** each is read without a syntax error, and fails only as `lang/statements` › A form lowered by a later change is refused by name requires

#### Scenario: Text that is not a statement
- **WHEN** `SELECT deptno FROM`, `SELECT 1 FROM scott_model.emp; SELECT 2 FROM scott_model.emp`, `SELECT 1 FROM scott_model.emp e JOIN scott_model.dept d` and `SELECT 1 FROM scott_model.emp e NATURAL JOIN scott_model.dept d ON e.deptno = d.deptno` are read
- **THEN** each fails with the typed syntax error, naming the position

### Requirement: A form lowered by a later change is refused by name
A statement holding any of these SHALL fail, under every conformance, with one typed error naming the
construct as written and stating that SLayer SQL does not support it yet: `GROUPING SETS`, `CUBE` or `ROLLUP`;
`UNION`, `INTERSECT` or `EXCEPT`; a subquery inside an expression (scalar, `IN`, `EXISTS`, correlated or not); an
aggregate whose argument holds an aggregate or `AGG` call; a statement with no `FROM`. The refusal SHALL be raised
before any database is read.

#### Scenario: A join
- **WHEN** `SELECT d.dname, AGG(e.sum_sal) FROM scott_model.emp e JOIN scott_model.dept d ON e.deptno = d.deptno GROUP BY d.dname` runs
- **THEN** it is not refused, and returns `(ACCOUNTING, 8750.00)`, `(RESEARCH, 10875.00)`, `(SALES, 9400.00)` as a multiset

#### Scenario: Grouping sets, set operators, subqueries and nested aggregates
- **WHEN** statements hold `GROUP BY ROLLUP (deptno)`, `UNION ALL`, `WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp)` and `AVG(AGG(sum_sal))`
- **THEN** each fails with the typed error naming its construct

#### Scenario: No FROM
- **WHEN** `SELECT 1` runs
- **THEN** it fails with the typed error naming the missing `FROM`

## MODIFIED Requirements

### Requirement: One statement grammar is read whole
SLayer SQL SHALL read one statement of this form, its expressions being Mode B expressions
(`queries/expression-grammar`) and its extensions those of `lang/extensions`:

```
statement   := <query> | DESCRIBE <relation name>
<query>     := [WITH <entry>, …] <term> [(UNION | EXCEPT) [ALL | DISTINCT] <term>]…
               [ORDER BY <expr | alias | ordinal> [ASC | DESC] [NULLS FIRST | NULLS LAST | NULLS DEFAULT], …]
               [<row limit>]
               [WITH (<settings>)]
<row limit> := (LIMIT n | LIMIT ALL) [OFFSET m [ROW | ROWS]]
               | OFFSET m [ROW | ROWS] [LIMIT n | LIMIT ALL | FETCH (FIRST | NEXT) [n] (ROW | ROWS) ONLY]
               | FETCH (FIRST | NEXT) [n] (ROW | ROWS) ONLY
<entry>     := name AS (<query>) | EXTEND <dataset> (<extension entry>, …)
<term>      := <primary> [INTERSECT [ALL | DISTINCT] <primary>]…
<primary>   := <select> | (<query>)
<select>    := SELECT [DISTINCT] <item>, …
               [FROM <from-item>]
               [WHERE <predicate>]
               [GROUP BY ALL | <element>, …]
               [HAVING <predicate>]
<from-item> := <relation> [[AS] alias] | ( <from-item> )
               | <from-item> [NATURAL] [INNER | LEFT [OUTER] | RIGHT [OUTER] | FULL [OUTER]] JOIN <from-item>
                   [ON <predicate> | USING (<field>, …)]
               | <from-item> CROSS JOIN <from-item>
<item>      := <expr> [[AS] alias] [WITH (<metadata>)] | METRIC(<expr>) [[AS] name] | <expr> TO MEASURE AS name
               | * | <relation>.*
<element>   := <expr | alias | ordinal> | () | (<expr>, …)
               | ROLLUP (<element>, …) | CUBE (<element>, …) | GROUPING SETS (<element>, …)
```

`INTERSECT` SHALL bind tighter than `UNION` and `EXCEPT`, which associate to the left. A `<relation>` SHALL be a
relation name (`lang/relations`), a CTE name, or a parenthesised `<query>`. A parenthesised `<query>` SHALL also be
read wherever an expression is, as a scalar subquery, after `EXISTS`, `IN` and `NOT IN`, and after a comparison
operator followed by `ANY`, `SOME` or `ALL`. A parenthesised list of two or more expressions `(<expr>, <expr>, …)`
SHALL be read as a row value before `IN` or `NOT IN` followed by a parenthesised `<query>`. A join other than a
`NATURAL` or `CROSS` one SHALL carry `ON` or `USING`; a `NATURAL` or `CROSS` join SHALL carry neither. `FETCH FIRST n
ROWS ONLY` SHALL mean `LIMIT n`, and `FETCH FIRST ROW ONLY` `LIMIT 1`; `n` and `m` SHALL each be an integer literal or
a positional placeholder. `DESCRIBE` SHALL be read as `lang/discovery` requires. Keywords SHALL be read in any letter
case. Text that is not one such statement SHALL fail with a typed syntax error giving the position and what was
expected; a second statement after `;` SHALL fail the same way. A `WITH (…)` SHALL attach as `lang/extensions` › A
WITH attaches by its position, and after the last select item by its keys requires; a `WITH (…)` anywhere else —
before `SELECT`, between clauses, a second trailing `WITH (…)`, or after a star — SHALL fail with the typed syntax
error.

#### Scenario: Every clause is read
- **WHEN** `WITH EXTEND emp (METRIC top_sal AS max(sal)), s AS (SELECT deptno, sum_sal AS payroll FROM scott_model.emp WHERE job = 'CLERK') SELECT DISTINCT deptno WITH (label = 'Dept'), AGG(payroll) AS p FROM s GROUP BY deptno HAVING AGG(payroll) > 0 ORDER BY p DESC NULLS DEFAULT LIMIT 5 OFFSET 0 WITH (time_zone = 'UTC')` is read
- **THEN** it is read without a syntax error

#### Scenario: Grouping elements, set operators and subqueries are read
- **WHEN** statements hold `GROUP BY deptno, ROLLUP ((deptno, job), mgr), CUBE (job), GROUPING SETS ((deptno), ())`, `(SELECT deptno FROM scott_model.emp ORDER BY deptno LIMIT 2) INTERSECT ALL SELECT deptno FROM scott_model.dept`, `WHERE sal > ALL (SELECT sal FROM scott_model.emp WHERE deptno = 30)` and `SELECT deptno, METRIC(SUM(sal)) AS payroll FROM scott_model.emp`
- **THEN** each is read without a syntax error

#### Scenario: Every join form is read
- **WHEN** statements hold `LEFT JOIN scott_model.dept d ON e.deptno = d.deptno`, `JOIN scott_model.dept USING (deptno)`, `NATURAL JOIN (SELECT 2 AS sal) b`, `CROSS JOIN scott_model.emp m`, `RIGHT OUTER JOIN`, `FULL JOIN` and `scott_model.emp e LEFT JOIN (scott_model.pet p JOIN scott_model.emp o ON p.empno = o.empno) ON e.empno = o.empno`
- **THEN** each is read without a syntax error

#### Scenario: Forms lowered later are still read
- **WHEN** a statement holds `AVG(AGG(sum_sal))`
- **THEN** it is read without a syntax error, and fails only as `lang/statements` › A form lowered by a later change is refused by name requires

#### Scenario: Text that is not a statement
- **WHEN** `SELECT deptno FROM`, `SELECT 1 FROM scott_model.emp; SELECT 2 FROM scott_model.emp`, `SELECT 1 FROM scott_model.emp e JOIN scott_model.dept d` and `SELECT 1 FROM scott_model.emp e NATURAL JOIN scott_model.dept d ON e.deptno = d.deptno` are read
- **THEN** each fails with the typed syntax error, naming the position

#### Scenario: A misplaced WITH
- **WHEN** `WITH (time_zone = 'UTC') SELECT deptno FROM scott_model.emp`, `SELECT deptno FROM scott_model.emp WITH (time_zone = 'UTC') WHERE deptno = 10`, `SELECT deptno FROM scott_model.emp WITH (time_zone = 'UTC') WITH (name = 'q')` and `SELECT * WITH (label = 'x') FROM scott_model.emp` are read
- **THEN** each fails with the typed syntax error, naming the position of the misplaced `WITH`

#### Scenario: Row limits in every spelling
- **WHEN** `SELECT ename FROM scott_model.emp ORDER BY ename` is followed, in turn, by `LIMIT 2 OFFSET 1`, `OFFSET 1 LIMIT 2`, `OFFSET 1 ROWS FETCH FIRST 2 ROWS ONLY` and `OFFSET 1 ROW FETCH NEXT 2 ROWS ONLY`, and runs under each conformance
- **THEN** each returns `ALLEN`, `BLAKE`

#### Scenario: Two row limits
- **WHEN** a statement ends `LIMIT 2 FETCH FIRST 2 ROWS ONLY`
- **THEN** it fails with the typed syntax error

## ADDED Requirements

### Requirement: Positional placeholders stand where literals do
SLayer SQL SHALL read `$N` (N an integer from 1 to 65535) and `?` as positional placeholders wherever it reads a literal: an
operand, a function argument, an element of an `IN` list, a bound of `BETWEEN`, and `LIMIT`, `OFFSET` and `FETCH`
counts. `?` placeholders are numbered by their order in the text; a statement mixing `$N` and `?` SHALL fail with the
typed syntax error, as SHALL one holding a `$N` outside that range or more than 65535 `?`. A placeholder SHALL NOT be read inside a string literal, a quoted identifier or a comment, nor in a
trailing `WITH (…)`, item metadata or `WITH EXTEND`, where it SHALL fail with the typed syntax error. A statement SHALL
run with one value per placeholder number, each value taking part as a literal of its type does, under every
conformance; a statement run with a value missing SHALL fail with a typed error naming the placeholder, before any
database is read. `{name}` placeholders (`lang/conformance`) are unchanged and MAY stand in the same statement.

#### Scenario: A bound statement
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno = $1 AND sal > $2 ORDER BY ename LIMIT $3` runs with the values `10`, `2000`, `1`, under `slayer` and under `ossie-l2`
- **THEN** each returns `CLARK`

#### Scenario: Question marks
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno IN (?, ?) AND job = upper(?) ORDER BY ename` runs with `10`, `20`, `'clerk'`
- **THEN** it returns `ADAMS`, `MILLER`, `SMITH`

#### Scenario: A value is a literal, whatever it holds
- **WHEN** `SELECT ename FROM scott_model.emp WHERE job = $1` runs with the text `CLERK' OR '1'='1`
- **THEN** it returns no row

#### Scenario: Placeholders where none is read
- **WHEN** `SELECT '$1' AS a FROM scott_model.emp LIMIT 1`, `SELECT deptno FROM scott_model.emp WITH (time_zone = $1)` and `SELECT ename FROM scott_model.emp WHERE deptno = $1 AND sal > ?` are read
- **THEN** the first has no placeholder and returns the text `$1`; the other two fail with the typed syntax error

#### Scenario: A missing value
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno = $2` runs with one value
- **THEN** it fails with the typed error naming `$2`, and no database is read

#### Scenario: A placeholder number out of range
- **WHEN** `SELECT ename FROM scott_model.emp WHERE deptno = $65536` and `SELECT ename FROM scott_model.emp WHERE deptno = $0` are read
- **THEN** each fails with the typed syntax error

### Requirement: Postgres and BI spellings are read
SLayer SQL SHALL read `timestamp with time zone '<text>'` and `timestamptz '<text>'` as the zoned timestamp literal
`CAST('<text>' AS timestamptz)` is, and `timestamp without time zone '<text>'` as `timestamp '<text>'` is. It SHALL
read `TIMESTAMP_TRUNC(<expr>, <unit>)`, `<unit>` a bare granularity name in any letter case, as
`date_trunc('<unit>', <expr>)` is read. Each SHALL be accepted under `ossie-l2` only where `lang/conformance` accepts
the form it is read as.

#### Scenario: A zoned literal
- **WHEN** `SELECT COUNT(*) AS n FROM scott_model.emp WHERE hiredate >= timestamp with time zone '1981-06-01 00:00:00Z'` runs
- **THEN** it returns the count of employees hired on or after 1 June 1981

#### Scenario: TIMESTAMP_TRUNC
- **WHEN** `SELECT CAST(TIMESTAMP_TRUNC(hiredate, MONTH) AS DATE) AS m, COUNT(*) AS n FROM scott_model.emp GROUP BY 1` and the same statement with `date_trunc('month', hiredate)` run
- **THEN** both return the same rows

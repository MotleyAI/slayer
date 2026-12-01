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
in. Where a name repeats one earlier in the select list, compared without regard to letter case, the later
column SHALL be suffixed `_1`, `_2`, … with the first number that makes it unique.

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

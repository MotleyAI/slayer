## MODIFIED Requirements

### Requirement: The default conformance accepts every native expression
Under `slayer`, an expression in any clause SHALL be accepted wherever a native query accepts the same
expression in the position it lowers to, with the native meaning: transforms, aggregations with keyword
arguments, relationship paths, datasets reached from the relation, `count(<dataset>.*)`, select aliases and
model-scoped metrics by bare name, `{var}` placeholders, window functions, an ordinary aggregate's `FILTER
(WHERE …)`, and `FILTER (WHERE …)` on a measure — `AGG(m)`, a bare measure, an expression over them — included. A
`FILTER` on a measure SHALL mean the measure's definition with the condition on every aggregation that reads rows
(`aggregations/functional-form` › FILTER applies to every aggregate-valued term), a dataset measure and one a subquery
defines with `METRIC` alike. An aggregate with `partition_by=` SHALL be read as a per-row value, so it MAY stand in a
grouping key or a dimension as a native computed dimension does. One a native query refuses SHALL fail with the native
error.

#### Scenario: A relationship path
- **WHEN** `SELECT dept.dname, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY dept.dname ORDER BY dept.dname` runs under `slayer`
- **THEN** it returns `(ACCOUNTING, 8750.00)`, `(RESEARCH, 10875.00)`, `(SALES, 9400.00)`

#### Scenario: A placeholder
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = {d}` runs under `slayer` with `variables={"d": 10}`
- **THEN** it returns `n = 3`

#### Scenario: An ordinary aggregate with FILTER, and a window function
- **WHEN** `SELECT deptno, SUM(sal) FILTER (WHERE job = 'CLERK') AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno` and `SELECT ename, RANK() OVER (ORDER BY sal DESC) AS r FROM scott_model.emp ORDER BY r, ename LIMIT 3` run under `slayer`
- **THEN** the first returns `(10, 1300.00)`, `(20, 1900.00)`, `(30, 950.00)`, and the second `(KING, 1)`, `(FORD, 2)`, `(SCOTT, 2)`

#### Scenario: FILTER on a dataset measure
- **WHEN** `SELECT deptno, AGG(sum_sal) FILTER (WHERE job = 'CLERK') AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs under `slayer`
- **THEN** it returns `(10, 1300.00)`, `(20, 1900.00)`, `(30, 950.00)`, the rows of `SUM(sal) FILTER (WHERE job = 'CLERK')`

#### Scenario: FILTER on a measure a subquery defines
- **WHEN** `WITH v AS (SELECT deptno, job, METRIC(AGG(sum_sal) / AGG(emp_count)) AS avg_pay FROM scott_model.emp) SELECT deptno, AGG(avg_pay) FILTER (WHERE job = 'CLERK') AS p FROM v GROUP BY deptno ORDER BY deptno` runs under `slayer`
- **THEN** it returns `(10, 1300.00)`, `(20, 950.00)`, `(30, 950.00)`, each department's average clerk pay

#### Scenario: A partition-by aggregate as a grouping key
- **WHEN** `SELECT iif(sum(emp.sal, partition_by=emp.deptno) > 9000, 'high', 'low') AS band, AGG(emp.emp_count) AS n FROM scott_model.emp GROUP BY 1 ORDER BY 1` runs under `slayer`
- **THEN** it returns `(high, 11)`, `(low, 3)`, as the native query with that computed dimension does

### Requirement: ossie-l2 accepts Layer 2 queries only
Under `ossie-l2` a statement SHALL be accepted only if it is a Layer 2 query: the statement forms of
`lang/statements`, expressions of Ossie's Layer 1 expression language in every clause (select items,
`WHERE`, grouping keys, `HAVING`, order keys, join predicates, aggregate and window arguments, `METRIC` operands,
subqueries), and the measure rules R1 and R2 and §7 of `relational_semantics.md`. Each of these SHALL fail with a typed
error naming the construct, its clause and, where one exists, the Layer 2 spelling to write instead, before any
database is read:
- a measure column as an operand of a scalar operator or function, in `WHERE`, in `HAVING` or in `ORDER BY`
  (R1), with the hint to write `AGG(m)`;
- a bare measure in the select list of an aggregated statement (§7.2), with the hint to write `AGG(m)`;
- a select item of an aggregated statement that holds no aggregate, reads a column and is not a grouping key, with
  the hint to add it to `GROUP BY`;
- an aggregate or `AGG` call in `WHERE` (§7.3), with the hint to use `HAVING`;
- an unevaluated measure returned by the outermost statement, `*` over a relation with measure columns
  included (§13.1);
- `DISTINCT` over an unevaluated measure (§7.8);
- `<expr> TO MEASURE AS name` (apache/ossie#774), with the hint to write `METRIC(<expr>) AS name`;
- `FILTER (WHERE …)` on a measure, on `AGG` or on an expression over measures — a measure whose input set is modified,
  which Layer 2 leaves to a later extension (§6, Argument);
- a model-scoped metric by bare name, a select alias outside `GROUP BY` and `ORDER BY`, a relationship path, a dataset
  reached from the relation, `count(<dataset>.*)`, a `{var}` placeholder, a transform, a keyword argument, and any
  function or operator Layer 1 does not define with SLayer's meaning;
- every extension of `lang/extensions`: trailing settings, item metadata, `WITH EXTEND`, `NULLS DEFAULT`, and a
  statement with no `FROM` that reads a dataset.

The refusals of `lang/measures`, `lang/statements` and `lang/subqueries` SHALL hold under `ossie-l2` unchanged.

#### Scenario: Each default reading is refused
- **WHEN** each `slayer` statement in the scenarios of the six requirements above runs under `ossie-l2`, the constant scenario excepted
- **THEN** each fails with the typed error naming its construct and clause: the bare `sum_sal`, the ungrouped `deptno`, the top-level `*`, `DISTINCT`, `emp_count` in `WHERE`, `AGG` in `WHERE`, `dept.dname`, `{d}`, and `FILTER` on `AGG(sum_sal)` and on `AGG(avg_pay)`

#### Scenario: A constant passes
- **WHEN** the constant scenario above runs under `ossie-l2`
- **THEN** it returns the same row as under `slayer`

#### Scenario: Layer 1 expressions pass
- **WHEN** the ordinary-aggregate `FILTER` statement and the `RANK() OVER` statement above run under `ossie-l2`
- **THEN** both return the same rows as under `slayer`

#### Scenario: A non-Layer-1 construct in each clause
- **WHEN** a transform or SLayer-only function stands in the select list, in `WHERE`, in `GROUP BY`, in `HAVING`, in `ORDER BY` and in a join's `ON` of six statements under `ossie-l2`
- **THEN** each fails with the typed error naming the construct and its clause

#### Scenario: A pass-through measure stays legal
- **WHEN** the `staff` CTE statement of `lang/measures` runs under `ossie-l2`
- **THEN** it returns `(10, 1300.00, 1)`, `(20, 1900.00, 2)`, `(30, 6550.00, 5)`

#### Scenario: Each extension is refused
- **WHEN** statements carrying a trailing `WITH (time_zone = 'UTC')`, item metadata `WITH (label = 'x')`, `WITH EXTEND emp (METRIC m AS max(sal))`, `NULLS DEFAULT`, and no `FROM` with a dataset read run under `ossie-l2`
- **THEN** each fails with the typed error naming the extension, before any database is read

#### Scenario: TO MEASURE under ossie-l2
- **WHEN** a subquery defines `SUM(sal) TO MEASURE AS payroll` under `ossie-l2`
- **THEN** it fails with the typed error naming `TO MEASURE` and suggesting `METRIC(SUM(sal)) AS payroll`

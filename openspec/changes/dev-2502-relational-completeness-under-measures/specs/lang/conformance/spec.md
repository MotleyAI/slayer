## MODIFIED Requirements

### Requirement: The default conformance groups by what the select list leaves ungrouped
Under `slayer`, in an aggregated statement, a select item that holds no aggregate, `AGG` call or measure, reads a
column, and is not a grouping key SHALL become a grouping key, after the keys `GROUP BY` names. A top-level
statement with no `GROUP BY` that returns a measure SHALL therefore be aggregated and grouped by its other select
items. A select item that reads no column SHALL be a constant in every row and never a grouping key
(`lang/measures`).

#### Scenario: A missing GROUP BY
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp ORDER BY deptno` runs under `slayer`
- **THEN** it returns `(10, 8750.00)`, `(20, 10875.00)`, `(30, 9400.00)`

#### Scenario: A top-level bare measure and no GROUP BY
- **WHEN** `SELECT deptno, sum_sal FROM scott_model.emp ORDER BY deptno` runs under `slayer`
- **THEN** it returns the same three rows, while `SELECT deptno FROM scott_model.emp` returns fourteen rows

#### Scenario: A constant is not a grouping key
- **WHEN** `SELECT 'avg salary per emp' AS metric, AGG(avg_sal) AS amount FROM scott_model.emp` runs under `slayer`
- **THEN** it returns the one row `('avg salary per emp', 2073.21)` to two places

### Requirement: ossie-l2 accepts Layer 2 queries only
Under `ossie-l2` a statement SHALL be accepted only if it is a Layer 2 query: the statement forms of
`lang/statements`, expressions of Ossie's Layer 1 expression language in every clause (select items,
`WHERE`, grouping keys, `HAVING`, order keys, aggregate and window arguments, `METRIC` operands, subqueries), and
the measure rules R1 and R2 and §7 of `relational_semantics.md`. Each of these SHALL fail with a typed error
naming the construct, its clause and, where one exists, the Layer 2 spelling to write instead, before any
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
- `<expr> TO MEASURE AS name`, once the vendored Ossie corpus defines measures with `METRIC` (apache/ossie#774),
  with the hint to write `METRIC(<expr>) AS name`;
- a model-scoped metric by bare name, a relationship path, a `{var}` placeholder, a transform, a keyword
  argument, and any function or operator Layer 1 does not define with SLayer's meaning.

The refusals of `lang/measures`, `lang/statements` and `lang/subqueries` SHALL hold under `ossie-l2` unchanged.

#### Scenario: Each default reading is refused
- **WHEN** each `slayer` statement in the scenarios of the six requirements above runs under `ossie-l2`, the constant scenario excepted
- **THEN** each fails with the typed error naming its construct and clause: the bare `sum_sal`, the ungrouped `deptno`, the top-level `*`, `DISTINCT`, `emp_count` in `WHERE`, `AGG` in `WHERE`, `dept.dname`, `{d}`

#### Scenario: A constant passes
- **WHEN** the constant scenario above runs under `ossie-l2`
- **THEN** it returns the same row as under `slayer`

#### Scenario: Layer 1 expressions pass
- **WHEN** the ordinary-aggregate `FILTER` statement and the `RANK() OVER` statement above run under `ossie-l2`
- **THEN** both return the same rows as under `slayer`

#### Scenario: A non-Layer-1 construct in each clause
- **WHEN** a transform or SLayer-only function stands in the select list, in `WHERE`, in `GROUP BY`, in `HAVING` and in `ORDER BY` of five statements under `ossie-l2`
- **THEN** each fails with the typed error naming the construct and its clause

#### Scenario: A pass-through measure stays legal
- **WHEN** the `staff` CTE statement of `lang/measures` runs under `ossie-l2`
- **THEN** it returns `(10, 1300.00, 1)`, `(20, 1900.00, 2)`, `(30, 6550.00, 5)`

#### Scenario: TO MEASURE after the METRIC pin
- **WHEN** the vendored corpus includes apache/ossie#774 and a subquery defines `SUM(sal) TO MEASURE AS payroll` under `ossie-l2`
- **THEN** it fails with the typed error naming `TO MEASURE` and suggesting `METRIC(SUM(sal)) AS payroll`

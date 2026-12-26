## MODIFIED Requirements

### Requirement: ossie accepts Layer 2 queries only
Under `ossie` a statement SHALL be accepted only if it is a Layer 2 query: the statement forms of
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
- an unevaluated measure returned by the outermost statement, `*` over a relation with measures
  included (§13.1);
- `DISTINCT` over an unevaluated measure (§7.8);
- `<expr> TO MEASURE AS name` (apache/ossie#774), with the hint to write `METRIC(<expr>) AS name`;
- `FILTER (WHERE …)` on a measure, on `AGG` or on an expression over measures — a measure whose input set is modified,
  which Layer 2 leaves to a later extension (§6, Argument);
- a model-scoped metric by bare name, a select alias outside `GROUP BY` and `ORDER BY`, a relationship path, a dataset
  reached from the relation, `count(<dataset>.*)`, a `{var}` placeholder, a transform, a keyword argument, and any
  function or operator Layer 1 does not define with SLayer's meaning;
- an aggregate whose argument holds an aggregate, an `AGG` call or a measure column;
- every extension of `lang/extensions`: trailing settings, item metadata, `WITH EXTEND`, `NULLS DEFAULT`, a
  statement with no `FROM` that reads a dataset, `PER`, `WITH FILL`, `PARTITION BY EXCLUDING` and `QUALIFY`;
- `UNNEST` in `FROM` (`lang/relations`).

The refusals of `lang/measures`, `lang/statements` and `lang/subqueries` SHALL hold under `ossie` unchanged.

#### Scenario: Each default reading is refused
- **WHEN** each `slayer` statement in the scenarios of the six requirements above runs under `ossie`, the constant scenario excepted
- **THEN** each fails with the typed error naming its construct and clause: the bare `sum_sal`, the ungrouped `deptno`, the top-level `*`, `DISTINCT`, `emp_count` in `WHERE`, `AGG` in `WHERE`, `dept.dname`, `{d}`, and `FILTER` on `AGG(sum_sal)` and on `AGG(avg_pay)`

#### Scenario: A constant passes
- **WHEN** the constant scenario above runs under `ossie`
- **THEN** it returns the same row as under `slayer`

#### Scenario: Layer 1 expressions pass
- **WHEN** the ordinary-aggregate `FILTER` statement and the `RANK() OVER` statement above run under `ossie`
- **THEN** both return the same rows as under `slayer`

#### Scenario: A non-Layer-1 construct in each clause
- **WHEN** a transform or SLayer-only function stands in the select list, in `WHERE`, in `GROUP BY`, in `HAVING`, in `ORDER BY` and in a join's `ON` of six statements under `ossie`
- **THEN** each fails with the typed error naming the construct and its clause

#### Scenario: A pass-through measure stays legal
- **WHEN** the `staff` CTE statement of `lang/measures` runs under `ossie`
- **THEN** it returns `(10, 1300.00, 1)`, `(20, 1900.00, 2)`, `(30, 6550.00, 5)`

#### Scenario: Each extension is refused
- **WHEN** statements carrying a trailing `WITH (time_zone = 'UTC')`, item metadata `WITH (label = 'x')`, `WITH EXTEND emp (METRIC m AS max(sal))`, `NULLS DEFAULT`, no `FROM` with a dataset read, `AVG(SUM(sal))`, `AVG(SUM(sal) PER (job))`, `PER (deptno WITH FILL FROM (SELECT deptno FROM scott_model.dept))`, `OVER (PARTITION BY EXCLUDING job)`, `QUALIFY RANK() OVER (ORDER BY sal) = 1` and `CROSS JOIN UNNEST(e.tags) AS u(tag)` run under `ossie`
- **THEN** each fails with the typed error naming the extension, before any database is read

#### Scenario: TO MEASURE under ossie-l2
- **WHEN** a subquery defines `SUM(sal) TO MEASURE AS payroll` under `ossie`
- **THEN** it fails with the typed error naming `TO MEASURE` and suggesting `METRIC(SUM(sal)) AS payroll`

### Requirement: The default conformance reads an ordinary aggregate over a measure as the native query does
Under `slayer`, an ordinary aggregate whose argument is or holds a measure column of a relation — `SUM(sum_sal)`,
`MAX(avg_sal)`, `AVG(sum_sal PER (deptno))` — SHALL be accepted in every clause and position that accepts an
aggregate, a grouping ordinal over such a select item included, and SHALL mean what the native metric
`<aggregate>(<dataset>.<metric>)` means (`queries/semantics`), as `lang/measures` › An aggregate over aggregates reads
as the native nested aggregation requires. One the native query refuses SHALL fail with the native error. Under
`ossie` it SHALL be refused with the typed error naming the aggregate and its clause, with the hint to write
`AGG(<measure>)`, before any database is read. `AGG` of a field stays refused as `lang/measures` requires.

#### Scenario: A sum over a measure
- **WHEN** `SELECT deptno, SUM(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs under `slayer`
- **THEN** it returns what the native query with population `emp`, dimension `emp.deptno` and metric `sum(emp.sum_sal)` returns: `(10, 8750.00)`, `(20, 10875.00)`, `(30, 9400.00)`

#### Scenario: Refused under ossie-l2
- **WHEN** the same statement runs under `ossie`
- **THEN** it fails with the typed error naming `SUM(sum_sal)`, with the hint `AGG(sum_sal)`

#### Scenario: In HAVING and ORDER BY
- **WHEN** `SELECT deptno FROM scott_model.emp GROUP BY 1 HAVING SUM(sum_sal) > 9000 ORDER BY SUM(sum_sal)` runs under `slayer`
- **THEN** it returns `30`, `20`, the rows of the native query with that filter and order key

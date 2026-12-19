## RENAMED Requirements

- FROM: `### Requirement: ossie-l2 accepts Layer 2 queries only`
- TO: `### Requirement: ossie accepts Layer 2 queries only`

## MODIFIED Requirements

### Requirement: A Layer 2 query means the same under both conformances
A statement SHALL run under the conformance `slayer` (the default) or `ossie`. Every statement `ossie`
accepts SHALL be accepted under `slayer` and SHALL return the same rows, columns and column names under
both. The conformance SHALL change only which statements are accepted, never the result of one accepted
under both.

#### Scenario: The same rows under both
- **WHEN** `SELECT deptno, AGG(sum_sal) AS sum_sal, AGG(emp_count) AS emp_count FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs under `slayer` and under `ossie`
- **THEN** both return `(10, 8750.00, 3)`, `(20, 10875.00, 5)`, `(30, 9400.00, 6)` with columns `deptno`, `sum_sal`, `emp_count`

### Requirement: The default conformance reads a top-level star as its columns
Under `slayer`, `*` and `<relation>.*` in the outermost select list — of the statement, or of each branch of an
outermost set operation — SHALL be read as the explicit list of the relation's listed fields, in their declared
order, followed by its listed measure columns, in catalog order: the statement SHALL then mean what it means with
that list written in the star's place, bare measures read as `The default conformance reads a bare measure as its
evaluation` gives, `DISTINCT`, grouping, joins, `LIMIT` and `OFFSET` included. A relation with no measure column SHALL
expand to its fields alone, its rows unchanged. In a subquery or CTE, `*` SHALL carry fields and measure columns alike
under every conformance.

#### Scenario: Star over a relation with measures
- **WHEN** `SELECT * FROM scott_model.dept ORDER BY deptno` runs under `slayer`
- **THEN** it returns the four department rows with columns `deptno`, `dname`, `loc`, `dept_count`, each department's count of 1

#### Scenario: Star means its explicit list
- **WHEN** `SELECT * FROM scott_model.emp`, `SELECT DISTINCT * FROM scott_model.emp`, `SELECT d.* FROM scott_model.dept d JOIN scott_model.emp e ON d.deptno = e.deptno`, `SELECT * FROM scott_model.dept UNION ALL SELECT * FROM scott_model.dept`, `WITH x AS (SELECT * FROM scott_model.dept) SELECT * FROM x` and `SELECT * FROM scott_model.emp LIMIT 0` run under `slayer`
- **THEN** each answers exactly as the same statement with every star replaced by its relation's fields then measure columns: the same columns and rows, or the same refusal

#### Scenario: A relation without measures
- **WHEN** a relation `notes` has no measure column and holds two identical rows, and `SELECT * FROM <model>.notes` runs under `slayer`
- **THEN** it returns both rows

#### Scenario: Ossie Layer 2 keeps its refusal
- **WHEN** `SELECT * FROM scott_model.dept` runs under `ossie`
- **THEN** it is refused as before this change, naming the top-level `*`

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
- **WHEN** statements carrying a trailing `WITH (time_zone = 'UTC')`, item metadata `WITH (label = 'x')`, `WITH EXTEND emp (METRIC m AS max(sal))`, `NULLS DEFAULT`, and no `FROM` with a dataset read run under `ossie`
- **THEN** each fails with the typed error naming the extension, before any database is read

#### Scenario: TO MEASURE under ossie-l2
- **WHEN** a subquery defines `SUM(sal) TO MEASURE AS payroll` under `ossie`
- **THEN** it fails with the typed error naming `TO MEASURE` and suggesting `METRIC(SUM(sal)) AS payroll`

### Requirement: The default conformance reads an ordinary aggregate over a measure as the native query does
Under `slayer`, an ordinary aggregate whose argument is a measure column of a relation — `SUM(sum_sal)`,
`MAX(avg_sal)` — SHALL be accepted in every clause that accepts an aggregate, and SHALL mean what the native metric
`<aggregate>(<dataset>.<metric>)` means (`queries/semantics`). One the native query refuses SHALL fail with the native
error. Under `ossie` it SHALL be refused with the typed error naming the aggregate and its clause, with the hint to
write `AGG(<measure>)`, before any database is read. `AGG` of a field, and an aggregate whose argument holds an
aggregate or an `AGG` call, stay refused as `lang/measures` and `lang/statements` require.

#### Scenario: A sum over a measure
- **WHEN** `SELECT deptno, SUM(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs under `slayer`
- **THEN** it returns what the native query with population `emp`, dimension `emp.deptno` and metric `sum(emp.sum_sal)` returns: `(10, 8750.00)`, `(20, 10875.00)`, `(30, 9400.00)`

#### Scenario: Refused under ossie-l2
- **WHEN** the same statement runs under `ossie`
- **THEN** it fails with the typed error naming `SUM(sum_sal)`, with the hint `AGG(sum_sal)`

### Requirement: A bound positional placeholder is a literal under every conformance
A positional placeholder (`lang/statements`) bound to a value SHALL be accepted under `slayer` and under `ossie`
wherever a literal of the value's type is. A `{name}` placeholder stays a `slayer` reading.

#### Scenario: A positional value under ossie-l2
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp WHERE deptno = $1 GROUP BY deptno` runs under `ossie` with the value `10`
- **THEN** it returns `(10, 8750.00)`

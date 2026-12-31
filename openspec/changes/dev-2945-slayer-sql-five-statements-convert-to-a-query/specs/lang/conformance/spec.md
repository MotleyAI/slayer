## ADDED Requirements

### Requirement: A select item covered by the grouping keys is one value per group
In a `SELECT` with a `GROUP BY`, a column read outside every aggregate SHALL be covered when it sits inside an
expression equal to a grouping key, the key itself included; two expressions are equal when they read the same
columns through the same operators and functions, as bound. A select item all of whose columns outside its
aggregates are covered SHALL be one value per group under every conformance: it SHALL add no grouping key and SHALL
be refused by none. A key naming a relation's rows (`<relation>.*`) SHALL cover only itself.

#### Scenario: A scalar over a grouping expression
- **WHEN** `SELECT upper(orders.status), count(orders.*) AS n, coalesce(upper(orders.status), upper(orders.status)) AS r FROM orders GROUP BY 1` runs under `slayer` and under `ossie`
- **THEN** under both it returns one row per `upper(orders.status)`, and it converts to a query whose one dimension is `upper(orders.status)` and whose metrics are `n` and `r`

#### Scenario: A covered field beside an aggregate
- **WHEN** `SELECT upper(orders.status), sum(orders.amount) + length(upper(orders.status)) AS t FROM orders GROUP BY 1` runs under `ossie`
- **THEN** it returns the rows it returns under `slayer`

#### Scenario: A date_trunc key and a filled key
- **WHEN** `SELECT date_trunc('month', orders.ordered_at) AS m, count(orders.*) AS n, coalesce(date_trunc('month', orders.ordered_at), date_trunc('month', orders.ordered_at)) AS r FROM orders GROUP BY 1` runs under `slayer` and under `ossie`, and `SELECT orders.status, count(orders.*) AS n, upper(orders.status) AS u FROM orders GROUP BY orders.status WITH FILL` under `slayer`
- **THEN** each returns one row per key, `r` and `u` being metrics of the converted query

#### Scenario: A column outside every key
- **WHEN** `SELECT upper(orders.status), lower(orders.status) AS l, count(orders.*) AS n FROM orders GROUP BY 1` runs under `slayer` and under `ossie`, and `SELECT count(orders.*) AS n, orders.status AS s FROM orders GROUP BY orders.*` under `slayer`
- **THEN** under `slayer` `l` and `s` become grouping keys, and under `ossie` the first fails naming `lower(orders.status)` with the hint to add it to `GROUP BY`

## MODIFIED Requirements

### Requirement: The default conformance groups by what the select list leaves ungrouped
Under `slayer`, in an aggregated statement, a select item that holds no aggregate, `AGG` call or measure, reads a
column, and is neither a grouping key nor covered by the grouping keys (`A select item covered by the grouping keys
is one value per group`) SHALL become a grouping key, after the keys `GROUP BY` names. A top-level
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
- a select item of an aggregated statement that reads, outside every aggregate, a column the grouping keys do not
  cover (`A select item covered by the grouping keys is one value per group`), with the hint to add it to
  `GROUP BY`;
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

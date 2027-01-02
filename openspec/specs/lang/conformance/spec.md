# lang/conformance Specification

## Purpose
The two conformances of SLayer SQL: `slayer`, a superset that also answers statements Ossie Layer 2 rejects
or leaves undefined when they have one SLayer meaning, and `ossie`, which accepts Layer 2 queries only.

## Requirements

### Requirement: A Layer 2 query means the same under both conformances
A statement SHALL run under the conformance `slayer` (the default) or `ossie`. Every statement `ossie`
accepts SHALL be accepted under `slayer` and SHALL return the same rows, columns and column names under
both. The conformance SHALL change only which statements are accepted, never the result of one accepted
under both.

#### Scenario: The same rows under both
- **WHEN** `SELECT deptno, AGG(sum_sal) AS sum_sal, AGG(emp_count) AS emp_count FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs under `slayer` and under `ossie`
- **THEN** both return `(10, 8750.00, 3)`, `(20, 10875.00, 5)`, `(30, 9400.00, 6)` with columns `deptno`, `sum_sal`, `emp_count`

### Requirement: The default conformance reads a bare measure as its evaluation
Under `slayer`, a measure column written without `AGG` where a value is needed — a select item of the
outermost statement, an operand of a scalar expression, `HAVING`, `ORDER BY` — SHALL be read as `AGG` of it,
and SHALL make the statement aggregated as `AGG` does. Inside a subquery or CTE a bare measure in the select
list SHALL stay unevaluated (`lang/measures`), and as an operand SHALL be read as `AGG` of it. A bare name
that is a model-scoped metric SHALL be read as a native query reads it.

#### Scenario: A bare measure in an aggregated select
- **WHEN** `SELECT deptno, sum_sal FROM scott_model.emp GROUP BY deptno ORDER BY deptno` runs under `slayer`
- **THEN** it returns `(10, 8750.00)`, `(20, 10875.00)`, `(30, 9400.00)`

#### Scenario: Bare measures in arithmetic, HAVING and ORDER BY
- **WHEN** `SELECT deptno, sum_sal + sum_comm AS total_pay FROM scott_model.emp GROUP BY deptno HAVING emp_count > 3 ORDER BY sum_sal DESC` runs under `slayer`
- **THEN** it returns `(20, NULL)`, `(30, 11600.00)` in that order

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

### Requirement: The default conformance evaluates measures before a top-level DISTINCT
Under `slayer`, `SELECT DISTINCT` in the outermost statement whose select list returns measures SHALL
evaluate them as the two requirements above give, then remove duplicate rows.

#### Scenario: DISTINCT over a measure
- **WHEN** `SELECT DISTINCT deptno, sum_sal FROM scott_model.emp ORDER BY deptno` runs under `slayer`
- **THEN** it returns `(10, 8750.00)`, `(20, 10875.00)`, `(30, 9400.00)`

### Requirement: The default conformance reads WHERE and HAVING as one filter
Under `slayer`, a `WHERE` or `HAVING` predicate that reads a measure, an `AGG` call or an aggregate SHALL be
accepted in either clause and SHALL filter as a native query's `filters` holding that predicate does
(`queries/semantics`): a predicate over row values restricts rows before aggregation, one over aggregated
values restricts groups after it, and one typed as neither fails with the native typing error.

#### Scenario: A measure in WHERE
- **WHEN** `SELECT job, AGG(sum_sal) AS sum_sal FROM scott_model.emp WHERE emp_count > 2 GROUP BY job ORDER BY sum_sal DESC` runs under `slayer`
- **THEN** it returns `(MANAGER, 8275.00)`, `(SALESMAN, 5600.00)`, `(CLERK, 4150.00)`

#### Scenario: An aggregate in WHERE
- **WHEN** `SELECT job FROM scott_model.emp WHERE AGG(emp_count) > 2 AND deptno = 30 GROUP BY job ORDER BY job` runs under `slayer`
- **THEN** rows are restricted to department 30 first and groups to those with more than two employees after: it returns `SALESMAN`

### Requirement: The default conformance accepts every native expression
Under `slayer`, an expression in any clause SHALL be accepted wherever a native query accepts the same
expression in the position it lowers to, with the native meaning: transforms, aggregations with keyword
arguments, relationship paths, datasets reached from the relation, `count(<dataset>.*)`, select aliases and
model-scoped metrics by bare name, `{var}` placeholders, window functions, an ordinary aggregate's `FILTER
(WHERE …)`, and `FILTER (WHERE …)` on a measure — `AGG(m)`, a bare measure, an expression over them — included. A
`FILTER` on a measure SHALL mean the measure's definition with the condition on every aggregation that reads rows
(`aggregations/functional-form` › FILTER applies to every aggregate-valued term), a dataset measure and one a subquery
defines with `METRIC` alike. An aggregate with `partition_by=` SHALL be read as a per-row value, so it MAY stand in a
grouping key or a dimension as a native computed dimension does. A select item `GROUP BY` names, whose every
aggregate reads only such per-row values, SHALL be a grouping key too, where the native query reads it as a dimension.
One a native query refuses SHALL fail with the native
error. An ordinary aggregate whose argument reads a relationship path SHALL be refused
(`lang/measures` › A plain aggregate over a path is refused); `AGG(<aggregate>)` SHALL carry the native meaning.

Whether a select item, a condition or an order key is aggregate-valued SHALL be what the native query finds for the
same expression, never its syntax alone: a call naming an aggregation its dataset declares SHALL be that
aggregation, under its written name, where a library function or cast has the same name; a metric whose formula is
a window over an aggregate SHALL be aggregate-valued; and a name `FROM` does not capture (`lang/relations`) SHALL be
aggregate-valued when what it names is. A sort key written `asc(<expr>)` or `desc(<expr>)` in an `order_by=`
argument SHALL be read as the native query reads it.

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

#### Scenario: An aggregate of a per-partition aggregate as a grouping key
- **WHEN** `SELECT orders.region, last(sum(orders.amount, partition_by=[orders.region, orders.ordered_at])) AS d, date_trunc('month', orders.ordered_at), AGG(sum(orders.amount)) AS v FROM orders GROUP BY 1, 2, 3` runs under `slayer`
- **THEN** it returns the rows of the native query with dimensions `orders.region` and that `last(…)` aliased `d`, the month of `orders.ordered_at`, and metric `sum(orders.amount)` aliased `v`

#### Scenario: An aggregation named like a library function
- **WHEN** dataset `fn` declares the aggregations `nvl`, `round` and `to_date`, each as `MAX({value})`, and `SELECT nvl(fn.amount) AS m FROM fn`, `SELECT round(fn.amount) AS m FROM fn` and `SELECT to_date(fn.amount) AS m FROM fn` run under `slayer`
- **THEN** each returns the largest `amount`, as the native query with that metric does, and converts to a query whose metric keeps the written name

#### Scenario: Another dataset keeps the library function
- **WHEN** a dataset that declares no aggregation `round` is read by `SELECT round(amount) AS r FROM <that dataset>` in the same store
- **THEN** `round` is the library function, one value per row

#### Scenario: A metric that is a window over an aggregate
- **WHEN** `orders` declares the metric `revenue_rank` as `RANK() OVER (ORDER BY SUM(amount) DESC)`, and `SELECT orders.region AS d, AGG(orders.revenue_rank) AS m FROM orders GROUP BY 1`, the same with `orders.revenue_rank` bare, and the same with `revenue_rank` bare run under `slayer`
- **THEN** each returns the rows of the native query with dimension `orders.region` and metric `orders.revenue_rank`

#### Scenario: A name FROM does not capture, aggregate-valued or not
- **WHEN** `SELECT status, revenue_per_customer FROM orders`, `SELECT status, customers.customer_count FROM orders` and `SELECT status, customers.region FROM orders` run under `slayer`, the first two naming a model-scoped metric and a related dataset's metric
- **THEN** the first two group by `status` and evaluate the metric, and the third lists `status` and `region` values with no aggregation

#### Scenario: Sort keys of a rank
- **WHEN** `SELECT sales.region, sales.city, rank(order_by=[asc(sales.city), asc(sales.region)]) AS r FROM sales GROUP BY 1, 2` and a statement ranking by `desc(sum(sales.amount))` run under `slayer`
- **THEN** each returns the rows of the native query with that metric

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

### Requirement: A bound positional placeholder is a literal under every conformance
A positional placeholder (`lang/statements`) bound to a value SHALL be accepted under `slayer` and under `ossie`
wherever a literal of the value's type is. A `{name}` placeholder stays a `slayer` reading.

#### Scenario: A positional value under ossie-l2
- **WHEN** `SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp WHERE deptno = $1 GROUP BY deptno` runs under `ossie` with the value `10`
- **THEN** it returns `(10, 8750.00)`

### Requirement: The default conformance groups by a relation's rows

Under `slayer`, a `GROUP BY` key written `<relation>.*`, `<relation>` a relation of the statement's `FROM` or a path from one, SHALL be the native dataset dimension over that relation (`queries/dataset-dimensions`): the statement groups by the relation's row identity and returns no column for it. `<relation>.*` in a select list SHALL keep its meaning (› The default conformance reads a top-level star as its columns). A bare relation name as a grouping key SHALL keep its meaning as a column reference. Under `ossie` the key SHALL fail with the typed error of › ossie accepts Layer 2 queries only, naming the construct and its clause, before any database is read.

#### Scenario: A statement groups by a relation's rows
- **WHEN** on the twins fixture of `queries/dataset-dimensions` a statement over `orders` selects the customer's name and `SUM(amount)` and groups by that name and by the `customers` relation's star, under `slayer`
- **THEN** it returns (Ann, 30), (Ann, 5), (Bob, 7) in two columns, as the native query with dimensions `orders.customers.*` and `orders.customers.name` does

#### Scenario: A relation without a row identity is refused
- **WHEN** a statement groups by the star of a relation whose dataset declares no primary key
- **THEN** it fails with the native `PartitionKeyWithoutPrimaryKeyError`, naming the relation as the statement spells it

#### Scenario: ossie refuses the key
- **WHEN** the statement of "A statement groups by a relation's rows" runs under `ossie`
- **THEN** it fails with a typed error naming the `<relation>.*` grouping key and the `GROUP BY` clause

### Requirement: A select item covered by the grouping keys is one value per group
In a `SELECT` with a `GROUP BY`, a column read outside every aggregate SHALL be covered when it sits inside an
expression equal to a grouping key, the key itself included; two expressions are equal when they read the same
columns through the same operators and functions, as bound. A select item all of whose columns outside its
aggregates are covered SHALL be one value per group under every conformance: it SHALL add no grouping key and SHALL
be refused by none. A key naming a relation's rows (`<relation>.*`) SHALL cover only itself.

#### Scenario: A scalar over a grouping expression
- **WHEN** `SELECT upper(orders.status), count(*) AS n, coalesce(upper(orders.status), upper(orders.status)) AS r FROM orders GROUP BY 1` runs under `slayer` and under `ossie`
- **THEN** under both it returns one row per `upper(orders.status)`, and it converts to a query whose one dimension is `upper(orders.status)` and whose metrics are `n` and `r`

#### Scenario: A covered field beside an aggregate
- **WHEN** `SELECT upper(orders.status), sum(orders.amount) + length(upper(orders.status)) AS t FROM orders GROUP BY 1` runs under `ossie`
- **THEN** it returns the rows it returns under `slayer`

#### Scenario: A date_trunc key and a filled key
- **WHEN** `SELECT date_trunc('month', orders.ordered_at) AS m, count(*) AS n, coalesce(date_trunc('month', orders.ordered_at), date_trunc('month', orders.ordered_at)) AS r FROM orders GROUP BY 1` runs under `slayer` and under `ossie`, and `SELECT orders.status, count(orders.*) AS n, upper(orders.status) AS u FROM orders GROUP BY orders.status WITH FILL` under `slayer`
- **THEN** each returns one row per key, `r` and `u` being metrics of the converted query

#### Scenario: A column outside every key
- **WHEN** `SELECT upper(orders.status), lower(orders.status) AS l, count(*) AS n FROM orders GROUP BY 1` runs under `slayer` and under `ossie`, and `SELECT count(orders.*) AS n, orders.status AS s FROM orders GROUP BY orders.*` under `slayer`
- **THEN** under `slayer` `l` and `s` become grouping keys, and under `ossie` the first fails naming `lower(orders.status)` with the hint to add it to `GROUP BY`

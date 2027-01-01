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

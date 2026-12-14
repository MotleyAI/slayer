## ADDED Requirements

### Requirement: FILTER applies to every aggregate-valued term
`E FILTER (WHERE c)` SHALL be accepted on every term `E` whose value is an aggregate — a dataset metric reference (`d.m`, or a bare metric name wherever a bare name names a metric), `AGG(d.m)`, a model-scoped metric, a query alias of another metric entry, a parenthesised expression and a transform call — in every position such a term is accepted: a metric, a filter, an order key, an aggregation source, an aggregation parameter, and a dimension where an aggregate is accepted. It SHALL mean `E` with `c` conjoined to the condition of every aggregation inside `E` that reads rows, each then evaluated as `agg(…) FILTER (WHERE c)` (› An aggregation accepts a FILTER clause). An aggregation whose source has a row-level leaf — plain, with `partition_by=`, with `window=`, or a `first` / `last` ranking rows — reads rows; an aggregation with no row-level leaf — a second-order aggregation, a `first` / `last` over an aggregate — reads cells, SHALL take no condition, and its operand SHALL be treated by this rule in turn; the aggregations of every metric `E` reads, at any depth, SHALL be treated by this rule too. An aggregation that already has the condition `d` SHALL read the rows where `d AND c` holds, and `(E FILTER (WHERE d)) FILTER (WHERE c)` SHALL equal `E FILTER (WHERE d AND c)`. `c` SHALL be read in the frame where the clause is written — the query, or the stored definition holding it — and each aggregation SHALL accept or refuse it by the rules of an aggregation's own `FILTER`, so `E FILTER (WHERE c)` SHALL return the rows and values of `E` written out with `FILTER (WHERE c)` on each aggregation that reads rows, or fail with the same typed error. The restriction SHALL apply per source row: a cell with rows but none passing `c` SHALL keep its place in every transform domain and windowed bucket and take the aggregation's empty value. A term with no aggregation that reads rows — a field, a literal — SHALL be refused with a typed error naming the `FILTER` clause. Inside a dataset metric's expression, where a bare name is a field, a metric of the dataset SHALL be filtered as `AGG(m) FILTER (WHERE c)`. A stored definition SHALL be checked at save exactly as a query reading it is. An unnamed term with the clause SHALL take its result key from its full text by the existing expression-naming rule, and SHALL never share a result key or a value with the same term unfiltered or filtered by another condition.

#### Scenario: A filtered metric equals its expression filtered
- **WHEN** `orders` has the metric `revenue` defined as `sum(amount)`, and three queries on `orders` by `region` have the measures `orders.revenue FILTER (WHERE status = 'paid')`, `AGG(orders.revenue) FILTER (WHERE status = 'paid')` and `sum(amount) FILTER (WHERE status = 'paid')`
- **THEN** all three return the same values

#### Scenario: A derived metric is filtered in every aggregation
- **WHEN** `orders` has the metric `aov` defined as `sum(amount) / count(*)`, and queries by `region` have the measures `orders.aov FILTER (WHERE status = 'paid')`, `(sum(amount) / count(*)) FILTER (WHERE status = 'paid')` and `sum(amount) FILTER (WHERE status = 'paid') / count(*) FILTER (WHERE status = 'paid')`
- **THEN** all three return the same values

#### Scenario: A metric's own condition is conjoined
- **WHEN** `orders` has the metric `paid_revenue` defined as `sum(amount) FILTER (WHERE status = 'paid')`, and a query by `region` has the measure `orders.paid_revenue FILTER (WHERE amount > 10)`
- **THEN** it returns the values of `sum(amount) FILTER (WHERE status = 'paid' AND amount > 10)`

#### Scenario: A second-order aggregation filters its inner rows only
- **WHEN** a query by `region` has the measure `(avg(sum(amount, partition_by=customer_id))) FILTER (WHERE status = 'paid')`
- **THEN** it returns the values of `avg(sum(amount, partition_by=customer_id) FILTER (WHERE status = 'paid'))`

#### Scenario: A ranked pick over a filtered metric
- **WHEN** a query by month has the measure `(orders.revenue / first(orders.revenue)) FILTER (WHERE status = 'paid')`
- **THEN** it returns the values of `sum(amount) FILTER (WHERE status = 'paid') / first(sum(amount) FILTER (WHERE status = 'paid'))`

#### Scenario: A transform over a filtered metric keeps every bucket
- **WHEN** a query by month, where one month has orders but none paid, has the measure `cumsum(orders.revenue) FILTER (WHERE status = 'paid')`
- **THEN** it returns, month for month and that month included, the values of `cumsum(sum(amount) FILTER (WHERE status = 'paid'))`

#### Scenario: A windowed metric reads only the passing interval rows
- **WHEN** `orders` has the metric `trailing` defined as `sum(amount, window='3m')`, and a query by month has the measure `orders.trailing FILTER (WHERE status = 'paid')`
- **THEN** it returns the values of `sum(amount, window='3m') FILTER (WHERE status = 'paid')`

#### Scenario: Components homed apart are each filtered
- **WHEN** a query by `customers.region` has the measure `(sum(orders.amount) / count(customers.*)) FILTER (WHERE c)`, once with `c` = `customers.region = 'EAST'` and once with `c` = `orders.status = 'paid'`
- **THEN** each gives the outcome of `sum(orders.amount) FILTER (WHERE c) / count(customers.*) FILTER (WHERE c)`: the same rows and values, or the same typed error

#### Scenario: Every position
- **WHEN** a query by `region` uses `orders.revenue FILTER (WHERE status = 'paid')` as a filter (`> 100`), as an order key, as an aggregation source (`max(…)` by a coarser grain) and as an aggregation parameter, and another query uses `sum(amount) FILTER (WHERE status = 'paid')` in its place
- **THEN** each pair gives the same outcome: the same rows and values, or the same typed error

#### Scenario: A field is refused
- **WHEN** a query has the measure `orders.amount FILTER (WHERE status = 'paid')` where `amount` is a field
- **THEN** it fails with the typed error naming the `FILTER` clause, before any SQL is generated

#### Scenario: Filtered and unfiltered stay apart
- **WHEN** a query by `region` has the unnamed measures `orders.revenue FILTER (WHERE status = 'paid')` and `orders.revenue`
- **THEN** each has its own result key and its own values

#### Scenario: A stored metric filters a metric
- **WHEN** a dataset tool adds to `orders` the metric `paid` with expression `AGG(revenue) FILTER (WHERE status = 'paid')`, and a query by `region` asks for `orders.paid`
- **THEN** the save succeeds and the query returns the values of `sum(amount) FILTER (WHERE status = 'paid')`

#### Scenario: A stored metric's condition is checked at save
- **WHEN** a dataset tool adds to `orders` the metric `bad` with expression `AGG(revenue) FILTER (WHERE amount > avg(amount))`
- **THEN** the save fails with the typed error naming the `FILTER` clause

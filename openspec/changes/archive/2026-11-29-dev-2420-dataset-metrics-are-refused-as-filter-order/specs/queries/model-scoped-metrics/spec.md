## MODIFIED Requirements

### Requirement: A bare name resolves as alias, then model-scoped metric
A bare name in a query's metric position SHALL resolve, in order, to a query alias, then to a model-scoped metric of the query's datasource, then by the legacy conversion of a query that names a population, and otherwise SHALL fail with the unknown-metric error suggesting qualified names. The same order SHALL apply in binding, population inference and `recommend_population`. Matching SHALL follow `queries/identifier-case`. A model-scoped metric SHALL be usable in every position its expression written out is legal in, per `queries/saved-measures` › Position parity and resolution order: as a metric entry, inside a metric expression (`revenue_per_customer * 100`), in a filter, as an order key, as an aggregation source or argument, and under a transform; where its expression written out is refused, the name SHALL be refused with the same typed error.

#### Scenario: A bare model-scoped metric in a root-less query
- **WHEN** on Appendix B.1 data a query asks for the metric `revenue_per_customer`, defined as `AGG(orders.total_revenue) / COUNT(DISTINCT customers.customer_id)` with `orders.total_revenue = SUM(amount)`
- **THEN** the result is one row with `revenue_per_customer` = 162.5 (650 / 4)

#### Scenario: An alias shadows a model-scoped metric
- **WHEN** a query aliases `sum(orders.amount)` as `revenue_per_customer` and also names `revenue_per_customer`
- **THEN** the bare name resolves to the alias

#### Scenario: Neither alias nor metric
- **WHEN** a query names the bare metric `nope` and no alias or model-scoped metric has that name
- **THEN** the query fails with the unknown-metric error suggesting qualified names

#### Scenario: A model-scoped metric only in a filter
- **WHEN** on Appendix B.1 data a query with dimension `customers.region` and metric `orders.total_revenue` filters on `revenue_per_customer > 200`, and `revenue_per_customer` is not among its metrics
- **THEN** the only row is `WEST` with `orders.total_revenue` = 300

#### Scenario: A model-scoped metric as an aggregation source and an order key
- **WHEN** one query uses `revenue_per_customer` as an order key and inside an aggregation source, and another writes `sum(orders.amount) / count(distinct customers.customer_id)` in its place
- **THEN** each pair gives the same outcome: the same rows and values, or the same typed error

### Requirement: AGG evaluates a dataset metric as one component
`AGG(d.m)` SHALL evaluate the dataset metric `m` of dataset `d` as one component homed on `d`, returning the same values as the metric reference `d.m`. It SHALL be accepted in model-scoped metrics, in query expressions, and in stored dataset metrics, where its argument follows that definition's own reference rules (`AGG(m)` for a metric of the same dataset, `AGG(path.m)` across to-one relationships); in a query expression it SHALL be accepted in every position the reference `d.m` is (`queries/saved-measures` › Position parity and resolution order). Its argument SHALL be a single reference to a dataset metric; `AGG` with a `FILTER` clause, `AGG` of a field, `AGG` of a model-scoped metric and `AGG` of any other expression SHALL each be refused with a typed error, at save for a stored definition and before SQL generation for a query. In a stored dataset metric, `AGG(source.x)` (`source` in any case) SHALL be Ossie's evaluation of a measure of the dataset's source, never a relationship path or a dataset named `source`, and SHALL follow `models/semantic-model-documents` ("Entities SLayer cannot evaluate yet still load"). A stored dataset metric using any other `AGG` form, which Ossie does not define in that position, SHALL be stored only in its entity's `SLAYER` extension when it belongs to a document.

#### Scenario: AGG in a query equals the metric reference
- **WHEN** a query asks for `AGG(orders.total_revenue)` and another for `orders.total_revenue`, both by `customers.region`
- **THEN** both return the same values

#### Scenario: AGG of a field is refused
- **WHEN** a query asks for `AGG(orders.amount)` where `amount` is a field
- **THEN** the query fails with a typed error stating that AGG takes a dataset metric

#### Scenario: AGG with FILTER is refused
- **WHEN** a model-scoped metric `AGG(orders.total_revenue) FILTER (WHERE orders.status = 'paid')` is saved
- **THEN** the save fails with a typed error stating that AGG takes no FILTER clause

#### Scenario: AGG(source.x) in a dataset metric is never a path
- **WHEN** dataset `orders` has a to-one relationship named `source` to a dataset with metric `revenue`, and a dataset tool adds to `orders` the metric `r` with expression `AGG(source.revenue)`
- **THEN** the save fails with the typed error for a definition SLayer cannot evaluate yet, naming `r` and stating that it evaluates a measure of its source

#### Scenario: AGG in a filter, an order key and an aggregation source
- **WHEN** a query by `customers.region` uses `AGG(orders.total_revenue)` in a filter, as an order key and as an aggregation source, and another uses `sum(orders.amount)` in its place
- **THEN** each pair gives the same outcome: the same rows and values, or the same typed error

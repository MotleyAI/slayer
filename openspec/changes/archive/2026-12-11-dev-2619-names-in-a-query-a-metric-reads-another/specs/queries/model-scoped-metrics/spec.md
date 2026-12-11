## MODIFIED Requirements

### Requirement: A bare name resolves as alias, then model-scoped metric
A bare name in a query's metric position SHALL resolve, in order, to a name the same query declares (`queries/references` › A bare name is a metric), then to a model-scoped metric of the query's datasource, then by the legacy conversion of a query that names a population, and otherwise SHALL fail with the unknown-metric error suggesting qualified names. An entry SHALL NOT read the name it declares itself, so an entry aliased as a model-scoped metric's name reads that metric. The same order SHALL apply in binding, population inference and `recommend_population`. Matching SHALL follow `queries/identifier-case`. A model-scoped metric SHALL be usable in every position its expression written out is legal in, per `queries/saved-measures` › Position parity and resolution order: as a metric entry, inside a metric expression (`revenue_per_customer * 100`), in a filter, as an order key, as an aggregation source or argument, and under a transform; where its expression written out is refused, the name SHALL be refused with the same typed error.

#### Scenario: A bare model-scoped metric in a root-less query
- **WHEN** on Appendix B.1 data a query asks for the metric `revenue_per_customer`, defined as `AGG(orders.total_revenue) / COUNT(DISTINCT customers.customer_id)` with `orders.total_revenue = SUM(amount)`
- **THEN** the result is one row with `revenue_per_customer` = 162.5 (650 / 4)

#### Scenario: An alias shadows a model-scoped metric
- **WHEN** a query aliases `sum(orders.amount)` as `revenue_per_customer` and also names `revenue_per_customer`
- **THEN** the bare name resolves to the alias

#### Scenario: A sibling alias shadows a model-scoped metric inside a metric
- **WHEN** on Appendix B.1 data a query aliases `sum(orders.amount)` as `revenue_per_customer` and measures `revenue_per_customer * 2` aliased `twice`
- **THEN** `twice` is 1300, twice the alias's value

#### Scenario: An entry aliased as a model-scoped metric reads the metric
- **WHEN** on Appendix B.1 data a query measures `{"metric": "revenue_per_customer", "alias": "revenue_per_customer"}`
- **THEN** the result is one row with `revenue_per_customer` = 162.5

#### Scenario: Neither alias nor metric
- **WHEN** a query names the bare metric `nope` and no alias or model-scoped metric has that name
- **THEN** the query fails with the unknown-metric error suggesting qualified names

#### Scenario: A model-scoped metric only in a filter
- **WHEN** on Appendix B.1 data a query with dimension `customers.region` and metric `orders.total_revenue` filters on `revenue_per_customer > 200`, and `revenue_per_customer` is not among its metrics
- **THEN** the only row is `WEST` with `orders.total_revenue` = 300

#### Scenario: A model-scoped metric as an aggregation source and an order key
- **WHEN** one query uses `revenue_per_customer` as an order key and inside an aggregation source, and another writes `sum(orders.amount) / count(distinct customers.customer_id)` in its place
- **THEN** each pair gives the same outcome: the same rows and values, or the same typed error

## MODIFIED Requirements

### Requirement: Declared cardinality never changes a value
Every aggregation SHALL count each home row once in each output group it matches after the
filters, whatever the data, unless every hop it is evaluated across is trusted
(`models/join-cardinality` › Trusted hops). Declared cardinality and declared keys decide
which paths exist and what a dataset determines, never how often a home row counts. An
untrusted provably to-one hop SHALL keep its typing: it determines, raises no associated-grain
warning, is accepted under `to_many_handling: "error"`, and admits `partition_by=` keys
across it. A dimension computed from fields beyond such a hop SHALL count a home row once
per distinct computed value, never once per matching row. With data satisfying every
declared cardinality, results SHALL be identical whether the hops are trusted or not.

#### Scenario: A duplicated dimension row counts once per group
- **WHEN** on the Appendix B seed with customer C1 appearing twice, both in `EAST`, and the
  `orders → customers` relationship untrusted, a query selects dimension
  `customers.region` and metric `orders.total_revenue`
- **THEN** EAST is 350 and WEST 300, on SQLite and DuckDB, with no warning

#### Scenario: A filter across a duplicated row counts once
- **WHEN** the same seed and query run with no dimensions and filter
  `customers.region = 'EAST'`
- **THEN** the result is 350

#### Scenario: The duplicated value is reachable only by trusting
- **WHEN** the same relationship declares `trusted: true`
- **THEN** EAST is 650

#### Scenario: A row in two groups counts in each
- **WHEN** customer C3 appears once in `SOUTH` and once in `WEST`, the relationship untrusted
- **THEN** `orders.total_revenue` is 300 in SOUTH and 300 in WEST

#### Scenario: Clean data does not depend on trust
- **WHEN** the unmodified Appendix B seed is queried by `customers.region` with the
  relationship trusted, and again untrusted
- **THEN** both runs return identical rows

#### Scenario: A computed dimension counts each distinct value once
- **WHEN** C1 appears once in `EAST` and once in `WEST`, untrusted, and the query groups by
  `CASE WHEN customers.region IN ('EAST', 'WEST') THEN 'coast' END`
- **THEN** each of C1's orders counts once in `coast`

#### Scenario: A filter and a dimension on one dataset bind the same row
- **WHEN** C1 appears once as (`EAST`, `gold`) and once as (`WEST`, `silver`), untrusted, and
  the query groups by `customers.region` with filter `customers.tier = 'gold'`
- **THEN** C1's orders count in EAST only

#### Scenario: Error mode accepts an untrusted declared dimension
- **WHEN** the duplicated-C1 query runs under `to_many_handling: "error"`
- **THEN** it returns EAST 350 instead of refusing

#### Scenario: Every aggregation family counts the home row once
- **WHEN** on the duplicated-C1 seed, untrusted, the query groups by `customers.region` and
  selects `count(*)`, `avg(orders.amount)`, `count_distinct(orders.order_id)`,
  `last(orders.amount)`, `collect(orders.order_id)`, a windowed and a ranked aggregate over
  `orders`, and `sum(orders.amount)` with an aggregate filter on `orders`
- **THEN** each value equals the same query over the de-duplicated seed

#### Scenario: A to-many dataset beneath nested untrusted hops is read row by row
- **WHEN** `statuses`, `plans` and `charges` each relate to `subscriptions` on (`customer`, `month`), `charges` also
  relates to `plans`, every relationship untrusted; one subscription has an `active` status row that is eligible and a
  `churned` one that is not, one plan and one cancel charge of -60; and a query with `population: "subscriptions"`
  filters `subscriptions.statuses.status = 'active'`, groups by `subscriptions.statuses.eligible` and selects
  `count(subscriptions.*)` and `sum(subscriptions.plans.charges.amount)` with an aggregate filter on the charge kind
- **THEN** the only row is eligible, count 1, sum -60, whichever status row is stored first, on SQLite and DuckDB

#### Scenario: Nested untrusted hops return what trusted ones return on clean data
- **WHEN** on that model, with data satisfying every declared cardinality, in either stored order of the status rows,
  a query reads `statuses` fields beneath two or three nested untrusted to-one hops — as a dimension alone, under a
  filter that rejects NULL, or under one that does not — with a subscription that has no status row, a charge with no
  plan and a plan with no subscription present
- **THEN** each query returns the rows it returns with every relationship trusted

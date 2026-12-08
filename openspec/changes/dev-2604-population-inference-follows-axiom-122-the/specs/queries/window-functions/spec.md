## MODIFIED Requirements

### Requirement: A window with no aggregate-valued operand is a windowed column of one dataset

A window function whose arguments, partition keys and order keys hold no aggregate, transform or attached value SHALL be row-level: a windowed column of one dataset (`models/field-expressions` › A windowed field is a column of its dataset), computed over that dataset's rows passing its `filters` and the session policy, before any join, query filter or aggregation reads it, and then read as a column. Written in a field's `expression` or `filter`, its dataset SHALL be the declaring dataset. Written in a query, its dataset SHALL be the dataset its references are anchored at, a query alias anchored as the expression it names; references anchored at different datasets SHALL meet at the closest dataset determining each anchor over provably to-one hops, several closest candidates failing as ambiguous; a window anchored at a query stage SHALL run over that stage's rows. A row-level window in a query with no reference, or whose only references are to the time spine, SHALL fail with a typed error. A row-level window in a query SHALL be accepted in every position a windowed field is: dimension, time dimension, aggregation source, inside `FILTER (WHERE …)` and `CASE`, partition key, ranking key, order key, query filter and raw rows; in metric position it SHALL follow the rules of an aggregate-free measure. Its value SHALL NOT depend on the query's filters, on which dataset roots the query, or on the joins that reach it, and SHALL equal the value of a field of its dataset declared with the same text. Two occurrences of one window over one dataset in a query SHALL be computed once. Under a query zone, a timestamp read inside a row-level window SHALL be the query zone's wall clock, while the dataset's `filters`, field filters and session policy beneath the window SHALL see stored values.

#### Scenario: Inline as a dimension
- **WHEN** a query has the dimension `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at)` and the metric `sum(orders.amount)`
- **THEN** it returns `120` for `1`, `70` for `2` and `90` for `3`

#### Scenario: A query filter does not change the window
- **WHEN** a raw-row query lists `orders.id` and `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at)` with the filter `orders.id > 1`
- **THEN** orders `2` to `7` carry `2, 3, 1, 2, 3, 1`, the values computed over every order

#### Scenario: Inline as a query filter
- **WHEN** a query has the dimension `orders.region`, the metric `sum(orders.amount)` and the filter `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at) = 1`
- **THEN** it returns `10` for EU, `40` for US and `70` for AS

#### Scenario: Inline as an aggregation source and inside FILTER
- **WHEN** a query has the metrics `max(ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at))` and `sum(orders.amount) FILTER (WHERE ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at) = 1)` and no dimension
- **THEN** it returns `3` and `120`

#### Scenario: Inline as a partition key, a ranking key and an order key
- **WHEN** queries use `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at)` where `models/field-expressions` › A windowed field is a column of its dataset uses `orders.rn` as a partition key, as a ranking key and as an order key of a grouped query
- **THEN** each returns the values that requirement's scenario gives

#### Scenario: The anchor decides whose rows are numbered
- **WHEN** a raw-row query rooted at `orders` lists `orders.id` with `RANK() OVER (ORDER BY orders.customers.id DESC)`, and another with `RANK() OVER (ORDER BY customers.id DESC)`
- **THEN** in the first, orders `1` to `7` carry `5, 5, 3, 3, 1, 1, 5`, ranks over the seven orders; in the second they carry `4, 4, 3, 3, 2, 2, 4`, ranks over the four customers

#### Scenario: An alias anchors as the field it names
- **WHEN** a raw-row query rooted at `orders` lists `orders.id` and `customers.id` as `cid`, filtered by `RANK() OVER (ORDER BY cid DESC) = 2`, and another filtered by `RANK() OVER (ORDER BY customers.id DESC) = 2`
- **THEN** both return orders `5` and `6`

#### Scenario: A window reading a to-one joined field
- **WHEN** a raw-row query lists `orders.id` and `ROW_NUMBER() OVER (PARTITION BY orders.customers.tier ORDER BY orders.id)`
- **THEN** orders `1` to `7` carry `1, 2, 1, 2, 3, 4, 5`

#### Scenario: Inline equals the field
- **WHEN** field `orders.rn` is declared with the portable expression `ROW_NUMBER() OVER (PARTITION BY region ORDER BY ordered_at)`, and a raw-row query lists `orders.id`, `orders.rn` and `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at)`
- **THEN** the two columns are equal on every row, and the emitted statement computes the window once

#### Scenario: A window with no reference is refused
- **WHEN** a query's dimension is `ROW_NUMBER() OVER ()`, and another's is a window whose only reference is a time-spine field
- **THEN** each fails with a typed error naming the window and stating that it names no dataset

#### Scenario: A window over a query stage
- **WHEN** a query's first stage `by_region` has the dimension `orders.region` and the metric `sum(orders.amount)` named `total`, and its final stage lists raw rows `by_region.region` and `RANK() OVER (ORDER BY by_region.total DESC)`
- **THEN** it returns `1` for US, `2` for AS and `3` for EU

#### Scenario: A row-level window as a metric
- **WHEN** a query has the dimension `orders.region` and the metric `SUM(orders.amount) OVER (PARTITION BY orders.region)`
- **THEN** it fails with the position typing error for an aggregate-free measure over a non-dimension column, as the metric `round(orders.amount, 2)` does

#### Scenario: The query zone applies inside the window
- **WHEN** dataset `events(id, at)` holds the UTC instants `(1, 2024-01-01 22:30)` and `(2, 2024-01-01 23:30)`, and a raw-row query in zone `Europe/Berlin` lists `events.id` and `ROW_NUMBER() OVER (PARTITION BY CAST(events.at AS DATE) ORDER BY events.id)`
- **THEN** both events carry `1`, the two instants falling on different Berlin days; with no query zone they carry `1` and `2`

#### Scenario: The session policy restricts the rows before the window
- **WHEN** a session policy restricts `orders` to `region = 'US'` and a raw-row query lists `orders.id` and `ROW_NUMBER() OVER (ORDER BY orders.id)`
- **THEN** it returns orders `4`, `5` and `6` with `1`, `2` and `3`

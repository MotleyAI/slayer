## REMOVED Requirements

### Requirement: A window with no aggregate-valued operand is a windowed column of one dataset
**Reason**: A row-level window written in a query was computed over every row of its dataset before the query's filters, unlike SQL's `WHERE` and Ossie Layer 2, and unlike `partition_by=` aggregates and measure-level windows in the same query.
**Migration**: Replaced by "A window with no aggregate-valued operand is homed on one dataset": a window in a stored definition is unchanged; a window written in a query reads the rows the query's field filters keep. To window over every row of a dataset regardless of the query's filters, declare it as a field of that dataset, or compute it in an inner stage and filter in the outer one.

## ADDED Requirements

### Requirement: A window with no aggregate-valued operand is homed on one dataset

A window function whose arguments, partition keys and order keys hold no aggregate, transform or attached value SHALL be row-level and homed on one dataset.

Written in a field's `expression` or `filter`, it SHALL be a windowed column of the declaring dataset (`models/field-expressions` › A windowed field is a column of its dataset), computed over that dataset's rows passing its `filters` and the session policy, before any join, query filter or aggregation reads it.

Written in a query, it is a **query window**. Its dataset SHALL be the dataset its references are anchored at, a query alias anchored as the expression it names; references anchored at different datasets SHALL meet at the closest dataset determining each anchor over provably to-one hops, several closest candidates failing as ambiguous; a window anchored at a query stage SHALL run over that stage's rows. A query window SHALL be computed over its dataset's rows passing its `filters` and the session policy that the query's field-typed filter conjuncts reading no aggregate and no query window keep, each conjunct restricting that dataset exactly as it restricts the home of an aggregation (`queries/semantics` › Filters restrict every home of an inferred query): inlined where the dataset determines every reference of the conjunct, by association across a non-determining path, and as a one-sided association across a product hop (`queries/unrelated-datasets` › Filters across a product hop are one-sided associations). A `date_range`, a time-spine bound and a query-declared INNER join SHALL restrict it as the field filters they are. Its rows SHALL be its dataset's rows, never the population's cells. A filter conjunct reading a query window SHALL keep or drop rows after the windows are computed, never changing a window's input. Measure-typed filters, order, limit and offset SHALL NOT change a query window's value. A query window SHALL be read as a column of its dataset, in every position and with that column's cardinality; a query window reading another SHALL read its value over the same rows. A query window anchored at a dataset with no primary key other than the population of the plan computing it SHALL fail with a typed error.

A row-level window in a query with no reference, or whose only references are to the time spine, SHALL fail with a typed error. A row-level window in a query SHALL be accepted in every position a windowed field is: dimension, time dimension, aggregation source, inside `FILTER (WHERE …)` and `CASE`, partition key, ranking key, order key, query filter and raw rows; in metric position it SHALL follow the rules of an aggregate-free measure. Its value SHALL NOT depend on which dataset roots the query or on the joins that reach it, and where no field filter restricts its dataset it SHALL equal the value of a field of its dataset declared with the same text. Two occurrences of one window over one dataset in a query SHALL be computed once. Under a query zone, a timestamp read inside a row-level window SHALL be the query zone's wall clock, while the dataset's `filters`, field filters and session policy beneath the window SHALL see stored values.

#### Scenario: Inline as a dimension
- **WHEN** a query has the dimension `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at)` and the metric `sum(orders.amount)`
- **THEN** it returns `120` for `1`, `70` for `2` and `90` for `3`

#### Scenario: A query filter restricts the window
- **WHEN** a raw-row query lists `orders.id` and `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at)` with the filter `orders.id > 1`
- **THEN** orders `2` to `7` carry `1, 2, 1, 2, 3, 1`, the values computed over the orders the filter keeps

#### Scenario: A window dimension under a filter
- **WHEN** a query has the dimension `NTILE(2) OVER (ORDER BY orders.amount)`, the metric `count(orders.*)` and the filter `orders.region = 'US'`
- **THEN** it returns `2` for bucket `1` and `1` for bucket `2`, the quantiles of the three US orders

#### Scenario: A dimension window and a metric rank agree
- **WHEN** under the filter `orders.region = 'EU'` a raw-row query lists `orders.id` and `RANK() OVER (ORDER BY orders.amount DESC)`, and a query over the dimension `orders.id` has the metric `rank(sum(orders.amount), direction='desc')`
- **THEN** both give orders `1`, `2` and `3` the ranks `3`, `2` and `1`

#### Scenario: A window and the partitioned aggregate it spells read the same rows
- **WHEN** a query has the dimensions `orders.id`, `SUM(orders.amount) OVER (PARTITION BY orders.region)` and `sum(orders.amount, partition_by=orders.region)` and the filter `orders.amount > 10`
- **THEN** both window columns carry `50` for the EU orders, `150` for the US orders and `70` for the AS order

#### Scenario: Inline as a query filter
- **WHEN** a query has the dimension `orders.region`, the metric `sum(orders.amount)` and the filter `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at) = 1`
- **THEN** it returns `10` for EU, `40` for US and `70` for AS

#### Scenario: A filter on a window applies after the windows
- **WHEN** a query has the dimension `orders.region`, the metric `sum(orders.amount)` and the filters `orders.id > 1` and `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at) = 1`, in either order
- **THEN** it returns `20` for EU, `40` for US and `70` for AS

#### Scenario: Inline as an aggregation source and inside FILTER
- **WHEN** a query has the metrics `max(ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at))` and `sum(orders.amount) FILTER (WHERE ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at) = 1)` and no dimension; and another has the second metric and the filter `orders.id > 1`
- **THEN** the first returns `3` and `120`; the second returns `130`

#### Scenario: Inline as a partition key, a ranking key and an order key
- **WHEN** queries use `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at)` where `models/field-expressions` › A windowed field is a column of its dataset uses `orders.rn` as a partition key, as a ranking key and as an order key of a grouped query
- **THEN** each returns the values that requirement's scenario gives

#### Scenario: A date range restricts the window
- **WHEN** a raw-row query lists `orders.id`, the time dimension `orders.ordered_at` by day with the date range `2024-01-02` to `2024-01-03`, and `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at)`
- **THEN** orders `2`, `3`, `5` and `6` carry `1`, `2`, `1` and `2`

#### Scenario: The anchor decides whose rows are numbered
- **WHEN** a raw-row query rooted at `orders` lists `orders.id` with `RANK() OVER (ORDER BY orders.customers.id DESC)`, and another with `RANK() OVER (ORDER BY customers.id DESC)`
- **THEN** in the first, orders `1` to `7` carry `5, 5, 3, 3, 1, 1, 5`, ranks over the seven orders; in the second they carry `4, 4, 3, 3, 2, 2, 4`, ranks over the four customers

#### Scenario: A filter restricts a joined anchor by association
- **WHEN** a raw-row query rooted at `orders` lists `orders.id` and `RANK() OVER (ORDER BY customers.id DESC)` with the filter `orders.amount >= 50`
- **THEN** orders `5` and `6` carry `1` and order `7` carries `2`, ranks over customers `3` and `1`, the customers with a kept order

#### Scenario: A filter across a fanning path restricts the anchor by association
- **WHEN** a raw-row query rooted at `customers` lists `customers.id` and `ROW_NUMBER() OVER (ORDER BY customers.id)` with the filter `orders.amount > 50`
- **THEN** it returns customer `1` with `1` and customer `3` with `2`

#### Scenario: A window anchored at a fanning dataset
- **WHEN** a query with the population `customers` has the dimension `customers.id`, the metric `max(ROW_NUMBER() OVER (ORDER BY orders.amount))` and the filter `orders.amount > 20`
- **THEN** it returns `5` for customer `1`, `2` for customer `2` and `4` for customer `3`

#### Scenario: A query-declared INNER join restricts the window
- **WHEN** a raw-row query rooted at `customers` extends `customers` with an INNER join to `orders` on `customers.id = orders.customer_id` and lists `customers.id` and `ROW_NUMBER() OVER (ORDER BY customers.id DESC)`
- **THEN** customers `1`, `2` and `3` carry `3`, `2` and `1`, and customer `4`, who has no order, is absent

#### Scenario: A window inside a window under a filter
- **WHEN** a raw-row query lists `orders.id` and `MAX(ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at)) OVER ()` with the filter `orders.ordered_at < '2024-01-03'`
- **THEN** orders `1`, `2`, `4`, `5` and `7` each carry `2`

#### Scenario: A measure filter does not change a query window
- **WHEN** a query has the dimension `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at)`, the metric `sum(orders.amount)` and the filter `sum(orders.amount) > 80`
- **THEN** it returns `120` for `1` and `90` for `3`

#### Scenario: An alias anchors as the field it names
- **WHEN** a raw-row query rooted at `orders` lists `orders.id` and `customers.id` as `cid`, filtered by `RANK() OVER (ORDER BY cid DESC) = 2`, and another filtered by `RANK() OVER (ORDER BY customers.id DESC) = 2`
- **THEN** both return orders `5` and `6`

#### Scenario: A window reading a to-one joined field
- **WHEN** a raw-row query lists `orders.id` and `ROW_NUMBER() OVER (PARTITION BY orders.customers.tier ORDER BY orders.id)`
- **THEN** orders `1` to `7` carry `1, 2, 1, 2, 3, 4, 5`

#### Scenario: Inline equals the field
- **WHEN** field `orders.rn` is declared with the portable expression `ROW_NUMBER() OVER (PARTITION BY region ORDER BY ordered_at)`, and a raw-row query lists `orders.id`, `orders.rn` and `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at)`
- **THEN** the two columns are equal on every row

#### Scenario: A windowed field does not see the query filter
- **WHEN** the same query adds the filter `orders.id > 1`
- **THEN** orders `2` to `7` carry `2, 3, 1, 2, 3, 1` for `orders.rn`, computed over every order, and `1, 2, 1, 2, 3, 1` for the inline window, computed over the kept orders

#### Scenario: A window over a keyless dataset
- **WHEN** table `pings(region, v)` has no key and holds `(EU, 1)`, `(EU, 1)`, `(US, 2)` and `(US, 9)`, and a raw-row query lists `pings.region`, `pings.v` and `COUNT(*) OVER (PARTITION BY pings.region)` with the filter `pings.v < 5`
- **THEN** it returns `(EU, 1, 2)` twice and `(US, 2, 1)` once

#### Scenario: A window with no reference is refused
- **WHEN** a query's dimension is `ROW_NUMBER() OVER ()`, and another's is a window whose only reference is a time-spine field
- **THEN** each fails with a typed error naming the window and stating that it names no dataset

#### Scenario: A window over a query stage
- **WHEN** a query's first stage `by_region` has the dimension `orders.region` and the metric `sum(orders.amount)` named `total`, and its final stage lists raw rows `by_region.region` and `RANK() OVER (ORDER BY by_region.total DESC)`
- **THEN** it returns `1` for US, `2` for AS and `3` for EU

#### Scenario: A window over a filtered query stage
- **WHEN** the same final stage adds the filter `by_region.region <> 'US'`
- **THEN** it returns `1` for AS and `2` for EU

#### Scenario: A row-level window as a metric
- **WHEN** a query has the dimension `orders.region` and the metric `SUM(orders.amount) OVER (PARTITION BY orders.region)`
- **THEN** it fails with the position typing error for an aggregate-free measure over a non-dimension column, as the metric `round(orders.amount, 2)` does

#### Scenario: The query zone applies inside the window
- **WHEN** dataset `events(id, at)` holds the UTC instants `(1, 2024-01-01 22:30)` and `(2, 2024-01-01 23:30)`, and a raw-row query in zone `Europe/Berlin` lists `events.id` and `ROW_NUMBER() OVER (PARTITION BY CAST(events.at AS DATE) ORDER BY events.id)`
- **THEN** both events carry `1`, the two instants falling on different Berlin days; with no query zone they carry `1` and `2`

#### Scenario: The session policy restricts the rows before the window
- **WHEN** a session policy restricts `orders` to `region = 'US'` and a raw-row query lists `orders.id` and `ROW_NUMBER() OVER (ORDER BY orders.id)`, and another adds the filter `orders.id > 4`
- **THEN** the first returns orders `4`, `5` and `6` with `1`, `2` and `3`; the second returns orders `5` and `6` with `1` and `2`

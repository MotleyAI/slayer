## ADDED Requirements

### Requirement: A written route is taken as written

A query reference's written route — the segments after its anchor — SHALL be followed hop by hop whatever datasets it
returns to: each dataset the full path (the reading dataset's route to the anchor, then the written route) reaches
again SHALL be a separate occurrence with its own join, and the reference SHALL never be refused as circular. This
SHALL hold for every reading dataset, a named population and an inferred one alike, and in every position: a
dimension, a filter, an order key, a partition key and an aggregation's source. The route the reading dataset takes to
the anchor SHALL itself never repeat a dataset. A definition — a field's `expression` or `filter`, a dataset's
`filters`, a saved metric's formula, a definition default — is not a query reference and SHALL stay judged as
`models/column-definitions` › Revisits are frame-local states. An aggregation SHALL stay homed on its source's
terminal dataset and counted over that dataset's rows, whichever path spells it.

The scenarios below use the **payer seed**: `customers(customer_id PK)` with rows `1`, `2`, `3`;
`orders(order_id PK, customer_id, payer_id, amount)` with rows `(10, 1, 1, 50)`, `(11, 2, 2, 170)`,
`(12, NULL, 3, 5)`, `(13, 1, 4, 7)`; `orders → customers` many-to-one on `customer_id`; and `twin`, a second
dataset over the `orders` table with the same fields and relationship.

#### Scenario: A route back through the anchor runs under the population it returns to
- **WHEN** the payer seed is queried with `population: "orders"`, the dimension `customers.orders.payer_id` and the metric `sum(customers.orders.amount)`
- **THEN** the rows are `(1, 50)`, `(2, 170)`, `(4, 7)` and `(NULL, NULL)`: the dimension reads the orders of each order's customer, order `12` having none, and the measure counts each `orders` row once under its own `payer_id`

#### Scenario: The inferred population reads the dimension from its anchor
- **WHEN** the same query names no population
- **THEN** the rows are `(1, 50)`, `(2, 170)`, `(3, 5)` and `(4, 7)`: the dimension is read from its anchor
  `customers` (`queries/population` › An inferred query does not depend on which dataset hosts it), and order
  `12`, which has no customer, keeps its own `payer_id`

#### Scenario: A twin dataset gives the same rows
- **WHEN** the same query names `population: "twin"`
- **THEN** the rows are `(1, 50)`, `(2, 170)`, `(4, 7)` and `(NULL, NULL)`, the rows `population: "orders"` gives

#### Scenario: A dimension over the route reads sibling rows
- **WHEN** the payer seed is queried with `population: "orders"` and the dimensions `orders.order_id` and `customers.orders.payer_id`
- **THEN** the rows are `(10, 1)`, `(10, 4)`, `(11, 2)`, `(12, NULL)`, `(13, 1)` and `(13, 4)`, the rows the same dimensions give on `twin` (`twin.order_id` for `orders.order_id`)

#### Scenario: The route spelled from the population reads the same rows
- **WHEN** the previous query spells the second dimension `orders.customers.orders.payer_id`
- **THEN** it returns the same six rows

#### Scenario: A route returning over another relationship runs
- **WHEN** `orders` joins `customers` by the many-to-one relationship `customer`, `customers` joins `orders` by the many-to-one relationship `last_order`, and a query with `population: "orders"` selects the dimensions `orders.id` and `orders.customer.last_order.amount`
- **THEN** each order carries the amount of its customer's latest order, the latest order joined as its own occurrence of `orders`

#### Scenario: A filter over the route does not depend on the metric list
- **WHEN** the payer seed is queried with no population, the filter `customers.orders.payer_id = 1` and the metric `sum(orders.amount)`, and again with `count(customers.*)` added before it
- **THEN** `sum(orders.amount)` is `57` in both: the orders whose customer has an order paid by `1`

#### Scenario: A filter over the route keeps the rows with a matching sibling
- **WHEN** the payer seed is queried with no population, the dimension `orders.order_id`, the metric `count(orders.*)` and the filter `customers.orders.payer_id = 1`
- **THEN** the rows are `(10, 1)` and `(13, 1)`

#### Scenario: A partition key over the route is judged like any other key
- **WHEN** the payer seed is queried with no population, the dimension `orders.order_id` and the metric `sum(orders.amount, partition_by=[customers.orders.payer_id])`
- **THEN** the query is refused because the partition key is not determined by the query's dimensions, the refusal the same query gives on `twin`, and never the circular error

#### Scenario: The population and an aggregation's home each read a filter over the route
- **WHEN** the payer seed is queried with no population, the dimension `orders.payer_id`, the metric `sum(customers.orders.amount)` and the filter `customers.orders.amount > 10`
- **THEN** the rows are `(1, 50)`, `(2, 170)` and `(4, NULL)`: the population keeps order `13`, whose customer has an order over `10`, and the aggregation's home reads the filter on its own row, which order `13` fails

#### Scenario: Every spelling an ambiguous anchor suggests runs
- **WHEN** `orders` joins `customers` by two many-to-one relationships `customer` and `payer`, and a query with `population: "orders"` selects `customers.payer.order_id`
- **THEN** it is refused as ambiguous naming the spellings `orders.customer.payer.order_id` and `orders.payer.payer.order_id`, and each of those spellings runs

#### Scenario: A row count over the route counts the terminal dataset's rows
- **WHEN** the payer seed is queried with `population: "orders"`, the dimension `orders.order_id` and the metric `count(orders.customers.orders.*)`
- **THEN** the query runs and each order's count is `1`, its own row

#### Scenario: A saved metric reached over the route is the terminal dataset's metric
- **WHEN** `orders` declares the saved metric `revenue` as `sum(amount)` and the payer seed is queried with `population: "orders"`, the dimension `orders.order_id` and the metric `customers.orders.revenue`
- **THEN** the query runs with the rows `orders.revenue` gives, while the formula of a saved metric that revisits a dataset within its own definition stays refused

#### Scenario: A definition that revisits stays refused
- **WHEN** `customers` stores a field whose `expression` is `orders.customers.customer_id`
- **THEN** the save is refused with the circular-definition error, and a query reading such a field stored without the check is refused before any SQL executes

### Requirement: A route straight back over one relationship is announced

When a query reference is read as a field — in a dimension, a filter, an order key or a partition key — and its full
path (the reading dataset's route to the anchor, then the written route) crosses a relationship and immediately
crosses the same relationship back, the response SHALL carry one informational structured warning per reference per
query, of kind `returning_reference`, naming the reference as written, the two datasets, and the spelling that reads
the row the path started from: the reference without that pair of hops, anchored at the dataset it returned to. The
notice is permanent — it is not a `FutureWarning` and carries no removal version. A path that returns to a dataset
over a different relationship SHALL carry no notice, and neither SHALL an aggregation's source.

#### Scenario: A route back through the anchor is announced
- **WHEN** the payer seed of "A written route is taken as written" is queried with `population: "orders"` and the dimension `customers.orders.payer_id`
- **THEN** the response carries one `returning_reference` notice whose reference is `customers.orders.payer_id` and whose spelling is `orders.payer_id`, saying the reference goes from `orders` to `customers` and back over the same relationship

#### Scenario: The route spelled in full is announced alike
- **WHEN** the same query spells the dimension `orders.customers.orders.payer_id`
- **THEN** the response carries the notice with the reference `orders.customers.orders.payer_id` and the spelling `orders.payer_id`

#### Scenario: A pair inside a longer route keeps the rest of the route
- **WHEN** `orders → customers → regions` are many-to-one and a query with `population: "orders"` selects `orders.customers.regions.customers.name`
- **THEN** the notice's spelling is `orders.customers.name`

#### Scenario: A to-many hop and back is announced
- **WHEN** the payer seed is queried with `population: "customers"` and the dimensions `customers.customer_id` and `customers.orders.customers.customer_id`
- **THEN** the query runs and the notice's spelling is `customers.customer_id`

#### Scenario: A filter is announced once
- **WHEN** the payer seed is queried with `population: "orders"`, the dimension `orders.order_id` and the filter `customers.orders.payer_id = 1`, the same reference also given as an order key
- **THEN** the response carries exactly one `returning_reference` notice for `customers.orders.payer_id`

#### Scenario: A return over another relationship is silent
- **WHEN** a query with `population: "orders"` selects `orders.customer.last_order.amount`, `customer` and `last_order` being different relationships
- **THEN** no `returning_reference` notice is emitted

#### Scenario: An aggregation's source is silent
- **WHEN** the payer seed is queried with `population: "orders"`, the dimension `orders.order_id` and the metric `sum(customers.orders.amount)`
- **THEN** no `returning_reference` notice is emitted

#### Scenario: A reference that does not return is silent
- **WHEN** the payer seed is queried with `population: "orders"` and the dimension `customers.customer_id`
- **THEN** no `returning_reference` notice is emitted

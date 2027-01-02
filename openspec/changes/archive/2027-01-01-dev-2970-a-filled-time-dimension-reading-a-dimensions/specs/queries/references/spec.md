## MODIFIED Requirements

### Requirement: Result keys never depend on the population

A result key SHALL NOT contain the population unless the reference itself starts with it. An unaliased reference SHALL be keyed by its anchor as written, its route spelled canonically, and its leaf (a field or metric name, an aggregate's derived name such as `amount_sum`, or `_count` for `*`). An entry with an alias SHALL be keyed by the bare alias. An unaliased expression (an arithmetic composite, a transform or a computed dimension) SHALL be keyed by the longest common anchored prefix of its references followed by its sanitized text relative to that prefix (`queries/measure-naming`), and by its sanitized full text when its references share no anchor. Two entries whose anchors differ SHALL be two columns, even when they read the same column; two spellings of one route from the same anchor SHALL be one value (`models/join-traversal` › Paths resolve to one canonical spelling). An unaliased time dimension whose field is a name another entry of the query declares — a dimension's or a time dimension's, through any chain of such names — SHALL be keyed as the same time dimension with that entry's definition written in place of the name, and SHALL be one time dimension with that written-out time dimension; a time dimension `fill(k)` whose `k` is such a name SHALL be keyed and filled as `fill` of the written-out `k`. Response columns, response metadata (including `attributes`), cached results and later stages SHALL all use these keys.

#### Scenario: The same query keys alike under every population
- **WHEN** a query measuring `sum(orders.amount)` and `orders.total_revenue`, grouped by `customers.region`, runs once with `population: "customers"` and once with `population: "orders"`
- **THEN** both responses key the columns `customers.region`, `orders.amount_sum` and `orders.total_revenue`

#### Scenario: A row count keys by its anchor
- **WHEN** a query with `population: "customers"` measures `count(orders.*)` and `count(customers.*)`
- **THEN** the keys are `orders._count` and `customers._count`

#### Scenario: An alias keys as itself
- **WHEN** a query with `population: "customers"` measures `{"metric": "sum(orders.amount)", "alias": "revenue"}`
- **THEN** the key is `revenue`, and `attributes.metrics` names `revenue`

#### Scenario: Expression keys carry their common anchor
- **WHEN** a query measures `sum(orders.amount) / count(orders.*)` and `sum(orders.amount) / count(customers.*)`, unaliased
- **THEN** the first key is `orders.` followed by the sanitized text of `sum(amount) / count(*)`, and the second key is the sanitized text of the whole expression with no prefix

#### Scenario: Different anchors are different columns
- **WHEN** a query with `population: "orders"` selects the dimensions `customers.region` and `orders.customers.region`
- **THEN** the response has the two columns `customers.region` and `orders.customers.region`, with equal values

#### Scenario: A role-playing route keys by its route
- **WHEN** `orders` has relationships named `buyer` and `seller` to `customers`, and a query selects `orders.buyer.region` and `orders.seller.region`
- **THEN** the keys are `orders.buyer.region` and `orders.seller.region`

#### Scenario: A time dimension reading a dimension's alias keys as the field it reads
- **WHEN** a query whose population is `orders` aliased `o` `inner`-joined to `customers` aliased `c` on `c.id = o.customer_id` has the dimension `o.created_at` aliased `status`, the time dimension `status` at month, and measures `sum(o.discount)` aliased `amount`
- **THEN** the response keys the columns `status`, `o.created_at` and `amount`, and returns the rows of the same query with the time dimension `o.created_at` at month

#### Scenario: A time dimension reading an expression dimension's alias keys as the expression
- **WHEN** the same joined population has the dimension `o.created_at + interval '1' day` aliased `d` and the time dimension `d` at month
- **THEN** the time dimension is keyed `o.date_add_created_at_1_day`, as the time dimension `o.created_at + interval '1' day` at month is

#### Scenario: One name read at two granularities keys by the field it reads
- **WHEN** the same joined population has the dimension `o.created_at` aliased `d` and the time dimensions `d` at month and `d` at year
- **THEN** they are keyed `o.created_at.month` and `o.created_at.year`

#### Scenario: A chain of names keys by the end of the chain
- **WHEN** the same joined population has the dimensions `o.created_at` aliased `d` and `d` aliased `d2`, and the time dimension `d2` at month
- **THEN** the time dimension is keyed `o.created_at`

#### Scenario: A time dimension reading a time dimension's alias keys as its bucket written out
- **WHEN** the same joined population has the time dimensions `o.created_at` at day aliased `dd` and `dd` at month
- **THEN** the second is keyed `o.created_at_day`, as the time dimension `date_trunc('day', o.created_at)` at month is

#### Scenario: A named population's time dimension reading an alias carries no population
- **WHEN** a query with `population: "orders"` has the dimension `created_at + interval '1' day` aliased `d` and the time dimension `d` at month; and another has the time dimensions `created_at` at day aliased `dd` and `dd` at month
- **THEN** the first time dimension is keyed `orders.date_add_created_at_1_day` and the second `orders.created_at_day`, never `orders.d` or `orders.dd`

#### Scenario: A time dimension reading an alias and its written-out twin are one column
- **WHEN** a query over the joined population has the dimension `o.created_at` aliased `d` and the time dimensions `d` at month and `o.created_at` at month; and a query with `population: "orders"` has the dimension `created_at` aliased `d` and the time dimensions `d` at month and `created_at` at month
- **THEN** each returns one time-dimension column, `o.created_at` and `orders.created_at` respectively, and the rows of the same query with the twin alone

#### Scenario: Later readers read a time dimension reading an alias by its written-out key
- **WHEN** stage `s` over the joined population has the dimension `o.created_at` aliased `status`, the time dimension `status` at month and the metric `sum(o.discount)` aliased `amount`, ordered by `o.created_at`; a final stage over `s` selects `s.created_at` and `s.amount`; and `s` is saved as a query-backed dataset and read the same way
- **THEN** the order key reads the time dimension's bucket, `attributes` names the time dimension `o.created_at`, and the final stage and the saved dataset read the month buckets as `created_at`

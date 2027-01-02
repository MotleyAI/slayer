## MODIFIED Requirements

### Requirement: The anchor is reached by its only to-one path

A query SHALL reach a reference's anchor from its **reading dataset** as follows: an aggregation's **source anchor** — the population when the aggregation's source is spelled from it, else the dataset the source is anchored at — for that aggregation's grain dimensions and for the filter conjuncts restricting its rows, the dimension anchor for the dimensions and filters it supplies or is restricted by, and the population for every other reference. When the anchor is the reading dataset, the path SHALL be empty. The aggregation's home SHALL reach each reference its source anchor reads by the source's own written path from the source anchor to the home, traversed back, followed by the source anchor's path to the reference. A reference whose path from the source anchor passes through the home SHALL read the home row; otherwise the longest common prefix of the two paths' relationships, compared position by position from the source anchor, each in its traversal orientation, SHALL cancel whole, whatever the cardinality of its relationships' reverse traversals, so the home reads the reference from the row on its own path, and that read SHALL NOT require that a row of the source anchor reaches the home row; a reference anchored at the home SHALL read the home row, and a home met across a product hop SHALL be its own source anchor. A home SHALL never route a query reference on its own, except that each home reaches the time spine over its own nearest axis (`queries/time-spine`). When exactly one path from the reading dataset to the anchor consists of Ossie steps (`queries/ossie-l3-binding` › The strict binding reads the model as an Ossie model), that path SHALL be taken, whatever other routes exist (**Ossie precedence**). Otherwise, when exactly one path from the reading dataset to the anchor has every hop provably to-one on its traversal orientation, that path SHALL be taken, whatever other routes exist. When no such path exists and exactly one simple route exists, that route SHALL be taken. When no path of Ossie steps is sole and two or more to-one paths exist, or none exists and two or more routes exist, the reference SHALL fail with a typed ambiguity error naming each executable explicit spelling; a direct relationship SHALL have no precedence over a longer path. Paths SHALL be counted up to path identity ("Paths that select the same rows are one path"), each taken by its shortest member. When the reading dataset is a source anchor other than the population, the error SHALL instead name the aggregation's source spelled from the population over each of its paths to that source anchor. Every spelling an ambiguity names SHALL bind from the query's population and execute. This rule SHALL run over the **declared** relationships: the datasets' own, the query's extension relationships, and any relationship a stage inherits that lies beside a declared one between the same two datasets. Only when they give no route SHALL inherited relationships be added: a single inherited relationship joining the reading dataset directly to the anchor SHALL then be taken, else the rule SHALL run over all relationships. When no route exists, the anchor SHALL be an unrelated dataset (`queries/unrelated-datasets`). Routes never cross the time spine. Binding, the planning of every aggregation rooted at its home, population inference, population recommendation, schema-drift attribution and the stored-query migration SHALL use this one rule, so they never disagree about which path a reference takes.

#### Scenario: One to-one path wins over fanning routes
- **WHEN** `orders → customers` and `orders → managers` are many-to-one, `managers → customers` is one-to-many, and a query with `population: "orders"` selects `customers.region`
- **THEN** it takes the direct to-one relationship and executes

#### Scenario: Two to-one paths are refused even with a direct relationship
- **WHEN** `orders → stores` and `stores → customers` are also many-to-one, and a query with `population: "orders"` selects `customers.region`
- **THEN** it fails with the ambiguity error naming `orders.customers.region` and `orders.stores.customers.region`

#### Scenario: The explicit route resolves the ambiguity
- **WHEN** the same query selects `orders.customers.region`
- **THEN** it takes the direct relationship and executes

#### Scenario: A unique fanning route is taken
- **WHEN** a query with `population: "customers"` measures `sum(orders.amount)` and the only route from `customers` to `orders` is the reversed `orders → customers` relationship
- **THEN** it takes that route and each customer's value is the sum of its own orders

#### Scenario: Several fanning routes are refused
- **WHEN** `customers` reaches `orders` both by the reversed `orders → customers` relationship and through `managers` with no to-one path, and a query with `population: "customers"` measures `sum(orders.amount)`
- **THEN** it fails with the ambiguity error naming each explicit spelling

#### Scenario: An inherited detour never makes a declared path ambiguous
- **WHEN** `orders` declares a relationship to `customers` and to `clients`, `clients` declares a to-one relationship to the query-backed dataset `cust_rev`, whose grain `customer_id` inherits a to-one relationship to `customers`, and a query with `population: "orders"` reads `customers.tier`
- **THEN** it reads `customers` over `orders → customers`; with `cust_rev → customers` declared instead, the reference is refused as ambiguous

#### Scenario: An inherited relationship beside a declared one stays parallel
- **WHEN** a stage over `per_customer` inherits the relationship `buyer` to `customers`, the reading query declares an extension relationship `payer` from `per_customer` to `customers` on the same keys, and it reads `customers.name`
- **THEN** it fails with the typed ambiguity error naming `per_customer.buyer.name` and `per_customer.payer.name`

#### Scenario: A single direct inherited relationship is taken first
- **WHEN** stage `s` is grouped by `customers.id`, inheriting relationships to `orders` and to `events`, and a query with `population: "s"` measures `sum(orders.amount)`
- **THEN** it reads `orders` over `s → orders`, not the detour `s → events → customers → orders`

#### Scenario: An unrelated anchor spelled like a relationship of the reader is read as the anchor
- **WHEN** stage `z` (population `orders`, which has a relationship `ship_region`) measures `max(ship_region.nc)` while a sibling stage named `ship_region` exists that no route from `orders` reaches
- **THEN** it reads the sibling across the product, never the relationship; reading `ship_region.name` fails as an unknown field of the sibling

#### Scenario: A directed cycle takes its to-one path
- **WHEN** `x → y`, `y → z` and `z → x` are many-to-one and a query with `population: "x"` groups by `x.v` and measures `sum(z.amount)` and `sum(x.z.amount)`
- **THEN** both sum the `z` rows referencing each `x`, the home `z` reaching `x` by its only to-one path `z → x`

#### Scenario: Inference and binding agree
- **WHEN** a query without a population has the dimensions `orders.status` and `customers.region` over the two-path schema above
- **THEN** inference and binding report the same ambiguity, and with `orders.customers.region` in place of `customers.region` both choose `orders`

#### Scenario: An aggregation reads its grain from its home
- **WHEN** `orders → customers → regions`, `regions → managers` and `orders → managers` are many-to-one, and a query groups by `regions.name` and measures `orders.total_revenue`, once without `population` and once with `population: "regions"`
- **THEN** both execute, each order reaching its region through `orders → customers → regions`, though `regions` reaches `orders` by two routes neither of which is to-one

#### Scenario: A filter restricting a home is routed from that home
- **WHEN** the same schema's query without `population` groups by `regions.name`, measures `orders.total_revenue` and filters `customers.segment = 'retail'`
- **THEN** each order is kept when its own customer, reached over `orders → customers`, is retail, though `regions` reaches `customers` by two routes neither of which is to-one

#### Scenario: A home reads its source's anchor back along the source's path
- **WHEN** `orders` relates to `customers` twice, by `billing_customer` and by `shipping_customer`, and a query with `population: "orders"` filters `orders.status = 'ok'` and measures `sum(orders.billing_customer.spend)`
- **THEN** it sums the spend of each customer billed for an ok order, though the home `customers` reaches `orders` by two routes neither of which is to-one

#### Scenario: Two spellings of one column are each routed from the home
- **WHEN** `orders → customers → regions → managers` and `orders → managers` are many-to-one, and a query with `population: "customers"` measures `sum(customers.orders.amount)` grouped by `customers.regions.managers.name` and `managers.name`, once in each order
- **THEN** both execute with the same rows, whichever dimension is written first: the source anchor `customers` reads `managers.name` over its only to-one path `customers → regions → managers`, and the home `orders` reaches both dimensions back over `orders → customers`, so each order counts under the manager of its customer's region

#### Scenario: A reversed to-one hop never makes Ossie's path ambiguous
- **WHEN** `a → b`, `c → a` and `c → b` are many-to-one, `c`'s primary key is `a_id` so `a` also reaches `c` to-one, and a query without `population` has dimensions `b.name` and `a.id`
- **THEN** `a` reads `b` over `a → b`, the only path of Ossie steps, and the query returns one row per `a` row with its `b.name`, under every conformance

#### Scenario: Two paths of Ossie steps stay ambiguous
- **WHEN** `a → b`, `a → c` and `c → b` are all many-to-one and a query with `population: "a"` selects `b.name`
- **THEN** it fails with the ambiguity error naming `a.b.name` and `a.c.b.name`

#### Scenario: Every spelling an ambiguity names executes
- **WHEN** `a → x`, `a → y`, `b → p → x` and `b → q → y` are many-to-one, and stage `sx` (population `x`, dimension `x.id`, metric `max(x.v)` aliased `mv`) inherits a relationship to `a` and to `p`, and a query with `population: "a"` measures `count_distinct(sx.mv || '-' || y.w)`
- **THEN** it fails with the ambiguity error naming the source spelled from `a` and from `b`, and each named spelling, written in place of the source, executes with the hand-computed value

#### Scenario: A stage is read by a hop from its one-to-one twin
- **WHEN** stage `pc` (population `orders`, dimension `orders.customer_id`, metric `sum(orders.amount)` aliased `revenue`) inherits a relationship to `customers`, and a query with `population: "customers"` grouped by `customers.region` measures `sum(case when customers.segment = 'retail' then customers.pc.revenue else 0 end)`
- **THEN** it returns the same rows as the same metric written with `pc.revenue`

#### Scenario: A joined dataset's aggregate reads the query's dimension through its source anchor
- **WHEN** the TPC-H-shaped schema (`lineitem → orders → customer`, `lineitem → part`, `lineitem → partsupp` on `(part_key, supp_key)`, `partsupp → part`, `partsupp → supplier`, `lineitem → supplier`, `supplier → nation`, `customer → nation`, every relationship many-to-one) is queried with `population: "lineitem"`, the dimension `customer.market_segment` and the metric `count_distinct(lineitem.part.brand)`
- **THEN** it returns the rows of the same query with the dimension `lineitem.orders.customer.market_segment`: the home `part` reaches `customer` back over `part ← lineitem` and then over `lineitem → orders → customer`

#### Scenario: A joined dataset's aggregate reads the query's filters through its source anchor
- **WHEN** the same query also filters `orders.order_date >= DATE '1997-01-01'` and `orders.order_date <= DATE '1997-12-31'`
- **THEN** it returns the rows of the same query with the dimension `lineitem.orders.customer.market_segment` and the filters on `lineitem.orders.order_date`

#### Scenario: A sum over a joined dataset reads through its source anchor
- **WHEN** the same schema is queried with `population: "lineitem"`, the dimension `customer.market_segment` and the metric `sum(lineitem.part.retail_price)`
- **THEN** it returns the rows of the same query with the dimension `lineitem.orders.customer.market_segment`

#### Scenario: A home on a sibling branch cancels the shared prefix
- **WHEN** the same schema is queried with `population: "orders"`, the dimension `orders.lineitem.supplier.name` and the metric `count_distinct(orders.lineitem.part.brand)`
- **THEN** the home `part` reaches `supplier` over `part ← lineitem → supplier`, the shared `orders → lineitem` cancelling, so each supplier counts the brands of the parts on its own order lines, never those on another line of the same order

#### Scenario: A source anchored away from the population names its source spelled from the population
- **WHEN** the same schema is queried with `population: "lineitem"`, the dimension `customer.market_segment` and the metric `count_distinct(part.brand)`
- **THEN** it fails with the ambiguity error, because the source anchor `part` reaches `customer` by more than one path; the error names the source spelled `lineitem.part.brand`, and the metric `count_distinct(lineitem.part.brand)` written in its place executes

#### Scenario: A shared prefix that fans backwards cancels
- **WHEN** `statuses → subscriptions`, `plans → subscriptions`, `charges → plans`, `charges → subscriptions` and `charges → statuses` are many-to-one, one customer-month has one status row, the plans `core` (value 60) and `addon` (value 40) and a `cancel` charge on each (−60, −40), and the dimension `<plans>.product` with the metrics `sum(<plans>.charges.amount) FILTER (WHERE <plans>.charges.kind = 'cancel')` and `sum(<plans>.value)` is queried three times: with `population: "statuses"` and `<plans>` written `statuses.subscriptions.plans`, with `population: "subscriptions"` and `subscriptions.plans`, and with `population: "plans"` and `plans`
- **THEN** all three return `addon` −40 / 40 and `core` −60 / 60, none carries the `associated` warning, and the first also executes under `to_many_handling: "error"`: the home `charges` reads the product over `charges → plans`, the shared `statuses → subscriptions → plans` cancelling though `subscriptions` reaches `statuses` to-many

#### Scenario: A filter through the cancelled prefix equals the grouped cell
- **WHEN** the same data also has a second customer with a `subscriptions` row, a `core` plan (value 7) and a `cancel` charge (−7) but no `statuses` row, and the query with `population: "statuses"` is run once grouped by `statuses.subscriptions.plans.product` and once without dimensions and filtered `statuses.subscriptions.plans.product = 'core'`
- **THEN** the `core` cell and the filtered row both hold −67 / 67, as the same two queries with `population: "subscriptions"` do: the charge and the plan no status row reaches are read by their own plan's product

#### Scenario: A filter on a joined dataset's field reads the row on the home's own path
- **WHEN** `orders` relates to `customers` by `billing_customer` and `customers → regions` is many-to-one, Alice (gold, North, population 100) and Bob (silver, North) are billed for orders, Cara (gold, South, population 200) is billed for none, and a query with `population: "orders"` measures `sum(orders.billing_customer.regions.pop)` filtered `orders.billing_customer.tier = 'gold'`
- **THEN** it returns 300: each region counts once when one of its customers is gold, read over `regions ← customers`, whether or not an order bills that customer

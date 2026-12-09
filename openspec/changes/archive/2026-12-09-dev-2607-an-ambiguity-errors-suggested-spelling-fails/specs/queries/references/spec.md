## MODIFIED Requirements

### Requirement: A query reference is anchored at its first segment

In every position of a query (dimensions, time dimensions, metrics and their aggregation arguments, `partition_by=` members, filters, order, `main_time_dimension`), a dotted reference's first segment SHALL name its **anchor**: a dataset of the reading dataset's datasource that is visible to the caller, a stage of the same query list (which precedes a same-named dataset), or the time spine. The remaining segments SHALL be an explicit route from the anchor, each hop spelled by an edge name or a target dataset name as `models/join-traversal` defines, ending at a field, a dataset metric, `*` or a list element. A hop that names a stage of the same query list, and that no relationship incident to the dataset it leaves spells, SHALL reach that stage over the stage's own relationship to that dataset, in every position and whatever else the query names; a relationship incident to the dataset the hop leaves that the hop spells SHALL take precedence over such a stage, a relationship the query declares to a stage keeping its precedence over a same-named dataset (`queries/multi-stage` › Stage names are query-local). A first segment SHALL be matched by the identifier-case rule of `queries/identifier-case` (exact spelling first, then a unique case-insensitive match; a quoted segment exactly, else by its Ossie normalized form). An edge name, a dataset of another datasource and a dataset hidden from the caller SHALL NOT be an anchor; such a first segment SHALL fail with a typed error naming it, which for an edge name suggests the spelling `<dataset>.<edge>.<rest>` for each dataset declaring or receiving that edge, and which never reveals a hidden dataset. A stored definition (a field's expression, a dataset filter, a saved metric, a custom aggregation's defaults) SHALL keep reading its references from its declaring dataset and SHALL NOT be anchored this way.

#### Scenario: An Ossie query runs with Ossie's reference meaning
- **WHEN** the query `{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}` runs
- **THEN** the EAST row carries 350 and the WEST row 300, under the keys `customers.region` and `orders.total_revenue`

#### Scenario: The population's own name anchors its own fields
- **WHEN** a query with `population: "orders"` selects `orders.status` and `count(orders.*)`
- **THEN** both read `orders`' own rows with no join

#### Scenario: A stage precedes a same-named dataset
- **WHEN** a query list has a stage named `customers` over `orders` projecting `orders.status`, and a later stage with `population: "customers"` selects `customers.status`
- **THEN** the reference reads the stage's column, not the stored `customers` dataset

#### Scenario: An edge name is not an anchor
- **WHEN** `orders` declares a relationship named `buyer` to `customers`, and a query without a population selects `buyer.region`
- **THEN** it fails with a typed error naming `buyer` and suggesting `orders.buyer.region`

#### Scenario: A dataset of another datasource is not an anchor
- **WHEN** a dataset `events` exists only in another datasource and a query with `population: "customers"` measures `count(events.*)`
- **THEN** it fails with the unknown-dataset error, never as an unrelated product

#### Scenario: A hidden dataset is reported as unknown
- **WHEN** the caller's access context hides `returns` and a query selects `returns.amount`
- **THEN** it fails exactly as for a dataset that does not exist

#### Scenario: First segments follow the identifier-case rule
- **WHEN** a query selects `Customers.region` unquoted, and another selects `"Customers".region` quoted, with only `customers` stored
- **THEN** the first reads `customers.region` and the second fails as an unknown dataset

#### Scenario: Stored definitions stay dataset-local
- **WHEN** `customers` has a field `region_label` with expression `upper(region)`, a dataset filter `region <> 'TEST'`, and a saved metric `aov = sum(orders.amount) / count(*)`, and a query with `population: "orders"` selects `customers.region_label` and `customers.aov`
- **THEN** `region` and `count(*)` inside the definitions read `customers`' own field and rows, and `orders.amount` crosses `customers`' own relationship, exactly as before this change

#### Scenario: A hop reaches a sibling stage in every position
- **WHEN** `a → x`, `a → y`, `b → p → x` and `b → q → y` are many-to-one, and stage `sx` (population `x`, dimension `x.id`, metric `max(x.v)` aliased `mv`) inherits a relationship to `a` and to `p`, and a query with `population: "a"` reads `a.sx.mv` as a metric argument, as a dimension and in a filter, each once alone and once beside the metric `max(sx.mv)`
- **THEN** each executes with the hand-computed values under the key `a.sx.mv`, the same with and without the other metric

#### Scenario: A hop naming a stage follows the identifier-case rule
- **WHEN** the same query measures `max(a.SX.mv)` unquoted
- **THEN** it reads the stage `sx`

#### Scenario: A reverse-walked relationship precedes a same-named stage
- **WHEN** `a → x` is many-to-one, a sibling stage is named `a` and inherits a relationship to `x`, and a query with `population: "x"` measures `count(x.a.id)`, once alone and once beside a metric anchored at the stage `a`
- **THEN** both count the rows of the dataset `a`

### Requirement: The anchor is reached by its only to-one path

A query SHALL reach a reference's anchor from its **reading dataset** as follows: an aggregation's home for that aggregation's grain dimensions and for the filter conjuncts restricting its rows, the dimension anchor for the dimensions and filters it supplies or is restricted by, and the population for every other reference. When the anchor is the reading dataset, the path SHALL be empty. When the reading dataset is an aggregation's home and the reference is anchored where that aggregation's source is anchored, the path SHALL be the source's own written path from that anchor to the home, traversed back. When exactly one path from the reading dataset to the anchor consists of Ossie steps (`queries/ossie-l3-binding` › The strict binding reads the model as an Ossie model), that path SHALL be taken, whatever other routes exist (**Ossie precedence**). Otherwise, when exactly one path from the reading dataset to the anchor has every hop provably to-one on its traversal orientation, that path SHALL be taken, whatever other routes exist. When no such path exists and exactly one simple route exists, that route SHALL be taken. When no path of Ossie steps is sole and two or more to-one paths exist, or none exists and two or more routes exist, the reference SHALL fail with a typed ambiguity error naming each executable explicit spelling; a direct relationship SHALL have no precedence over a longer path. This rule SHALL run over the **declared** relationships: the datasets' own, the query's extension relationships, and any relationship a stage inherits that lies beside a declared one between the same two datasets. Only when they give no route SHALL inherited relationships be added: a single inherited relationship joining the reading dataset directly to the anchor SHALL then be taken, else the rule SHALL run over all relationships. When no route exists, the anchor SHALL be an unrelated dataset (`queries/unrelated-datasets`). Routes never cross the time spine. Binding, the planning of every aggregation rooted at its home, population inference, population recommendation, schema-drift attribution and the stored-query migration SHALL use this one rule, so they never disagree about which path a reference takes.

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
- **THEN** both fail with the same ambiguity error naming the two spellings of `managers` from `orders`, the home: `managers.name` is anchored at `managers`, which `orders` reaches by two to-one paths, whichever dimension is written first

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

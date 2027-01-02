# queries/references Specification

## Purpose
How a query reference names what it reads: anchored at a dataset by its first segment and routed to it from the population, a bare name meaning a metric, result keys that never depend on the population, and how pre-2.0 root-relative spellings convert until 3.0.

Scenario seed data, unless a scenario says otherwise (Ossie Layer 3 Appendix B): `customers(customer_id, region)` C1 EAST, C2 EAST, C3 WEST, C4 NORTH; `orders(order_id, customer_id, amount, status)` O1 C1 100 completed, O2 C1 200 open, O3 C2 50 completed, O4 C3 300 open, joined many-to-one to `customers` by an unnamed relationship; `returns(return_id, customer_id, amount)` R1 C1 25, R2 C4 10, joined many-to-one to `customers`; the metric `orders.total_revenue = sum(amount)`; all in one datasource.

## Requirements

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

### Requirement: A bare name is a metric

A bare name in a query SHALL resolve, in order, to a name an entry of the same query declares, then to a model-scoped metric of the query's datasource (`queries/model-scoped-metrics`), and otherwise to the legacy conversion when the query names a population (see "Pre-2.0 root-relative spellings convert when a population is named"). Every entry SHALL declare its explicit name — a metric's or a dimension's alias, a time dimension's alias, or an unaliased computed entry's derived name (its derived result key read from the root, `queries/measure-naming`) — and, when its result key (see "Result keys never depend on the population") is derived rather than spelled as the reference it reads, that result key; a result key spelled as a reference (a plain dimension, a saved-metric reference, an unaliased time dimension over a field) SHALL read that reference, except as an order key: an order key spelling an entry's result key, or that key's flattened column name, SHALL read the entry's column, a time dimension's bucket included. A declared name SHALL be readable alike in every position of the query that declares it — metric, dimension and time-dimension entries (inside aggregations, transforms and their arguments included), `main_time_dimension`, filters, order keys and `partition_by=` — except inside the entry that declares it, and SHALL read that entry's projected value, its declared `datatype` included; a time dimension's name SHALL read its bucket. An entry SHALL be able to read a name a later entry declares; entries whose names read one another in a cycle SHALL fail before execution with `MetricCycleError` naming the chain. A dotted name SHALL read a field or dataset-metric reference before a derived result key of the same spelling. An alias that two entries declare SHALL fail before execution with `NameCollisionError` (`DuplicateMetricNameError` for two metrics), whether or not anything reads it; any other spelling that two entries with different values declare SHALL fail where it is read with `NameCollisionError` naming both entries, and entries that merge as identical declare one name. Each stage of a multi-stage query SHALL have its own declared names. Any other bare name SHALL fail with a typed "unknown metric" error that names it and suggests each qualified field and metric of that name in the reading dataset's datasource.

#### Scenario: An alias is referenced bare
- **WHEN** a query measures `{"metric": "orders.total_revenue", "alias": "revenue"}`, filters `revenue > 100` and orders by `revenue`
- **THEN** both resolve to that entry

#### Scenario: An unknown bare name suggests qualified names
- **WHEN** a query without a population measures `max(amount)`
- **THEN** it fails with the unknown-metric error naming `amount` and suggesting `orders.amount` and `returns.amount`

#### Scenario: A metric reads sibling metric aliases
- **WHEN** a query measures `sum(orders.quantity)` aliased `qty`, `count(orders.*)` aliased `n` and `qty / n` aliased `qty_per_order`
- **THEN** `qty_per_order` equals `sum(orders.quantity) / count(orders.*)` written out, in every row

#### Scenario: A transform reads a metric alias
- **WHEN** a query with the time dimension `orders.ordered_at` at month measures `orders.total_revenue` aliased `rev` and `change_pct(rev)` aliased `growth`
- **THEN** `growth` equals `change_pct(orders.total_revenue)` written out, in every row

#### Scenario: A forward reference resolves
- **WHEN** a query measures `qty / n` aliased `qty_per_order` before `sum(orders.quantity)` aliased `qty` and `count(orders.*)` aliased `n`
- **THEN** it returns the same values as the query declaring `qty` and `n` first, with the columns in declaration order

#### Scenario: Names reading each other in a cycle are refused
- **WHEN** a query measures `b + 1` aliased `a` and `a * 2` aliased `b`
- **THEN** it fails with `MetricCycleError` naming the chain `a → b → a`

#### Scenario: An entry never reads its own name
- **WHEN** `orders` has the metric `total_revenue` and a query with `population: "orders"` measures `{"metric": "total_revenue", "alias": "total_revenue"}`
- **THEN** it runs as `orders.total_revenue` aliased `total_revenue`, exactly as before this change

#### Scenario: A filter and an order key read a time dimension's name
- **WHEN** a query measuring `count(orders.*)` has the time dimension `orders.ordered_at` at year aliased `order_year`, filters `order_year >= DATE '2024-01-01'` and orders by `order_year`
- **THEN** it returns the rows of the same query with the dimension `date_trunc('year', orders.ordered_at)` aliased `order_year` in place of the time dimension

#### Scenario: An unaliased time dimension's key reads its field
- **WHEN** a query measuring `count(orders.*)` has the time dimension `orders.ordered_at` at month and filters `orders.ordered_at >= DATE '2024-01-15'`
- **THEN** the filter compares each order's own `ordered_at`, so the January 2024 row counts only the orders from the 15th on

#### Scenario: A metric reads a dimension's and a time dimension's name
- **WHEN** a query has the dimension `orders.status` aliased `st` and the time dimension `orders.ordered_at` at month aliased `m`, and measures `count_distinct(st)` and `max(m)`
- **THEN** they equal `count_distinct(orders.status)` and `max(date_trunc('month', orders.ordered_at))` written out

#### Scenario: A computed dimension reads another dimension's name
- **WHEN** a query has the dimensions `upper(orders.status)` aliased `us` and `us || '-x'` aliased `us_x`
- **THEN** `us_x` equals `upper(orders.status) || '-x'` written out

#### Scenario: A computed dimension reading a metric name keeps the grain rule
- **WHEN** a query measures `sum(orders.amount)` aliased `tot` and has the dimension `tot * 2` aliased `d`
- **THEN** it fails with the same typed error as the dimension `sum(orders.amount) * 2`, which must declare `partition_by=`

#### Scenario: A derived result key is a name
- **WHEN** a query measures `sum(orders.amount)` unaliased and `orders.amount_sum * 2` aliased `twice`
- **THEN** `twice` is twice `orders.amount_sum` in every row

#### Scenario: A field reads before a derived key of the same spelling
- **WHEN** `orders` has a field `amount_sum`, and a query measuring `sum(orders.amount)` unaliased filters `orders.amount_sum > 0`
- **THEN** the filter reads the field `orders.amount_sum`

#### Scenario: A name two entries share is refused where read
- **WHEN** a query has two time dimensions over the expression `coalesce(orders.shipped_at, orders.ordered_at)`, at month and at year, and filters on their shared automatic name
- **THEN** it fails with `NameCollisionError` naming both time dimensions

#### Scenario: An alias two entries declare is refused though unread
- **WHEN** a query measures `sum(orders.amount)` aliased `x` and `count(orders.*)` aliased `x`, and nothing reads `x`
- **THEN** it fails with `DuplicateMetricNameError`

#### Scenario: An order key on a time dimension's key sorts by its bucket
- **WHEN** a query measuring `count(orders.*)` has the time dimension `orders.ordered_at` at month and orders by `orders.ordered_at` descending
- **THEN** its rows are the months in descending order, sorted by the month bucket

### Requirement: A row count names its dataset

A row count SHALL be written `count(<anchor>.*)` or with an explicit route, `count(<anchor>.<route>.*)`. In a query that names no population, `count(*)` SHALL fail with a typed error saying that `count(*)` names no dataset and suggesting `count(<dataset>.*)` for the dataset inference would pick, or naming a population, whether or not the query has dimensions.

#### Scenario: A qualified count runs without a population
- **WHEN** the query `{"dimensions": ["customers.region"], "metrics": ["count(orders.*)"]}` runs
- **THEN** the EAST row counts 3 orders and the WEST row 1

#### Scenario: An unqualified count is refused without a population
- **WHEN** queries without a population measure `count(*)`, once with the dimension `customers.region` and once with no dimension
- **THEN** both fail with the typed error, the first suggesting `count(customers.*)`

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

### Requirement: A later stage reads a stage by its name and keeps its column names

A later stage SHALL reference an earlier stage's columns through the stage's name, as `<stage>.<column>`. A stage's column names SHALL be its result keys with its population's name — or, when its population is a joined relation, the alias a key starts with — removed from the front and the remaining dots flattened to `__`. An alias SHALL be matched as a reference matches it: an unquoted spelling regardless of case. Every reader of a stage's column names (a later stage, a SLayer SQL statement, the SQL catalog, a saved query-backed dataset) SHALL read these names. They SHALL equal the column names the same stage had before this change, except for an unaliased expression whose references share no anchor and a reference whose anchor was reached by a route longer than its written path. When two entries of a stage that is read by name flatten to one column name, the stage SHALL fail with `NameCollisionError` naming both entries and suggesting an alias.

#### Scenario: Stage columns keep their names
- **WHEN** stage `s1` with `population: "orders"` selects `orders.status`, `customers.region`, `{"metric": "sum(orders.amount)", "alias": "tot"}` and `count(orders.*)`, and the final stage over `s1` selects `s1.status`, `s1.customers__region`, `s1.tot` and `s1._count`
- **THEN** each reference reads the matching stage column, and the columns are named as before this change

#### Scenario: Two anchors flattening to one stage column are refused
- **WHEN** stage `s1` with `population: "orders"` selects `customers.region` and `orders.customers.region`, and a later stage reads `s1`
- **THEN** it fails with `NameCollisionError` naming both entries and suggesting an alias

#### Scenario: A joined stage's columns drop their alias
- **WHEN** stage `s` with the population `emp` aliased `e` `inner`-joined to `dept` aliased `d` on `e.deptno = d.deptno` selects `e.ename`, `d.dname`, `upper(d.dname)`, `sum(e.sal)` and the time dimension `e.hiredate` by `month`, and the final stage over `s` selects `s.ename`, `s.dname`, `s.upper_dname`, `s.sal_sum` and `s.hiredate`
- **THEN** each reference reads the matching stage column, and no column of `s` is named with `e__` or `d__`

#### Scenario: An alias spelled in another case
- **WHEN** stage `s` over `emp` aliased `E` `inner`-joined to `dept` aliased `d` selects `e.ename` and `D.dname`, and the final stage over `s` selects `s.ename` and `s.dname`
- **THEN** each reference reads the matching stage column

#### Scenario: Two aliases' same field are refused in a stage read by name
- **WHEN** stage `s` over `emp` aliased `e` `inner`-joined to `dept` aliased `d` selects `e.deptno` and `d.deptno`, and a later stage reads `s`
- **THEN** it fails with `NameCollisionError` naming `e.deptno` and `d.deptno` and suggesting an alias

#### Scenario: A saved query-backed dataset over a joined relation
- **WHEN** a query-backed dataset `joined_qb` is saved from the query with population `emp` aliased `e` `inner`-joined to `dept` aliased `d` on `e.deptno = d.deptno`, selecting `e.ename` and `d.dname`
- **THEN** it saves with the fields `ename` and `dname`, and `SELECT dname FROM joined_qb WHERE ename = 'KING'` returns `ACCOUNTING`

#### Scenario: A saved query-backed dataset whose final stage joins an earlier stage
- **WHEN** a query-backed dataset is saved from the stages `t` (over `dept`, selecting `dept.deptno` and `dept.dname`) and a final stage over `emp` aliased `e` `inner`-joined to `t` on `e.deptno = t.deptno`, selecting `e.ename` and `t.dname`
- **THEN** it saves with the fields `ename` and `dname`

### Requirement: Pre-2.0 root-relative spellings convert when a population is named

In fresh input to a query or stage that names its population P, the following SHALL convert to the qualified spelling before anything else reads them, in every position:
- a bare name SHALL read what it read before 2.0, in this order: inside a metric, dimension or time-dimension entry, or the main time dimension, P's field, then P's metric, then a name of the same query other than the entry's own; in a filter or order, P's field, then a name of the same query, then P's metric; a name read from P becomes `P.<name>`, and a declared name, or a name that is none of these, stays bare; when P is a stage or a query-backed dataset, its output columns are its fields; a double-quoted name SHALL match only its exact spelling;
- `count`, or `P.count`, for an entry `count(P.*)` when P has no field or metric `count`, SHALL be read as that entry and become its key `P._count`; when P has a metric `_count`, it SHALL instead fail with `NameCollisionError` naming the entry and that metric and suggesting an alias for the entry;
- `count(*)` becomes `count(P.*)`;
- a dotted reference whose first segment is not a dataset, a stage or the time spine (an edge of P, a list field of P) gets P prepended.

A dotted reference whose first segment names a dataset or a stage SHALL be read as qualified and SHALL NOT convert. Each distinct converted form SHALL emit exactly one `FutureWarning` and one structured `deprecated_input` warning per input document, naming the old spelling, its qualified twin and SLayer 3.0. A converted query SHALL behave, key its results, and be saved exactly as its qualified twin. A refinement and a cached result SHALL treat an entry and its converted twin as the same entry. A query that names no population SHALL NOT convert anything.

#### Scenario: Legacy bare names convert
- **WHEN** a query with `population: "orders"` selects the dimension `status` and measures `count(*)` and `sum(amount)`
- **THEN** it runs as the query selecting `orders.status` with `count(orders.*)` and `sum(orders.amount)`, with the same keys, and warns once for each of the three forms

#### Scenario: An edge-first path converts
- **WHEN** `orders` has a relationship named `buyer` to `customers` and a query with `population: "orders"` selects `buyer.region`
- **THEN** it runs as `orders.buyer.region`, with a `deprecated_input` warning

#### Scenario: A dataset-first path never converts
- **WHEN** a query with `population: "orders"` selects `customers.region`
- **THEN** it emits no deprecation warning and its key is `customers.region`

#### Scenario: A saved query stores the qualified twin
- **WHEN** a query with `population: "orders"` measuring `sum(amount)` is saved
- **THEN** the stored query measures `sum(orders.amount)`

#### Scenario: A refinement matches a converted entry
- **WHEN** a saved query with `population: "orders"` measuring `sum(orders.amount)` is refined by restating the metric `sum(amount)`
- **THEN** the restatement matches the saved entry: the response has one such column, with the same SQL and columns as the unrefined query, and one deprecation warning

#### Scenario: A metric reads the population metric a sibling alias shares
- **WHEN** `orders` has the metric `revenue` (`sum(amount)`) and a query with `population: "orders"` measures `count(*)` aliased `revenue` and `revenue * 10` aliased `r10`
- **THEN** it runs as `count(orders.*)` aliased `revenue` and `orders.revenue * 10` aliased `r10`, and `r10` is ten times the sum of `amount`

#### Scenario: A filter reads a population field before an alias of the same name
- **WHEN** a query with `population: "orders"` measures `sum(amount)` aliased `amount` and filters `amount > 15`
- **THEN** it runs as `sum(orders.amount)` aliased `amount` with the filter `orders.amount > 15`

#### Scenario: A filter reads an alias the population does not declare
- **WHEN** a query with `population: "orders"` has the dimension `status`, measures `count(*)` aliased `n` and filters `n > 1`
- **THEN** the filter stays `n > 1`, reading the metric, and the response has each `status` with more than one order

#### Scenario: A result-key short form converts
- **WHEN** a query with `population: "orders"` grouped by `orders.status` measures `sum(orders.amount)` and `count(orders.*)`, filters `amount_sum > 10` and orders by `count`
- **THEN** the filter reads the entry `sum(orders.amount)` by its derived name with no warning, and the order key runs as `orders._count` with one `deprecated_input` warning

#### Scenario: A qualified count short form converts
- **WHEN** a query with `population: "orders"` grouped by `orders.status` measures `count(orders.*)` and orders by `orders.count`
- **THEN** it runs as the order key `orders._count`, with one `deprecated_input` warning

#### Scenario: A short form spelling a population metric is refused
- **WHEN** `orders` has the metric `_count` and a query with `population: "orders"` measuring `count(orders.*)` orders by `count`
- **THEN** it fails with `NameCollisionError` naming `count(orders.*)` and `orders._count`

### Requirement: A reference whose meaning changed announces it

When a fresh query that names its population reads a dataset-first reference whose anchor is the target of a relationship incident to the population and spelled with that dataset's name, and the path taken is not that relationship, the response SHALL carry one informational structured warning per reference naming the reference, the path taken and the explicit spelling of the relationship's path. It SHALL NOT be a `FutureWarning`, and it is marked for removal in SLayer 3.0 as `compatibility/removal-tripwire` marks a notice.

When a fresh query that names its population has an aggregation whose home reads a query reference in its grain or its filters over a path that is not one path ("Paths that select the same rows are one path") with the path that home read it over before its source anchor read it — the home's own route to the reference's anchor, or, for a reference anchored at the source anchor, the source's path traversed back in full before the reference's route — the response SHALL carry one informational structured warning per aggregation and reference naming the reference, the path taken and the path taken before. It SHALL NOT be a `FutureWarning`, it is marked for removal in SLayer 3.0 as `compatibility/removal-tripwire` marks a notice, and a reference read several times while the query is planned is announced once.

#### Scenario: The directed cycle is announced
- **WHEN** `x → y`, `y → z` and `z → x` are many-to-one and a query with `population: "x"` filters `z.amount > 0`
- **THEN** the response carries the notice naming `z.amount`, the path `x → y → z` and the spelling `x.z.amount`

#### Scenario: An unchanged reference is silent
- **WHEN** a query with `population: "orders"` selects `customers.region` over the seed schema
- **THEN** no notice is emitted

#### Scenario: A home's former own route is announced
- **WHEN** the TPC-H-shaped schema is queried with `population: "orders"`, the dimension `nation.name` and the metric `count_distinct(orders.lineitem.supplier.supp_key)`
- **THEN** the home `supplier` reaches `nation` back over `supplier ← lineitem ← orders → customer → nation`, counting the suppliers on each nation's customers' orders, and the response carries the notice naming `nation.name`, that path and the path `supplier → nation` taken before

#### Scenario: A home's former full back-read is announced
- **WHEN** the same schema is queried with `population: "orders"`, the dimension `orders.lineitem.supplier.name` and the metric `count_distinct(orders.lineitem.part.brand)`
- **THEN** the response carries the notice naming `orders.lineitem.supplier.name`, the path `part ← lineitem → supplier` and the path `part ← lineitem ← orders → lineitem → supplier` taken before

#### Scenario: A home reading the same path is silent
- **WHEN** a query groups by `regions.name` and measures `orders.total_revenue` over `orders → customers → regions`
- **THEN** no notice is emitted

### Requirement: Paths that select the same rows are one path

Two join paths from one dataset to another SHALL be one path when their key equalities, substituted hop by hop from the starting dataset, select the same rows of the target: each hop's target is identified by its key fields, each bound to the value that pins it, a value being a field of the starting row or of an earlier hop's row that no key equality bound. A hop with no key equality — into a list child, across a product, to the time spine — SHALL be identified by itself and the rows it leaves from, so two paths through it are one path only when they reach the same rows before it and take the same hop. Every rule that counts paths — reaching an anchor, determination, an aggregation's source anchor, population inference and linkage, and the spellings an ambiguity names — SHALL count them up to path identity and take each path by its shortest member; when two members are equally short and no member is shorter, the path SHALL be ambiguous. Path identity SHALL NOT change a route a reference spells: a written route is taken as written, so a row its intermediate rows do not reach is not reached. The strict `ossie` binding (`queries/ossie-l3-binding`) SHALL keep raising `E_AMBIGUOUS_PATH` for two paths of Ossie steps, whether or not they are one path.

#### Scenario: Two paths to the same row are one path
- **WHEN** in the TPC-H-shaped schema `lineitem → part` joins on `part_key`, `lineitem → partsupp` on `(part_key, supp_key)` and `partsupp → part` on `part_key`, and a query with `population: "lineitem"` has the dimension `part.brand` and the metric `count(lineitem.*)`
- **THEN** it returns the rows of the same query with the dimension `lineitem.part.brand`

#### Scenario: The shortest member is taken
- **WHEN** one `lineitem` row has no `partsupp` row and the same query runs
- **THEN** that line counts under its part's brand, read over `lineitem → part`

#### Scenario: A written route keeps its intermediate
- **WHEN** the same query has the dimension `lineitem.partsupp.part.brand` instead
- **THEN** the line with no `partsupp` row counts under a NULL brand

#### Scenario: Paths relating rows differently stay ambiguous
- **WHEN** `store_sales → date_dim` joins on the sale date, `store_sales → store` and `store → date_dim` on the store's closing date, and a query with `population: "store_sales"` has the dimension `date_dim.year`
- **THEN** it fails with the ambiguity error naming `store_sales.date_dim.year` and `store_sales.store.date_dim.year`

#### Scenario: Two equally short identical paths stay ambiguous
- **WHEN** `orders` declares two named many-to-one relationships to `customers` on the same keys, and a query with `population: "orders"` selects `customers.region`
- **THEN** it fails with the ambiguity error naming both spellings

#### Scenario: Determination counts paths up to path identity
- **WHEN** the TPC-H-shaped schema is queried with `population: "lineitem"` and the metric `sum(lineitem.quantity * part.retail_price)`
- **THEN** the source is read from `lineitem`, the closest dataset determining both its anchors, and the query returns the hand-computed total

#### Scenario: The strict Ossie binding still refuses two paths
- **WHEN** a query with the dimension `part.brand` and a `lineitem` dataset metric counting its rows runs with `conformance: "ossie"`
- **THEN** it fails with `E_AMBIGUOUS_PATH`

### Requirement: A result key spells each name as a reference does
In a result key, the anchor, each route segment and the leaf SHALL each be spelled as a reference segment: the declared name as written when it is a regular identifier, else double-quoted with a double quote inside it written twice. The dots of a key SHALL separate segments only. The key of an unaliased reference SHALL therefore be that reference in the model's spelling, whatever case or quoting the query used. The key of an entry with an alias SHALL be the alias name without quotes. Two entries SHALL collide (`NameCollisionError`) only when their keys are equal as strings or equal after Ossie's identifier normalization; names that differ only in characters a regular identifier cannot hold SHALL NOT collide. Keys whose names are all regular identifiers SHALL equal their keys before this change. This requirement SHALL NOT change the column names of a SLayer SQL statement (`lang/result-names`) or the `name` and `sql_name` of the strict `ossie` binding (`queries/ossie-l3-binding`).

#### Scenario: A non-regular field keys quoted
- **WHEN** a query selects the dimension `customers."Full Name"` and, in another query, `CUSTOMERS."Full Name"`
- **THEN** both responses key the column `customers."Full Name"`

#### Scenario: Names differing in a space and an underscore are two columns
- **WHEN** dataset `My Orders` declares the fields `Order Total` and `Order_Total` and a query selects both as dimensions
- **THEN** the keys are `"My Orders"."Order Total"` and `"My Orders".Order_Total`, and no error is raised

#### Scenario: A dotted name keys unambiguously
- **WHEN** a query selects the field `amount.usd` of `orders` and the field `usd` reached through the relationship `amount`
- **THEN** the keys are `orders."amount.usd"` and `orders.amount.usd`

#### Scenario: A leading digit and a quote in a name
- **WHEN** a query selects the fields `1st` and `say "hi"` of `orders`
- **THEN** the keys are `orders."1st"` and `orders."say ""hi"""`

#### Scenario: Regular keys are unchanged
- **WHEN** a query measures `sum(orders.amount)` and `orders.total_revenue`, grouped by `customers.region`
- **THEN** the keys are `customers.region`, `orders.amount_sum` and `orders.total_revenue`

#### Scenario: Keys equal after normalization collide
- **WHEN** a query aliases one metric `total` and another `"TOTAL"`
- **THEN** it fails with `NameCollisionError` naming both

#### Scenario: SLayer SQL and strict names are unchanged
- **WHEN** `SELECT "Full Name" FROM shop.customers` runs, and the strict `ossie` query `{"dimensions": ["customers.\"Full Name\""]}` runs
- **THEN** the SQL column is named `Full Name`, and the strict column has `name` `customers."Full Name"` and `sql_name` `Full Name`

### Requirement: A query alias is any name
The `alias` of a metric, a dimension or a time dimension in a JSON query SHALL be read as identifier text when it is a regular identifier or one double-quoted identifier (a double quote inside it written twice), and otherwise as the exact name, whatever characters it holds. An alias read from quoted text or as an exact name SHALL match as a quoted identifier matches; a regular one SHALL match regardless of case. A filter, an order item or another metric SHALL reference a non-regular alias double-quoted. An empty alias SHALL be refused with a typed error. Under the strict `ossie` binding an alias that is not identifier text SHALL keep being refused.

#### Scenario: A bare non-regular alias is the name
- **WHEN** a query measures `{"metric": "sum(orders.amount)", "alias": "Grand Total"}`, filters `"Grand Total" > 100` and orders by `"Grand Total"`
- **THEN** the key is `Grand Total`, and the filter and the order read that entry

#### Scenario: Quoted alias text names the same alias
- **WHEN** a query measures `{"metric": "sum(orders.amount)", "alias": "\"Grand Total\""}`
- **THEN** the key is `Grand Total`

#### Scenario: An alias with a quote inside
- **WHEN** a query measures `{"metric": "count(orders.*)", "alias": "say \"hi\""}` and orders by `"say ""hi"""`
- **THEN** the key is `say "hi"`, and the order reads that entry

#### Scenario: Dimension and time-dimension aliases
- **WHEN** a query selects `{"field": "customers.region", "alias": "Sales Area"}` and the time dimension `orders.created_at` by `month` aliased `1st of month`
- **THEN** the keys are `Sales Area` and `1st of month`

#### Scenario: Strict binding refuses a non-identifier alias
- **WHEN** the strict `ossie` query `{"metrics": [{"metric": "orders.total_revenue", "alias": "Grand Total"}]}` runs
- **THEN** it fails with `E_INVALID_QUERY`

### Requirement: Stage columns keep names as written
A stage's column name SHALL be derived from its result key (› A later stage reads a stage by its name and keeps its column names) with each name unquoted and kept as written: the anchor removed, each remaining segment joined to the next by `__`. A dot inside a name SHALL stay a dot. A later stage, a SLayer SQL statement, the SQL catalog and a saved query-backed dataset SHALL read the column by that name, double-quoted when it is not a regular identifier. Two entries whose column names are equal SHALL fail with `NameCollisionError` as before.

#### Scenario: A later stage reads a non-regular column
- **WHEN** stage `s1` over `My Orders` selects `"My Orders"."Order Total"`, `"My Orders"."order customer"."Full Name"` and `"My Orders"."x.y"`, and the final stage selects `s1."Order Total"`, `s1."order customer__Full Name"` and `s1."x.y"`
- **THEN** each reference reads the matching stage column

#### Scenario: A query-backed dataset keeps the names
- **WHEN** a query-backed dataset is saved from a query selecting `customers."Full Name"` and `{"metric": "count(customers.*)", "alias": "How Many"}`
- **THEN** it saves with the fields `Full Name` and `How Many`

#### Scenario: A flattened path meeting a name is refused
- **WHEN** stage `s1` over `orders` selects `orders.customers.region` and a field of `orders` named `customers__region`, and a later stage reads `s1`
- **THEN** it fails with `NameCollisionError` naming both entries

### Requirement: Keys emitted before quoted names resolve as deprecated spellings
A reference written in a result key or stage column name that SLayer emitted for a non-regular name before this change (each character a regular identifier cannot hold replaced by `_`, a leading digit guarded with `e_`) SHALL keep resolving until SLayer 3.0, exactly as `queries/measure-naming` › Old derived names resolve as deprecated spellings specifies: stored content is read with the reference rewritten to the current name without warnings; in fresh input a reference resolves by its current meaning first, and only one that resolves to nothing and equals an entry's old name resolves to that entry, with one `FutureWarning` and one structured response warning naming the current name and SLayer 3.0. SLayer SHALL never emit an old name.

#### Scenario: A later stage reads an old column name
- **WHEN** fresh input has stage `s1` selecting `customers."Full Name"` and a later stage reads `s1.Full_Name`
- **THEN** the reference reads the column `Full Name`, and the response warns naming `"Full Name"` and SLayer 3.0

#### Scenario: A current name wins over an old one
- **WHEN** stage `s1` selects the fields `Full Name` and `Full_Name` of `customers`, and a later stage reads `s1.Full_Name`
- **THEN** it reads the field `Full_Name`, with no warning

#### Scenario: A stored query is migrated silently
- **WHEN** a saved query stored before this change orders by `e_1st`, the old key of the field `1st`
- **THEN** it loads and runs without warnings, ordering by that field

### Requirement: An alias may equal another entry's field name
A query SHALL run when the alias of one dimension or time-dimension entry equals the field name of another
dimension or time-dimension entry, and when two such entries spell one value in two ways, whatever its metrics,
filters and order. It SHALL return the rows it returns when the alias is replaced by a name no entry shares, with
only that result key renamed, and each of the two entries SHALL keep its own column and values. Its result keys
SHALL be the ones the same entries have in a query without transforms. A name SLayer makes up to tell two columns
of an intermediate relation apart SHALL NOT appear in a result key or in a stage's column names. This requirement
SHALL NOT admit two entries that declare the same alias, nor a stage read by name whose entries flatten to one
column name (see "A later stage reads a stage by its name and keeps its column names"): both stay refused with
`NameCollisionError`.
The scenarios read datasets `orders` (fields `status`, `amount`, `created_at`) and `customers` (fields `region`,
`tier`), joined by the relationship `orders_to_customers` from `orders` to `customers`.

#### Scenario: An alias equal to a field name, under a transform and a second dataset's aggregate
- **WHEN** a query has dimensions `orders.status` and `customers.region` aliased `status`, a time dimension `orders.created_at` by day, and metrics `cumsum(sum(orders.amount))` and `max(customers.tier)`, on DuckDB and on SQLite
- **THEN** it runs, its first two result keys are `orders.status` and `status`, the `status` column holds regions, and its rows equal those of the same query with the alias `r`, the key `r` read as `status`

#### Scenario: An alias equal to a field name, under a shifted metric
- **WHEN** a query has dimensions `orders.status` and `customers.region` aliased `status`, a time dimension `orders.created_at` by month, and the metric `time_shift(sum(orders.amount), -1)`
- **THEN** it runs and its rows equal those of the same query with the alias `r`, the key `r` read as `status`

#### Scenario: A time dimension's alias and a dimension's field name
- **WHEN** a query has the dimension `orders.status`, a time dimension `orders.created_at` by month aliased `status`, and the metric `time_shift(sum(orders.amount), -1)`; and again when a query has the dimension `customers.region` aliased `created_at`, a time dimension `orders.created_at` by month, and the same metric
- **THEN** each runs and its rows equal those of the same query with the alias `r`, the key `r` read as the alias it replaced

#### Scenario: One value spelled twice
- **WHEN** a query has dimensions `customers.tier` and `orders.orders_to_customers.tier`, a time dimension `orders.created_at` by month, and the metric `time_shift(sum(orders.amount), -1)`
- **THEN** it runs, its result keys start with `customers.tier` and `orders.orders_to_customers.tier`, both columns hold the same value in every row, and its other columns equal those of the same query with the dimension `customers.tier` alone

#### Scenario: The same query as a SLayer SQL statement
- **WHEN** `SELECT orders.status, customers.region AS status, date_trunc('day', orders.created_at), cumsum(sum(orders.amount)), max(customers.tier) GROUP BY 1, 2, 3` runs
- **THEN** it runs, its first two columns are `status` and `status_1`, and the query it converts to generates the SQL of the first scenario's query

#### Scenario: A named stage with the two entries stays refused
- **WHEN** the first scenario's query is given the name `s` and read by a later stage `count(s.*)`
- **THEN** it fails with `NameCollisionError` naming `orders.status` and `status` and suggesting an alias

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

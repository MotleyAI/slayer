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

### Requirement: A bare name is a metric

A bare name in a query SHALL resolve, in order, to a name an entry of the same query declares, then to a model-scoped metric of the query's datasource (`queries/model-scoped-metrics`), and otherwise to the legacy conversion when the query names a population (see "Pre-2.0 root-relative spellings convert when a population is named"). Every entry SHALL declare its explicit name — a metric's or a dimension's alias, a computed dimension's name (its automatic name when unaliased), a time dimension's alias or expression name — and, when its result key (see "Result keys never depend on the population") is derived rather than spelled as the reference it reads, that result key; a result key spelled as a reference (a plain dimension, a saved-metric reference, an unaliased time dimension over a field) SHALL read that reference, except as an order key: an order key spelling an entry's result key, or that key's flattened column name, SHALL read the entry's column, a time dimension's bucket included. A declared name SHALL be readable alike in every position of the query that declares it — metric, dimension and time-dimension entries (inside aggregations, transforms and their arguments included), `main_time_dimension`, filters, order keys and `partition_by=` — except inside the entry that declares it, and SHALL read that entry's projected value, its declared `datatype` included; a time dimension's name SHALL read its bucket. An entry SHALL be able to read a name a later entry declares; entries whose names read one another in a cycle SHALL fail before execution with `MetricCycleError` naming the chain. A dotted name SHALL read a field or dataset-metric reference before a derived result key of the same spelling. An alias that two entries declare SHALL fail before execution with `NameCollisionError` (`DuplicateMetricNameError` for two metrics), whether or not anything reads it; any other spelling that two entries with different values declare SHALL fail where it is read with `NameCollisionError` naming both entries, and entries that merge as identical declare one name. Each stage of a multi-stage query SHALL have its own declared names. Any other bare name SHALL fail with a typed "unknown metric" error that names it and suggests each qualified field and metric of that name in the reading dataset's datasource.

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

A result key SHALL NOT contain the population unless the reference itself starts with it. An unaliased reference SHALL be keyed by its anchor as written, its route spelled canonically, and its leaf (a field or metric name, an aggregate's derived name such as `amount_sum`, or `_count` for `*`). An entry with an alias SHALL be keyed by the bare alias. An unaliased expression (an arithmetic composite, a transform or a computed dimension) SHALL be keyed by the longest common anchored prefix of its references followed by its sanitized text relative to that prefix (`queries/measure-naming`), and by its sanitized full text when its references share no anchor. Two entries whose anchors differ SHALL be two columns, even when they read the same column; two spellings of one route from the same anchor SHALL be one value (`models/join-traversal` › Paths resolve to one canonical spelling). Response columns, response metadata (including `attributes`), cached results and later stages SHALL all use these keys.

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

### Requirement: A later stage reads a stage by its name and keeps its column names

A later stage SHALL reference an earlier stage's columns through the stage's name, as `<stage>.<column>`. A stage's column names SHALL be its result keys with its population's name removed from the front and the remaining dots flattened to `__`. They SHALL equal the column names the same stage had before this change, except for an unaliased expression whose references share no anchor and a reference whose anchor was reached by a route longer than its written path. When two entries of a stage that is read by name flatten to one column name, the stage SHALL fail with `NameCollisionError` naming both entries and suggesting an alias.

#### Scenario: Stage columns keep their names
- **WHEN** stage `s1` with `population: "orders"` selects `orders.status`, `customers.region`, `{"metric": "sum(orders.amount)", "alias": "tot"}` and `count(orders.*)`, and the final stage over `s1` selects `s1.status`, `s1.customers__region`, `s1.tot` and `s1._count`
- **THEN** each reference reads the matching stage column, and the columns are named as before this change

#### Scenario: Two anchors flattening to one stage column are refused
- **WHEN** stage `s1` with `population: "orders"` selects `customers.region` and `orders.customers.region`, and a later stage reads `s1`
- **THEN** it fails with `NameCollisionError` naming both entries and suggesting an alias

### Requirement: Pre-2.0 root-relative spellings convert when a population is named

In fresh input to a query or stage that names its population P, the following SHALL convert to the qualified spelling before anything else reads them, in every position:
- a bare name SHALL read what it read before 2.0, in this order: inside a metric, dimension or time-dimension entry, or the main time dimension, P's field, then P's metric, then a name of the same query other than the entry's own; in a filter or order, P's field, then a name of the same query, then P's metric; a name read from P becomes `P.<name>`, and a declared name, or a name that is none of these, stays bare; when P is a stage or a query-backed dataset, its output columns are its fields; a double-quoted name SHALL match only its exact spelling;
- a bare name that is the root-relative short form of an entry's derived result key — its key with `P.` removed (`amount_sum` for `sum(P.amount)`), or `count` for `count(P.*)`, also written `P.count` when P has no field or metric `count` — SHALL be read as a name of the same query and become that key (`P.amount_sum`, `P._count`); when the key it would become also names a metric of P, it SHALL instead fail with `NameCollisionError` naming the entry and that metric and suggesting an alias for the entry;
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
- **THEN** it runs as the filter `orders.amount_sum > 10` and the order key `orders._count`, with one `deprecated_input` warning for each of the two forms

#### Scenario: A qualified count short form converts
- **WHEN** a query with `population: "orders"` grouped by `orders.status` measures `count(orders.*)` and orders by `orders.count`
- **THEN** it runs as the order key `orders._count`, with one `deprecated_input` warning

#### Scenario: A short form spelling a population metric is refused
- **WHEN** `orders` has the metric `amount_sum` and a query with `population: "orders"` measuring `sum(orders.amount)` filters `amount_sum > 100`
- **THEN** it fails with `NameCollisionError` naming `sum(orders.amount)` and `orders.amount_sum`

### Requirement: A reference whose meaning changed announces it

When a fresh query that names its population reads a dataset-first reference whose anchor is the target of a relationship incident to the population and spelled with that dataset's name, and the path taken is not that relationship, the response SHALL carry one informational structured warning per reference naming the reference, the path taken and the explicit spelling of the relationship's path. It SHALL NOT be a `FutureWarning`, and it is marked for removal in SLayer 3.0 as `compatibility/removal-tripwire` marks a notice.

#### Scenario: The directed cycle is announced
- **WHEN** `x → y`, `y → z` and `z → x` are many-to-one and a query with `population: "x"` filters `z.amount > 0`
- **THEN** the response carries the notice naming `z.amount`, the path `x → y → z` and the spelling `x.z.amount`

#### Scenario: An unchanged reference is silent
- **WHEN** a query with `population: "orders"` selects `customers.region` over the seed schema
- **THEN** no notice is emitted

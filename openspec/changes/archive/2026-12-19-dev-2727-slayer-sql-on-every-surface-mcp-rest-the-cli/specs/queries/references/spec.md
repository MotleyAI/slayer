## MODIFIED Requirements

### Requirement: The anchor is reached by its only to-one path

A query SHALL reach a reference's anchor from its **reading dataset** as follows: an aggregation's **source anchor** — the population when the aggregation's source is spelled from it, else the dataset the source is anchored at — for that aggregation's grain dimensions and for the filter conjuncts restricting its rows, the dimension anchor for the dimensions and filters it supplies or is restricted by, and the population for every other reference. When the anchor is the reading dataset, the path SHALL be empty. The aggregation's home SHALL reach each reference its source anchor reads by the source's own written path from the source anchor to the home, traversed back, followed by the source anchor's path to the reference. A reference whose path from the source anchor passes through the home SHALL read the home row; otherwise the longest common prefix of the two paths' relationships, each in its traversal orientation, SHALL cancel up to its first relationship whose reverse traversal is not provably to-one; a reference anchored at the home SHALL read the home row, and a home met across a product hop SHALL be its own source anchor. A home SHALL never route a query reference on its own, except that each home reaches the time spine over its own nearest axis (`queries/time-spine`). When exactly one path from the reading dataset to the anchor consists of Ossie steps (`queries/ossie-l3-binding` › The strict binding reads the model as an Ossie model), that path SHALL be taken, whatever other routes exist (**Ossie precedence**). Otherwise, when exactly one path from the reading dataset to the anchor has every hop provably to-one on its traversal orientation, that path SHALL be taken, whatever other routes exist. When no such path exists and exactly one simple route exists, that route SHALL be taken. When no path of Ossie steps is sole and two or more to-one paths exist, or none exists and two or more routes exist, the reference SHALL fail with a typed ambiguity error naming each executable explicit spelling; a direct relationship SHALL have no precedence over a longer path. Paths SHALL be counted up to path identity ("Paths that select the same rows are one path"), each taken by its shortest member. When the reading dataset is a source anchor other than the population, the error SHALL instead name the aggregation's source spelled from the population over each of its paths to that source anchor. Every spelling an ambiguity names SHALL bind from the query's population and execute. This rule SHALL run over the **declared** relationships: the datasets' own, the query's extension relationships, and any relationship a stage inherits that lies beside a declared one between the same two datasets. Only when they give no route SHALL inherited relationships be added: a single inherited relationship joining the reading dataset directly to the anchor SHALL then be taken, else the rule SHALL run over all relationships. When no route exists, the anchor SHALL be an unrelated dataset (`queries/unrelated-datasets`). Routes never cross the time spine. Binding, the planning of every aggregation rooted at its home, population inference, population recommendation, schema-drift attribution and the stored-query migration SHALL use this one rule, so they never disagree about which path a reference takes.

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

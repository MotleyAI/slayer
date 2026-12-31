## MODIFIED Requirements

### Requirement: Stage outputs carry their provable uniqueness
Every stage output that another model or stage reads as a model — a model created from a query, and a named sibling stage read by a later stage of the same query (as its source, extended by that stage or not, or as a join target) — SHALL declare its result grain's uniqueness when the stage provably deduplicates that grain: it aggregates, or is a dimension-only stage with distinct dimension values. The grain is the stage's dimension and time-dimension columns — including computed dimensions whose value derives from an aggregate or a transform — and never a column in measure position. A single-column grain SHALL be declared unique; a multi-column grain SHALL be declared as one composite key, provable only when fully covered. A stage with no dimensions MUST NOT have uniqueness stamped.

A stage that preserves duplicates (a **raw-row stage**) SHALL declare its **derived keys**:

- over one dataset or stage: each cell key of it (› A grain determines a dataset only through a cell key) whose every field the stage shows unchanged;
- over a joined relation (`queries/joined-relations`): for each smallest set of aliases that **identifies** the relation, one cell key of each alias of the set, taken together, when the stage shows every field of them unchanged.

A set of aliases SHALL identify a joined relation when the relation provably holds at most one row per combination of their rows, a null-padded alias counting as one row: the set pins every other alias (`queries/joined-relations` › A field of an alias is determined by that alias), and no join can keep a row of an alias outside the set while padding every alias of the set that pins it. All the aliases of a relation together SHALL identify it.

A stage SHALL show a field unchanged when its column holds the field's value as the stage reads it: a reference to the field, under any name. An expression over the field (a cast included), the `using` or `natural` key of a `full` join, and a timestamp field whose read converts it between time zones (`queries/time-zones`) SHALL NOT be shown unchanged. The `using` or `natural` key of an `inner` or `left` join SHALL be its left input's field, and of a `right` join its right input's.

A derived key SHALL count NULL as one value (a part read from a null-padded alias is NULL), and SHALL be declared as a unique key, never as a primary key. Filters, a row limit or offset, ordering, window functions and a join that only removes rows SHALL leave a stage's derived keys as they are. A derived key SHALL be a key of the dataset the stage is read as, so a raw-row stage over that stage derives its own keys from it. A dataset, stage or alias with no cell key a stage can show — a keyless dataset, a set query, a list's elements — SHALL give no derived key, and a raw-row stage deriving none MUST NOT have uniqueness stamped.

Every scenario below that names a raw-row stage SHALL be executed on DuckDB and on SQLite.

#### Scenario: Aggregated backing query proves N:1 joins onto it
- WHEN a model is created from an aggregating query and another model joins onto its complete grain columns
- THEN that join is provably many-to-one and cross-model metrics over it keep exact per-dimension values

#### Scenario: Duplicate-preserving backing query stamps nothing
- WHEN a model is created from a measure-less query with `distinct_dimension_values=false` that shows no key of its population
- THEN its columns carry no uniqueness claims and joins onto it remain unproven

#### Scenario: A join onto a sibling stage's grain is proven
- WHEN a multi-stage query declares a stage `c` over `customers` with dimensions `["id"]` and measure `{"metric": "max(tier)", "alias": "tr"}`, and a later stage over `orders` joins `c` on `customer_id → id` and reports `c.tr` with `sum(amount)`
- THEN the join is provably many-to-one: each tier's total is exact and no broadcast warning is raised

#### Scenario: A join covering part of a sibling's composite grain stays unproven
- WHEN a sibling stage has dimensions `["id", "tier"]` and a later stage joins it on `id` alone
- THEN the join is unproven and a metric across it broadcasts with a warning

#### Scenario: An extension over a sibling keeps the sibling's grain
- WHEN a stage reads a sibling stage as its source and extends it with measures or joins
- THEN a join onto the extended sibling's complete grain is still provably many-to-one

#### Scenario: An aggregate-valued computed dimension is part of the grain
- WHEN a model is created from a query with dimensions `["status", {"field": "sum(amount, partition_by=city)", "alias": "ct"}]`, and another model joins onto it on `status` alone
- THEN the join is unproven — a metric across it broadcasts with a warning and is never multiplied

#### Scenario: A measure is never part of the grain
- WHEN a query's dimensions are `["status", "city"]` and its measure is `{"metric": "sum(amount, partition_by=status)", "alias": "st"}`
- THEN its grain is `status` and `city`, and `st` carries no uniqueness claim

#### Scenario: A single-column grain is unique, not an identifier
- WHEN a model is created from a query with dimensions `["tier"]` and measure `count(*)`
- THEN `tier` is declared unique (not a primary key), a join onto it on `tier` is provably many-to-one, and `max(tier)` over the model succeeds

#### Scenario: Composite grain members stay aggregatable
- WHEN a stage has dimensions `["id", "tier"]` and a later stage or query computes `max(tier)` over it
- THEN the aggregation succeeds

#### Scenario: A projection of a keyed dataset keeps its key
- WHEN `cells` has primary key `[month, region]` and a model is created from `SELECT c.month AS m, c.region AS r, c.target AS target FROM cells c`
- THEN the model has the unique key `[m, r]` and no primary key, and a join onto it on `m` and `r` is provably many-to-one

#### Scenario: A key field read through an expression gives no key
- WHEN the same statement selects `CAST(c.month AS DATE) AS m`, or leaves `c.region` out
- THEN the model has no key

#### Scenario: A to-one join keeps the population's key
- WHEN `cells c` is `left`-joined, and separately `inner`-joined, to a stage `t` grouping `sales` by `month` and `region`, on `t.month = c.month AND t.region = c.region`, selecting `c.month`, `c.region` and `t.amount`, and one cell has no sales
- THEN each model has the unique key `[month, region]`, the `left` one holding every cell and the `inner` one every cell with sales

#### Scenario: An inner join is keyed by the alias that pins the other
- WHEN `orders o` (primary key `[id]`) is `inner`-joined to `lines l` (primary key `[id]`) on `l.order_id = o.id`, selecting `o.id AS order_id`, `l.id AS line_id` and `l.qty`
- THEN the model has the unique key `[line_id]`, since `l` pins `o`; selecting `o.id` and `l.qty` alone, it has none

#### Scenario: A null-padded part counts as one value
- WHEN `orders o` is `left`-joined to `lines l` on `l.order_id = o.id`, selecting `o.id AS order_id` and `l.id AS line_id`, and one order has no line
- THEN the model has the unique key `[order_id, line_id]`, the order with no line is one row whose `line_id` is NULL, and a grain covering both fields determines the model's other fields

#### Scenario: A join that keeps unmatched rows of the other side
- WHEN `orders o` is `right`-joined, and separately `full`-joined, to `customers c` (primary key `[id]`) on `o.customer_id = c.id`, selecting `o.id AS order_id` and `c.id AS customer_id`, and two customers have no order
- THEN `[order_id]` is no key of either model, and `[order_id, customer_id]` is a unique key of each

#### Scenario: A cross join is keyed by both sides
- WHEN a stage of distinct months is `cross`-joined to a stage of distinct regions, selecting both columns
- THEN the model has the two columns together as a unique key

#### Scenario: A key passes down a chain of stages
- WHEN stage `base` selects `c.month`, `c.region` and `c.target` from `cells c`, and the last stage selects `b.month`, `b.region` and `lag(b.target) OVER (PARTITION BY b.region ORDER BY b.month)` from `base b` with a filter and a row limit
- THEN the model has the unique key `[month, region]`

#### Scenario: A source with no key gives none
- WHEN a model is created from a raw-row stage over a table with no key, over a `UNION ALL` of two stages, or over `customers c` joined to the unnest operand `c.tags`
- THEN it has no key

#### Scenario: Every cell key is carried
- WHEN `people` has primary key `[id]`, the unique key `[email]` with `email` declared `not_null`, and the unique key `[phone]` with no non-null evidence, and a model is created from a raw-row stage showing `id`, `email` and `phone`
- THEN the model has the unique keys `[id]` and `[email]`, and `[phone]` is no key of it

#### Scenario: A timestamp converted between zones gives no key
- WHEN `events` has primary key `[at]`, a timestamp with a time zone, and a model is created from a raw-row stage showing `at` under a query time zone that converts it
- THEN the model has no key; when `at` is a `Date`, or the read converts nothing, it has the unique key `[at]`

#### Scenario: A using key is its kept side's field
- WHEN `cells c` is `left`-joined to the grouped stage `t` `USING (month, region)`, selecting `month`, `region` and `t.amount`; and separately `full`-joined
- THEN the `left` model has the unique key `[month, region]` and the `full` model has none

#### Scenario: A raw-row query stage keeps its population's key
- WHEN a model is created from a query over `orders` (primary key `[id]`) with `distinct_dimension_values: false` and dimensions `orders.id` and `orders.customers.region`
- THEN the model has the unique key `[id]`

#### Scenario: A join onto a keyed raw-row sibling stage is proven
- WHEN a multi-stage query declares a raw-row stage `c` showing `customers.id` and `customers.tier`, and a later stage over `orders` joins `c` on `customer_id → id` and reports `c.tier` with `sum(amount)` under `to_many_handling: "error"`
- THEN it runs, each tier's total is exact and no broadcast or `associated` warning is raised

### Requirement: Trusted hops
A provably to-one hop SHALL be **trusted** iff, in that orientation, (a) its relationship
declares `trusted: true`, (b) its traversal-target-side fields cover a key set the target
records as enforced by the database (`enforced_keys`), or (c) its target key is unique by
construction: a stage's complete grain, a raw-row stage's derived key that rests only on
keys enforced by the database or unique by construction (the cell keys it is made of and
the keys its aliases are pinned by; › Stage outputs carry their provable uniqueness), the
time spine's instant, a keyless home's per-query row number, or a list child's hop to its
own parent row. `trusted` covers every
orientation of its relationship that is provably to-one, by declared cardinality or by a
covered declared key; on a relationship with no provably to-one orientation it has no
effect and SHALL NOT be refused. A stage edge inherited on pass-through keys SHALL carry
the trust of the edge it derives from. Only a trusted hop MAY be evaluated assuming its
declared cardinality; on data violating a trusted relationship the result is undefined.
`trusted` defaults to `false` and is accepted on stored and query-local relationships.

#### Scenario: A trusted relationship keeps the inline join
- WHEN `orders → customers` is declared `many_to_one` with `trusted: true` and the data
  holds no duplicate customers
- THEN `orders.total_revenue` by `customers.region` returns the same values as without
  the flag, and its SQL joins `customers` inline

#### Scenario: Trust covers a key-proven orientation
- WHEN a relationship has no cardinality, its target-side fields cover the target's
  declared primary key, and it declares `trusted: true`
- THEN the hop is trusted

#### Scenario: Trust covers the to-one reverse of a one-to-many declaration
- WHEN the only stored edge is `customers → orders (one_to_many)` with `trusted: true`
- THEN the hop `orders → customers` is trusted

#### Scenario: A vacuous trusted flag is accepted and inert
- WHEN a `many_to_many` relationship whose columns cover no key on either side declares
  `trusted: true`
- THEN the model saves and every query across it evaluates exactly as without the flag

#### Scenario: An enforced target key is trusted
- WHEN `customers.enforced_keys` lists `[customer_id]` and `orders → customers` joins on it
- THEN the hop is trusted without a flag on the relationship

#### Scenario: A stage grain is trusted
- WHEN a later stage joins a sibling stage on its complete grain
- THEN the hop is trusted

#### Scenario: A derived key over an enforced key is trusted
- WHEN `customers.enforced_keys` lists `[id]`, a raw-row stage shows `customers.id` and `customers.tier`, and a later stage joins it on `customer_id → id`
- THEN the hop is trusted

#### Scenario: A derived key over a declared key is not trusted
- WHEN `customers` declares primary key `[id]` that the database does not enforce, customer C1 appears twice in the data, a raw-row stage shows `customers.id` and `customers.region`, and a later stage over `orders` joins it on `customer_id → id` and reports `sum(amount)` by its `region`
- THEN the hop is provably many-to-one and not trusted, and each order counts once in each region it matches

#### Scenario: A list position alone is not a constructed key
- WHEN a hop's target-side fields cover a list child's position but not its parent row
- THEN the hop is not trusted by construction

### Requirement: A grain determines a dataset only through a cell key
A dataset's **cell keys** — keys no cell holds two rows of — SHALL be its primary key, each key unique by construction (a stage's complete grain, a keyless home's per-query row number), each derived key of a raw-row stage (› Stage outputs carry their provable uniqueness), and each unique key every member of which has **non-null evidence**: the field declares `not_null: true`, or the dataset lists it in `enforced_not_null`. A primary key SHALL be a cell key by declaration; data holding NULL in a primary-key column violates the declaration, and the result is then undefined. A grain SHALL pin a dataset — determine its fields and, over provably to-one hops, what they reach (`Determination through to-one chains`) — only when its members at that dataset cover one of its cell keys. A grain covering only unique keys that are not cell keys SHALL NOT pin the dataset, and the fields it would otherwise determine SHALL resolve per `to_many_handling`. Provable to-one arity, Ossie steps, the cardinality an export writes, ontology identifier checks and row identity SHALL keep reading every declared key set, a join never matching NULL.

When a grain covers a unique key that is not a cell key, the `associated` warning, and the refusal under `to_many_handling: error`, SHALL name, as structured fields, each such key: its dataset, its members, and the members without non-null evidence; their messages SHALL suggest declaring `not_null` on those members or re-ingesting.

Every scenario below SHALL be executed on DuckDB and on SQLite.

#### Scenario: A nullable unique field does not determine
- **WHEN** `people` has primary key `[id]` and `unique_keys: [[email]]`, two people with NULL `email` live in `Oslo` and `Bern`, and a query over `people` returns `sum(count(people.*, partition_by=[people.email]))` by `people.email` and `people.city`
- **THEN** `city` is not determined by the grain: the default mode returns `2` on both NULL-email rows with an `associated` warning naming `city` and the key `[email]` with `email` unproven, and under `to_many_handling: error` the query is refused naming `city` and the key

#### Scenario: A composite unique key with a NULL member does not determine
- **WHEN** `people` has `unique_keys: [[first_name, last_name]]`, two people `(Kim, NULL)` live in `Oslo` and `Bern`, and a query returns `sum(count(people.*, partition_by=[people.first_name, people.last_name]))` by `people.first_name`, `people.last_name` and `people.city`
- **THEN** the Kim rows hold `2` with an `associated` warning naming `city` and the key `[first_name, last_name]` with both members unproven, and under `to_many_handling: error` the query is refused

#### Scenario: Declared non-null members determine
- **WHEN** the same `people` holds no NULL name, `first_name` and `last_name` declare `not_null: true`, and the same query runs under `to_many_handling: error`
- **THEN** `city` is determined, each person's count is `1` and no `associated` warning is raised

#### Scenario: Enforced non-null members determine
- **WHEN** `people` is ingested from a table with `UNIQUE (email)` and `email` declared `NOT NULL`, and a query groups `sum(badges.points)` by `people.email` and `people.city` under `to_many_handling: error`
- **THEN** `email` is listed in `enforced_not_null`, `city` is determined and each total is exact

#### Scenario: A primary key determines as before
- **WHEN** `people` has primary key `[id]`, no member declares `not_null`, and a query returns `sum(badges.points)` by `people.id` and `people.city` under `to_many_handling: error`
- **THEN** `city` is determined and each total is exact

#### Scenario: A stage grain with a NULL group still determines
- **WHEN** a dataset `by_name` is created from a query over `people` with dimension `last_name`, two people having a NULL `last_name`, and metric `count(*)` aliased `n`, and a query over `by_name` has dimensions `last_name` and `n` and metric `sum(count(by_name.*, partition_by=[by_name.last_name]))` under `to_many_handling: error`
- **THEN** the grain determines `n`, the NULL group is one row, and every row's value is `1`

#### Scenario: A derived key determines without non-null evidence
- **WHEN** a dataset `order_lines` is created from `orders o` `left`-joined to `lines l` on `l.order_id = o.id` selecting `o.id AS order_id`, `l.id AS line_id` and `l.qty`, one order having no line, and a query over `order_lines` has dimensions `order_id`, `line_id` and `qty` under `to_many_handling: error`
- **THEN** `qty` is determined, the order with no line is one row, and no `associated` warning is raised

#### Scenario: A nullable unique key still proves a to-one hop
- **WHEN** `badges` relates to `people` on `email`, `people` has `unique_keys: [[email]]` with no non-null evidence, and a query over `badges` groups `sum(badges.points)` by `people.city`
- **THEN** the hop is provably many-to-one and each city's total is exact with no `associated` or `broadcast` warning

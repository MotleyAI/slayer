## ADDED Requirements

### Requirement: A connected group no dataset determines is linked

When no candidate is viable for a group of determination items that a join path connects, and no
candidate is blocked only by an ambiguous route, the group's dimension anchor SHALL be its
**linkage**, outside raw-row mode. The linkage's cells SHALL be the distinct tuples of the members'
values over the inner join along the join path linking the members' anchors: a member value no row
on that path links SHALL NOT be a cell, a NULL join key SHALL link nothing, a NULL member value on a
linked chain SHALL be a tuple value like any other, and the cells SHALL NOT depend on which dataset
of the path they are read from. Every dataset on the path SHALL be read with its model filters and
row-level security (`queries/semantics` › Filtered datasets). The linking path SHALL be the union of
the routes by which each member's anchor reaches every other member's anchor (`queries/references` ›
The anchor is reached by its only to-one path); every pair's routes MUST be each other's reverse and
their union MUST be one tree of relationship occurrences, a dataset reached along two named
relationships counting as two occurrences; otherwise the dimension anchor is undefined and inference
fails closed with the ambiguous-linkage reason, listing the paths. A member spelled with an explicit
route SHALL anchor at its spelled anchor and fix only its own path. A field-typed filter SHALL
restrict the linkage's cells by association and a measure-typed filter SHALL only mask result cells
(`queries/semantics` › Filters). A linkage SHALL be one factor of a product of unconnected groups,
crossed with the other factors after its own cells are formed. A linkage SHALL define cells only: a
row-level combination of fields SHALL still need one dataset that determines every field it reads,
linked or not, and only aggregate constituents SHALL be read over the linkage's cells. A linkage has no axis: over the time
spine each of its cells SHALL be paired with every bucket in range (`queries/time-spine`). The
`to_many_handling` modes SHALL govern aggregates exactly as without a linkage; a linkage itself
SHALL never raise the error mode's refusal. Raw-row mode SHALL NOT link: its dimensions must be
provably determined. This rule SHALL apply wherever the dimension anchor is read: an inferred
query's rows, and the operand rows of a second-order aggregation at its union grain whatever the
query's population.

Scenario seed data (the **linkage seed**), executed on SQLite and DuckDB: `orders(id PK, ordered_at)`
O1 2025-01-10, O2 2025-02-10, O3 2025-02-20, O4 2025-03-05; `items(id PK, order_id, sku)` I1 O1 A,
I2 O1 B, I3 O2 B, I4 O3 C, I5 NULL A; `products(sku PK, category)` A food, B food, C toys, D toys;
`supplies(id PK, sku, cost, name)` S1 A 2 flour, S2 A 3 salt, S3 B 5 NULL, S4 D 7 wax; `items` joined
many-to-one to `orders` and to `products`, `supplies` joined many-to-one to `products`; `orders.ordered_at`
is the axis of `orders`. `O` is `count(items.*, partition_by=orders.id)` and `S` is
`sum(supplies.cost, partition_by=supplies.id)`. The linked (order, supply) cells are (O1, S1),
(O1, S2), (O1, S3) and (O2, S3): O3's product has no supplies, I5 has no order, S4's product has no
items. The **store variant** adds `stores(id PK)` T1, T2, `orders.store_id` (O1, O2 T1; O3, O4 T2)
and `supplies.store_id` (S1, S2 T1; S3, S4 T2), each joined many-to-one to `stores`. The **gift
variant** adds `items.gift_sku` (each item's own `sku`) joined many-to-one to `products` as the
relationship `gift`. The **ticket variant** adds `tickets(id PK, priority)` K1 high, K2 low, with
no join path to the others. No query below names `population` unless it says so.

#### Scenario: A re-aggregation over a linked grain executes under every population

- **WHEN** a query measures `sum(O * S)` with no dimensions, once without `population`, once with
  `population: items` and once with `population: orders`
- **THEN** each returns one row 25

#### Scenario: A combination over a linked grain supplies the linked cells

- **WHEN** a query groups by `orders.id` and `supplies.id` and measures `O * S`
- **THEN** the rows are (O1, S1) 4, (O1, S2) 6, (O1, S3) 10 and (O2, S3) 5, and the query reports
  `population` `items join orders join products join supplies` and `row_sources`
  `["items", "orders", "products", "supplies"]`

#### Scenario: Linked dimensions with no metrics

- **WHEN** a query groups by `orders.id` and `supplies.id` with no metrics, and another groups by
  `orders.id` and `supplies.name`
- **THEN** the first returns the four linked cells; the second returns (O1, flour), (O1, salt),
  (O1, NULL) and (O2, NULL)

#### Scenario: A linked grain in every position

- **WHEN** queries over the linkage seed measure, in turn, `max(O * S)` and `count(O * S)` with no
  dimensions; `sum(O * S, partition_by=[orders.id, supplies.id])` grouped by `orders.id` and
  `supplies.id`; `O * S` grouped by `orders.id` and `supplies.id` with the filter `O * S > 5`; the
  same ordered by `O * S` descending; and, as the only dimension, the computed dimension
  `case when O * S >= 6 then 'big' else 'small' end` measuring `count(supplies.*)`
- **THEN** they return 10 and 4; the four linked rows with the values of `O * S`; (O1, S2) 6 and
  (O1, S3) 10; the linked rows in the order (O1, S3), (O1, S2), (O2, S3), (O1, S1); and the rows
  `big` and `small`

#### Scenario: A row-level combination on a linked grain stays refused

- **WHEN** a query over the linkage seed measures `count(supplies.*)` by the computed dimension
  `case when supplies.cost > 2 then orders.id end`, with no population and with `population: items`
- **THEN** both fail with the no-home refusal naming `orders.id` and `supplies.cost`

#### Scenario: Filters restrict a linkage

- **WHEN** the dimension-only linked query adds the field filter `products.sku <> 'A'`; when instead
  `products` carries the model filter `sku <> 'A'`; and when the `O * S` linked query adds the field
  filter `orders.id = 'O1'`
- **THEN** the first two return (O1, S3) and (O2, S3); the third returns (O1, S1) 4, (O1, S2) 6 and
  (O1, S3) 10, exactly the O1 rows of the unfiltered query

#### Scenario: Members linked by two join paths fail closed

- **WHEN** over the store variant a query groups by `orders.id` and `supplies.id`, and another
  measures `sum(O * S)` with no dimensions
- **THEN** both fail with the population-inference error of the ambiguous-linkage reason, listing the
  path through `items` and `products` and the path through `stores`

#### Scenario: An explicit route fixes a member's path

- **WHEN** over the store variant a query groups by `orders.id` and `orders.items.products.supplies.id`
  with no metrics; and over the gift variant a query groups by `orders.id` and `supplies.id`, and
  another by `orders.id` and `orders.items.gift.supplies.id`
- **THEN** the first returns the four linked cells; the second fails with the ambiguous-linkage
  reason, `supplies` being linked to `items` through `products` and through `gift`; the third returns
  the four linked cells, `products` joined under the alias `gift`

#### Scenario: A linkage is one factor of a product

- **WHEN** over the ticket variant a query groups by `orders.id`, `supplies.id` and
  `tickets.priority` with no metrics
- **THEN** the rows are the four linked cells each paired with `high` and with `low`, and the query
  reports `population` `(items join orders join products join supplies) × tickets`

#### Scenario: A linkage over the time spine

- **WHEN** a query groups by the spine month, `orders.id` and `supplies.id` with
  `date_range: ["2025-01-01", "2025-02-28"]` and no metrics
- **THEN** the rows are the four linked cells each in January and in February, and the query reports
  `population` `time_spine × (items join orders join products join supplies)`

#### Scenario: The modes govern aggregates, not the linkage

- **WHEN** `sum(O * S)` runs under each of `to_many_handling` `associate`, `error` and `broadcast`; the
  dimension-only linked query runs under `error`; and `count(items.*)` grouped by `orders.id` and
  `supplies.id` runs under `error`
- **THEN** each `sum(O * S)` returns 25, the dimension-only query returns the four linked cells, and
  the `count(items.*)` query fails with the error mode's unattributable-dimension refusal naming
  `supplies.id`

#### Scenario: Raw rows never link

- **WHEN** a `distinct_dimension_values=false` query groups by `orders.id` and `supplies.id`
- **THEN** it fails closed with the population-inference error

#### Scenario: Adding a measure to a linked query

- **WHEN** the `O * S` linked query adds the measure `count(supplies.*)`, and separately the measure
  `sum(O * S)` is queried alone and beside `count(items.*)`
- **THEN** the first keeps the four linked rows with their `O * S` values and only adds rows; the
  `sum(O * S)` value is 25 in both

#### Scenario: A linked stage feeds a main query

- **WHEN** a query list's stage `pairs` groups by `orders.id` and `supplies.id` and measures `O * S`
  named `v`, and the main query over it measures `sum(v)` and `count(*)`
- **THEN** the main query returns 25 and 4

#### Scenario: The demo's linked orders and supplies match the oracle

- **WHEN** over the Jaffle Shop demo (DuckDB) with `O` and `S` as above, `sum(O * S)` runs without
  `population`, with `population: items` and with `population: orders`, and `O * S` grouped by
  `orders.id` and `supplies.id` runs without `population`
- **THEN** each sum, and the row count and sum of the grouped query, equal the SQL oracle that joins
  `items` to `supplies` on `sku`, takes the distinct (order, supply) pairs, and sums the order's item
  count times the supply's cost over them

## MODIFIED Requirements

### Requirement: Dimension-determined default

For a query omitting `population`, when exactly one dataset of the determination items reaches
the dataset of every other determination item along paths of Ossie steps
(`queries/ossie-l3-binding` › The strict binding reads the model as an Ossie model) and is a
viable candidate, that dataset SHALL be the **dimension anchor** (**Ossie precedence**, the anchor
Ossie qualifies). Otherwise the dimension anchor SHALL be the model with the
fewest total routed join hops among viable candidates, where a candidate is viable
iff every determination item binds from it under the prevailing reference grammar
along a routed chain whose every oriented hop is provably to-one (declared
many-to-one/one-to-one, or unique-key covered) or of unknown cardinality, an unknown hop
being read by association; in raw-row mode an unknown hop SHALL NOT count.
Viability probing SHALL apply, per candidate, the same anchor routing binding
applies after selection (`queries/references` › The anchor is reached by its only
to-one path): an item anchored at the candidate has an empty path; otherwise the
candidate's routes to the item's anchor are enumerated with no precedence for a
relationship incident to the candidate; every hop of a selected route, and of the
item's explicit route after its anchor, MUST satisfy the hop rule above, and hops are
counted along the full path. An item spelled by its anchor and the same item spelled as
its full path from a candidate SHALL yield the same dimension anchor, or fail closed
identically.
Determination items SHALL be the query's dimensions and time dimensions only (for
computed dimensions: their row-valued references and `partition_by` references,
never references inside an aggregation). Filters, measures, references resolving to
saved measures, order entries, and model-level filters SHALL contribute nothing to the
dimension anchor. A reference introduced only by a variable value SHALL NOT participate.
Time dimensions on `time_spine.timestamp` SHALL NOT be determination items: they factor out
of the population as its spine factor (`queries/time-spine`), and this rule
infers only the factor P from the remaining items.
When no candidate is viable and the determination items fall into groups with no join path
between any two of them, the dimension anchor SHALL be the product of each group's own
dimension anchor. A connected group no candidate determines SHALL take its linkage (› A connected
group no dataset determines is linked). With no determination items the dimension anchor SHALL be
the unit, one row with no columns. Tied minimal candidates, or members linked by more than one join
path, leave the dimension anchor undefined.

#### Scenario: Canonical default picks the coarse side

- **WHEN** `dimensions=[customers.region]` and `metrics=[sum(orders.total)]` are
  queried without `population`, with orders joined many-to-one to customers
- **THEN** the dimension anchor is `customers`, while the rows are the regions the orders reach:
  a region with no orders is not a row

#### Scenario: A field filter is not a determination item

- **WHEN** a query without `population` has `dimensions=[customers.region]` and a
  field-typed filter on `orders.status`
- **THEN** the filter is not a determination item: the dimension anchor stays `customers`, and the
  filter restricts `customers` by association

#### Scenario: Measure-typed filter does not participate

- **WHEN** a query without `population` adds a filter referencing an aggregation
  or a saved measure
- **THEN** the dimension anchor is the same as without that filter

#### Scenario: Population invariant under measures

- **WHEN** a measure is added to or removed from a query without `population`
- **THEN** the dimension anchor is unchanged (or the added measure fails to bind — never a
  different anchor)

#### Scenario: A to-many path is not determination

- **WHEN** the only route from a candidate to a queried dimension crosses a hop
  whose oriented cardinality is to-many
- **THEN** that candidate is not viable

#### Scenario: Short-form dimension infers like its full path

- **WHEN** a query without `population` has `dimensions=[regions.name,
  orders.status]` where `regions` is reachable from `orders` only through
  `customers`
- **THEN** inference routes `regions.name` per candidate and picks the same
  dimension anchor as the query spelled with `customers.regions.name`

#### Scenario: Literal resolution beats short-form reinterpretation

- **WHEN** a candidate reaches a determination item's anchor both by a direct
  many-to-one relationship and by another path of declared many-to-one steps
- **THEN** the item is ambiguous from that candidate, which is not viable for it;
  the direct relationship has no precedence

#### Scenario: Unique but fanning route is not determination

- **WHEN** the only route from a candidate to an item's anchor is unique in the
  join graph but crosses a to-many hop
- **THEN** that candidate is not viable, even though binding would route the same
  reference for other purposes

#### Scenario: Raw-row mode infers from the dimensions without unproven hops

- **WHEN** a `distinct_dimension_values=false` query omits `population`
- **THEN** the dimension anchor is inferred from the dimensions alone, an unknown-cardinality hop
  not counting, and the result has one row per row of the anchor; a field filter on a finer
  dataset restricts those rows and never changes the anchor

#### Scenario: Spine time dimensions factor out

- **WHEN** a query without `population` groups by `customers.region` and a month
  time dimension on `time_spine.timestamp`, with orders and returns each joined
  many-to-one to customers and each wired to the spine
- **THEN** P is `customers` (not `orders` or `returns`, which also determine the
  spine), and the population is `time_spine × customers`

#### Scenario: A directed cycle needs an explicit population

- **WHEN** `x`, `y` and `z` are joined many-to-one in a directed cycle `x → y → z → x`
  and a query without `population` has `dimensions=[x.v, y.v, z.v]`
- **THEN** the dimension anchor is undefined and the dimension-only query fails closed,
  because `x`, `y` and `z` each determine every item along their to-one paths with the same
  number of hops; the same query with `population="x"` executes, reading `z.v` through
  `x → y → z`

#### Scenario: Unconnected dimension groups take a product

- **WHEN** a query without `population` has `dimensions=[customers.region, tickets.priority]`,
  no join path connects `tickets` to `customers`, and it has no metrics
- **THEN** the dimension anchor is `customers × tickets` and the rows are every region paired
  with every priority

#### Scenario: A connected group no dataset determines is linked

- **WHEN** over the linkage seed a query without `population` has
  `dimensions=[orders.id, supplies.id]` and no metrics
- **THEN** the dimension anchor is the linkage of `orders` and `supplies` through `items` and
  `products`, and the rows are its four cells

#### Scenario: An unknown-cardinality hop counts by association

- **WHEN** `orders` joins `customers` by a relationship with no declared cardinality and no
  covering unique key, and a query without `population` has `dimensions=[orders.status,
  customers.region]` and no metrics
- **THEN** the dimension anchor is `orders` and the rows are the (status, region) pairs the
  orders reach; with `distinct_dimension_values=false` the same query fails closed

#### Scenario: Ossie's anchor takes precedence over fewer hops

- **WHEN** `a → p → q → b`, `r → b` and `r → a` are many-to-one, `r`'s primary key is `b_id` so
  `b` reaches `a` to-one in two hops through `r`, and a query without `population` has
  `dimensions=[a.id, b.name]` and no metrics
- **THEN** the dimension anchor is `a`, the only dimension dataset that reaches the other along
  Ossie steps, and the rows are each `a` row with the `b.name` it reaches through `p` and `q`,
  under every conformance; `b` is not chosen though its total hops are fewer

#### Scenario: Ossie settles a tie between candidates

- **WHEN** `a → b`, `c → a` and `c → b` are many-to-one, `c`'s primary key is `a_id` so `a` and
  `c` each determine the other, and a query without `population` has
  `dimensions=[a.b_id, c.b_id]` and no metrics
- **THEN** the dimension anchor is `c`, the only dimension dataset that reaches the other along
  Ossie steps, and the query executes from it under every conformance

#### Scenario: Several anchors Ossie qualifies leave native rules in charge

- **WHEN** two or more datasets of the determination items each reach every other's dataset along
  Ossie steps
- **THEN** Ossie precedence does not apply and the dimension anchor follows the fewest-hops rule
  above

### Requirement: Inference fails closed

A query omitting `population` SHALL raise a typed population-inference error — with a stable
message prefix and the reason, candidates, and datasources in its payload — when it needs an
undefined dimension anchor: several viable candidates tie at the minimum (named), members linked by
more than one join path (the ambiguous-linkage reason, listing the paths and advising to spell a
member along the intended route or to name a `population`), or a determination item's join path is
ambiguous from every otherwise-viable candidate. A query needs its dimension anchor
when it has no metrics, when a metric has no full-grain aggregate operand, or when it lists raw
rows. A query whose every metric has a full-grain operand SHALL execute whatever its dimension
anchor, reporting `population` as `null` when that anchor is undefined. Datasource scoping finding
zero or several candidate datasources SHALL fail closed (named). A query with metrics and no
dimensions SHALL NOT raise an error for lack of determination items: its rows are the unit. A
query whose only dimensions are on the spine SHALL NOT raise the nothing-to-infer error: its P is
the one-row unit. A stage query omitting `population` whose dimensions, filters or metrics are anchored at sibling
stage names SHALL fail closed with a diagnostic naming the sibling.

#### Scenario: Tie names the candidates

- **WHEN** two viable candidates tie at the minimal total routed hops and the query has no
  metrics
- **THEN** the error names both and asks for an explicit `population`

#### Scenario: An ambiguous linkage lists its paths

- **WHEN** over the store variant of the linkage seed a query without `population` groups by
  `orders.id` and `supplies.id`
- **THEN** the error's reason is the ambiguous linkage, it lists both paths, and it advises spelling a
  member along the intended route or naming a `population`

#### Scenario: Nothing to infer from

- **WHEN** a query without `population` has only measures (no dimensions)
- **THEN** no error is raised and the result is exactly one row

#### Scenario: Spine-only query has the unit as P

- **WHEN** a query without `population` has only a spine time dimension with a
  `date_range` and measures
- **THEN** no inference error is raised and the population is `time_spine`

#### Scenario: Sibling-anchored stage refs

- **WHEN** a stage in a multi-stage query omits `population` and its dimensions, filters or metrics
  are anchored at a sibling stage's name
- **THEN** the error tells the author to name that sibling as the stage's
  `population`

#### Scenario: An undefined anchor a query does not need

- **WHEN** a query without `population` has dimensions whose minimal candidates tie, and only
  metrics whose homes determine every dimension
- **THEN** it executes, its rows are the metrics' cells, and it reports `population` `null`

### Requirement: Population is reported

Every successful model-rooted query response SHALL report the effective population and
whether it was inferred, uniformly across normal execution, dry-run, explain, cache hits,
refresh, and the Python client's response model. An anchored query SHALL report its named
population. An inferred query SHALL report its dimension anchor, written `a × b` for a product,
a linkage written as the datasets of its path sorted and joined by ` join ` (parenthesized when it
is a factor of a product), and `null` when the anchor is the unit or undefined. A spine population
SHALL be reported as `time_spine × <P>` when P is a model or a linkage (a linkage parenthesized) and
as `time_spine` when P is the unit; the inferred flag
SHALL be true iff the query is inferred (a spine-only query counts as inferred unless it named
`population: time_spine`). Every response SHALL also carry `row_sources`, a sorted, deduplicated
list of canonical dataset names (a stage by its query-local name): for an inferred query, the
home of every full-grain aggregate supplying rows plus each dimension-anchor dataset whose cells
are supplied, a linkage contributing every dataset of its path, and exactly `["unit"]` when the
query has no dimensions; for an anchored query, its
population; for a spine query, P only. The MCP query tool SHALL print the population and the row
sources only when the query is inferred.

#### Scenario: Inferred population reported

- **WHEN** a query's population was inferred
- **THEN** the response carries the dimension anchor and an inferred flag set true

#### Scenario: Explicit population reported

- **WHEN** a query named its population explicitly
- **THEN** the response carries that model name with the inferred flag false, and `row_sources`
  is that model alone

#### Scenario: Spine population reported

- **WHEN** a query groups by `customers.region` and a spine month without
  `population`, and another names `population: customers` for the same shape
- **THEN** both report population `time_spine × customers`, the first with the
  inferred flag true and the second false, and both report `row_sources` `["customers"]`

#### Scenario: Row sources of an inferred query

- **WHEN** over the seed of "Rows of an inferred query are the row supply", a query without
  `population` groups by `customers.region` and measures `orders.total_revenue` and
  `returns.total_returns`; and another measures only `orders.total_revenue` with no dimensions
- **THEN** the first reports `population` `customers` and `row_sources` `["orders", "returns"]`;
  the second reports `population` `null` and `row_sources` `["unit"]`

#### Scenario: A product anchor is reported by its parts

- **WHEN** the query of "Unconnected dimension groups take a product" runs
- **THEN** it reports `population` `customers × tickets` and `row_sources`
  `["customers", "tickets"]`

#### Scenario: A linkage is reported by its path

- **WHEN** over the linkage seed a query without `population` groups by `orders.id` and
  `supplies.id` with no metrics
- **THEN** it reports `population` `items join orders join products join supplies` and
  `row_sources` `["items", "orders", "products", "supplies"]`

#### Scenario: Every surface carries the row sources

- **WHEN** an inferred query runs normally, as a dry run, with explain, from the cache, after a
  refresh, over REST and through the Python client, its anchor once a dataset and once a linkage
- **THEN** every response carries the same `population`, `population_inferred` and `row_sources`

### Requirement: Root recommendation follows the population rule

`recommend_population` SHALL classify each resolved item by entity type: columns
are determination items (determined, counting routed hops); saved measures,
aggregation-suffixed items and row counts `count(<dataset>.*)` are attachments
requiring reachability only and reported as such, a row count being an attachment
on its anchor. An unqualified `count(*)` SHALL be refused with the typed error of
`queries/references` › A row count names its dataset, and a bare name with the
unknown-metric error, each suggesting the qualified spellings. Selection SHALL use
the same rule as the dimension anchor so the two
surfaces cannot disagree whenever the anchor is a single dataset: a column item is determined
from a candidate exactly when the dimension-anchor probe finds it viable from that
candidate. Only when no candidate is viable and an item's probe failed solely because
a hop or its route is ambiguous — never fanning or unreachable — SHALL
recommendation resolve that item along its tie-break-best fan-out-free route and emit
that full canonical path, so the recommended root executes once named as
`population`. When the items' dimension anchor is a linkage, no root SHALL be recommended, and the
response warnings SHALL say that no single dataset determines the items and that a query omitting
`population` reads their linkage, written as it is reported; no dataset of the linkage SHALL be
offered as a root. When the items include at least one determination item, an attachment
on a dataset that no join path connects to a candidate SHALL NOT count against that
candidate; once a root is chosen, each such attachment SHALL be reported with the
spelling a query rooted there uses (its anchor, `queries/unrelated-datasets`)
and flagged `unrelated`, and SHALL never steer the choice.
Each item's path SHALL be a qualified reference (`queries/references`) that a query naming the
recommended root as `population` executes with the item's meaning: the item as written when it
resolves from the root along the chosen path, else its explicit route from the root.
Without determination items,
attachments steer selection by join-path reachability alone. Every other item
SHALL carry `unrelated` false. A feasible `root_hint` (determines all determination
items under either rule, reaches all attachments, by a join path or as unrelated
datasets when determination items exist) SHALL override selection; an infeasible one
falls back with a warning; a malformed one raises. The no-common-root coverage output
SHALL be retained with the per-item criterion updated to match. A pair whose
unaddressable edges keep an item from being reached SHALL be named in the response
warnings with the remedy to name its edges.

#### Scenario: Saved measure does not steer the recommendation

- **WHEN** items mix columns with a suffix-less saved measure
- **THEN** the saved measure is reported as an attachment and does not change the
  recommended root

#### Scenario: Recommendation matches inference

- **WHEN** the same dimension items are given to `recommend_population` and queried
  without `population`, their dimension anchor a single dataset
- **THEN** the recommended root equals the reported dimension anchor

#### Scenario: Linked items recommend no root

- **WHEN** over the linkage seed `recommend_population` is given `orders.id` and `supplies.id`, once
  without and once with `root_hint: items`
- **THEN** no root is recommended, the coverage output is kept, and a warning names the linkage
  `items join orders join products join supplies`; with the hint the infeasible-hint warning is
  added as well

#### Scenario: Ambiguity is resolved by an explicit path

- **WHEN** `orders` reaches `regions` by two fan-out-free routes (via `customers` and
  via `warehouses`) and `recommend_population` is given `orders.status` and
  `regions.population`
- **THEN** the root is `orders` and the path for `regions.population` is
  `orders.customers.regions.population`, while
  `{"dimensions": ["orders.status", "regions.population"]}` without `population`
  fails with the ambiguous-path error

#### Scenario: Recommendation and inference agree on a directed cycle

- **WHEN** `recommend_population` is given `x.v`, `y.v` and `z.v` on the directed
  cycle `x → y → z → x`
- **THEN** no root is recommended, matching the undefined dimension anchor, and the coverage
  output reports which items each candidate determines

#### Scenario: An unaddressable pair is named in the warnings

- **WHEN** `orders` declares two unnamed joins to `addresses` and
  `recommend_population` is given `orders.order_id` and `addresses.city`
- **THEN** the response warnings name `orders`↔`addresses` and the remedy to name
  the edges

#### Scenario: An unrelated attachment is reported through the product hop

- **WHEN** `customers` and `events` share no join path and `recommend_population` is
  given `customers.city` and `count(events.id)`
- **THEN** the root is `customers`, `count(events.id)` is reported as an attachment
  flagged `unrelated` with the path `count(events.id)`, `customers.city` is flagged
  `unrelated` false, and querying that path rooted at `customers` succeeds

#### Scenario: An unrelated column stays unreachable

- **WHEN** `recommend_population` is given `customers.city` and `events.kind`
- **THEN** no root is recommended, exactly as before this change

#### Scenario: Attachments alone keep join-path selection

- **WHEN** `recommend_population` is given only `count(customers.id)` and
  `count(events.id)`
- **THEN** no root is recommended, exactly as before this change

#### Scenario: A row count is an attachment on its dataset

- **WHEN** `recommend_population` is given `customers.region` and `count(orders.*)`
- **THEN** the root is `customers` and `count(orders.*)` is reported as an
  attachment on `orders` with the path `count(orders.*)`

#### Scenario: An unqualified row count is refused

- **WHEN** `recommend_population` is given `customers.region` and `count(*)`
- **THEN** it fails with the typed error saying `count(*)` names no dataset and
  suggesting `count(<dataset>.*)`

### Requirement: A saved query's inferred populations are pinned at save

Saving a query-backed model — through `save_dataset`, `create_dataset_from_query`, or an edit of its
`source_queries` on any surface — SHALL store every stage that omits `population` and whose dimension
anchor is a single dataset with that dataset written as its `population` and
`population_inferred: true`, so the stored stage keeps the rows of its unsaved twin; stages naming
`population` SHALL be stored as written. A stage whose dimension anchor is not a single dataset —
the unit, a product, a linkage, or undefined — SHALL be stored without `population` and SHALL be
inferred again whenever it runs. A stage whose
dimension anchor shares its name with a stage of the same saved query SHALL be refused at save with
an error naming the stage and advising to rename it. A stored stage naming `population` without
`population_inferred` (pinned before this rule) SHALL stay anchored. A stored query-backed model
with an unpinned stage whose unrefined dimension anchor is a single dataset SHALL, when run by name
with a refinement, first pin that stage's dimension anchor as inferred from the unrefined stage,
refusing the same name collision; run without a refinement it SHALL execute as before.

#### Scenario: Pinned on save

- **WHEN** a query-backed model is saved whose stages omit `population`
- **THEN** the stored stages carry their dimension anchors as `population` with
  `population_inferred: true`, and running it by name returns the same rows as before saving

#### Scenario: A linked stage is stored unpinned

- **WHEN** over the linkage seed a query-backed model is saved whose stage omits `population`, groups
  by `orders.id` and `supplies.id` and measures `O * S`
- **THEN** the stored stage carries no `population`, and running the model by name returns the four
  linked rows

#### Scenario: A refinement never moves the population

- **WHEN** a saved query whose stage omitted `population` runs with a refinement whose extra
  dimension would, written into an unpinned query, infer a different dimension anchor
- **THEN** the refined run keeps the pinned anchor and its rows stay inferred

#### Scenario: Name collision refused at save

- **WHEN** a saved query's stage omitting `population` infers a dimension anchor named like another
  stage of the same saved query
- **THEN** the save fails with an error naming the stage and advising to rename it

#### Scenario: Legacy unpinned model refined

- **WHEN** a stored query-backed model saved without pinned stages runs by name with a refinement
- **THEN** the dimension anchor is the one inferred from the unrefined stage
- **WHEN** it runs by name without a refinement
- **THEN** it returns the same result as before this change

#### Scenario: A stage pinned before this rule stays anchored

- **WHEN** a stored stage names `population: customers` without `population_inferred`, groups by
  `customers.region` and measures `orders.total_revenue`
- **THEN** it runs anchored: NORTH is a row with NULL revenue

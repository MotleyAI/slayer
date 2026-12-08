## MODIFIED Requirements

### Requirement: Dimension-determined default

For a query omitting `population`, when exactly one dataset of the determination items reaches
the dataset of every other determination item along paths of Ossie steps
(`queries/ossie-l3-binding` › The strict binding reads the model as an Ossie model) and is a
viable candidate, that dataset SHALL be the **dimension anchor** (**Ossie precedence**, the anchor
Ossie qualifies). Otherwise the dimension anchor SHALL be the **closest** viable candidate, where a
candidate is viable
iff every determination item binds from it under the prevailing reference grammar
along a routed chain whose every oriented hop is provably to-one (declared
many-to-one/one-to-one, or unique-key covered) or of unknown cardinality, an unknown hop
being read by association; in raw-row mode an unknown hop SHALL NOT count.
Viability probing SHALL apply, per candidate, the same anchor routing binding
applies after selection (`queries/references` › The anchor is reached by its only
to-one path): an item anchored at the candidate has an empty path; otherwise the
candidate's routes to the item's anchor are enumerated with no precedence for a
relationship incident to the candidate; every hop of a selected route, and of the
item's explicit route after its anchor, MUST satisfy the hop rule above. A viable candidate
**determines** another when it reaches it along exactly one join path whose every oriented hop
satisfies the same hop rule. A viable candidate is closest when every viable candidate it
determines determines it back; the dimension anchor SHALL be the closest candidate when it is the
only one and every other viable candidate reads the items through it: that candidate's path to each
item is its path to the closest candidate followed by the closest candidate's own path to the item.
Several closest candidates — one-to-one twins, which determine each other, included — leave the
dimension anchor undefined, and so does a viable candidate that reads an item around the only
closest one; the refusal SHALL then name the closest candidate and the closest of the candidates
reading around it. The number of hops SHALL NOT decide between candidates.
An item spelled by its anchor and the same item spelled as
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
the unit, one row with no columns. Several closest candidates, or members linked by more than one
join path, leave the dimension anchor undefined.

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
  because `x`, `y` and `z` each determine every item and each other, so all three are closest;
  the same query with `population="x"` executes, reading `z.v` through `x → y → z`

#### Scenario: A candidate reading a dimension around the closest one is a tie

- **WHEN** `orders → customers` and `orders → stores` are many-to-one, `accounts → customers` is
  one-to-one, a second relationship `accounts → customers` (`referrer`) is many-to-one,
  `accounts → stores` is many-to-one, and a query without `population` has
  `dimensions=[customers.name, stores.name]`
- **THEN** the dimension anchor is undefined and the query fails closed naming `customers` and
  `orders`: `accounts` is no candidate, because its two relationships to `customers` make
  `customers.name` ambiguous from it; `orders` determines `customers` but reads `stores.name` by
  its own relationship, not through `customers`; `population="customers"` pairs each customer with
  its account's store and `population="orders"` with the stores of its orders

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
  under every conformance; `b` is not chosen

#### Scenario: Ossie settles a tie between candidates

- **WHEN** `a → b`, `c → a` and `c → b` are many-to-one, `c`'s primary key is `a_id` so `a` and
  `c` each determine the other, and a query without `population` has
  `dimensions=[a.b_id, c.b_id]` and no metrics
- **THEN** the dimension anchor is `c`, the only dimension dataset that reaches the other along
  Ossie steps, and the query executes from it under every conformance

#### Scenario: Several anchors Ossie qualifies leave native rules in charge

- **WHEN** two or more datasets of the determination items each reach every other's dataset along
  Ossie steps
- **THEN** Ossie precedence does not apply and the dimension anchor is the closest viable candidate
  per the rule above

#### Scenario: Two candidates neither of which determines the other leave the anchor undefined

- **WHEN** `a → x`, `a → y`, `b → p → x` and `b → q → y` are many-to-one, `a` holds the pairs
  (x1, y1) and (x2, y2) and `b` the pair (x1, y2), and a query without `population` has
  `dimensions=[x.v, y.w]` and no metrics, then instead the computed dimension `x.v || '-' || y.w`
- **THEN** both fail with the population-inference tie error naming `a` and `b`, though `a` reaches
  the dimensions in fewer hops; with `population="a"` they answer x1–y1 and x2–y2, with
  `population="b"` x1–y2

#### Scenario: An unknown-cardinality hop orders candidates by association

- **WHEN** `customers → regions` is many-to-one, `orders` joins `customers` by a relationship with no
  declared cardinality and no covering unique key, and a query without `population` has
  `dimensions=[customers.regions.name]` and no metrics
- **THEN** the dimension anchor is `customers`: `orders` determines `customers` by association, so
  it is not closest

### Requirement: Inference fails closed

A query omitting `population` SHALL raise a typed population-inference error — with a stable
message prefix and the reason, candidates, and datasources in its payload — when it needs an
undefined dimension anchor: several closest viable candidates (the tie reason, naming each), members
linked by more than one join path (the ambiguous-linkage reason, listing the paths and advising to
spell a member along the intended route), or a determination item's join path is
ambiguous from every otherwise-viable candidate. A query needs its dimension anchor
when it has no metrics, when a metric has no full-grain aggregate operand, or when it lists raw
rows. A query whose every metric has a full-grain operand SHALL execute whatever its dimension
anchor, reporting `population` as `null` when that anchor is undefined. Datasource scoping finding
zero or several candidate datasources SHALL fail closed (named). A query with metrics and no
dimensions SHALL NOT raise an error for lack of determination items: its rows are the unit. A
query whose only dimensions are on the spine SHALL NOT raise the nothing-to-infer error: its P is
the one-row unit. A stage query omitting `population` whose dimensions, filters or metrics are anchored at sibling
stage names SHALL fail closed with a diagnostic naming the sibling. A stored stage that omits
`population` SHALL be inferred by the same rule whenever it runs, and SHALL fail closed the same way.

#### Scenario: Tie names the candidates

- **WHEN** two viable candidates are each closest — neither determines the other, or each
  determines the other — and the query has no metrics
- **THEN** the error names both and asks for an explicit `population`

#### Scenario: An ambiguous linkage lists its paths

- **WHEN** over the store variant of the linkage seed a query without `population` groups by
  `orders.id` and `supplies.id`
- **THEN** the error's reason is the ambiguous linkage, it lists both paths, and it advises spelling a
  member along the intended route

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

- **WHEN** a query without `population` has dimensions with several closest candidates, and only
  metrics whose homes determine every dimension
- **THEN** it executes, its rows are the metrics' cells, and it reports `population` `null`

#### Scenario: A stored unpinned stage with a tie fails closed when run

- **WHEN** a stored query-backed model whose stage omits `population` without
  `population_inferred` groups by `x.v` and `y.w`, which `a` and `b` each determine while neither
  determines the other, runs by name
- **THEN** it fails with the population-inference tie error naming `a` and `b`; with the stage
  naming `population: "a"` it runs

### Requirement: Root recommendation follows the population rule

`recommend_population` SHALL classify each resolved item by entity type: columns
are determination items (determined from a candidate); saved measures,
aggregation-suffixed items and row counts `count(<dataset>.*)` are attachments
requiring reachability only and reported as such, a row count being an attachment
on its anchor. An unqualified `count(*)` SHALL be refused with the typed error of
`queries/references` › A row count names its dataset, and a bare name with the
unknown-metric error, each suggesting the qualified spellings. Selection SHALL use
the same rule as the dimension anchor — Ossie precedence, then the closest valid root — so the two
surfaces cannot disagree whenever the anchor is a single dataset: a column item is determined
from a candidate exactly when the dimension-anchor probe finds it viable from that
candidate. Several closest valid roots SHALL recommend no root, keeping the coverage output. Only
when no candidate is viable and an item's probe failed solely because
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

#### Scenario: Two non-comparable candidates recommend no root

- **WHEN** over the schema of › Two candidates neither of which determines the other leave the anchor
  undefined `recommend_population` is given `x.v` and `y.w`, once without and once with
  `root_hint: b`
- **THEN** without the hint no root is recommended and the coverage output is kept; with it the root
  is `b`

#### Scenario: Recommendation follows Ossie precedence

- **WHEN** over the schema of › Ossie's anchor takes precedence over fewer hops
  `recommend_population` is given `a.id` and `b.name`
- **THEN** the root is `a`, the dimension anchor the same items infer

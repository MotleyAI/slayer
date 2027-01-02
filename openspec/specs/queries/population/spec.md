# queries/population Specification

## Purpose
The query population — the quantifier deciding which dimension combinations exist as
result rows: its explicit declaration via `population`, the dimension-determined
inference default when it is omitted, the fail-closed ambiguity rules, response
reporting, and the aligned root-recommendation surface.

## Requirements

### Requirement: Population may be omitted

`SlayerQuery.population` SHALL be optional. A query naming it — as a stored model or stage name,
with or without `extensions` — is **anchored**: it SHALL return the rows it returned before the
row-supply rule, one per combination of dimension values among the population's row-filtered rows.
The population SHALL decide only those rows: each aggregate SHALL bind from its own anchor and be
computed at its home (`queries/semantics` › An aggregation binds from its own anchor), reading its
grain dimensions and filters from that home (`queries/references`), and SHALL meet the rows only on
grain values — so the population never needs a route to a home, and a restriction of the population
(its model filters, a restricting stage) narrows a home only where the home reads the population on
its own paths. The named population MAY be a bridge model owning none of the queried items. A query
omitting it is **inferred**: its rows SHALL be its row supply ("Rows of an
inferred query are the row supply"). `population_inferred: true` beside a named `population`
SHALL make the query inferred with that dataset as its dimension anchor; `population_inferred:
true` without `population` SHALL fail with a typed validation error.

#### Scenario: Explicit population unchanged

- **WHEN** a query names `population` explicitly
- **THEN** it returns the rows it returned before the row-supply rule, each value equals that
  aggregate's value at its home on the row's grain values, and no inference runs

#### Scenario: A named population never routes to a home

- **WHEN** `orders → customers → regions`, `regions → managers` and `orders → managers` are
  many-to-one, and a query with `population: "regions"` groups by `regions.name` and measures
  `orders.total_revenue`
- **THEN** it returns North 150 and South 300, each order reaching its region through `customers`,
  though `regions` reaches `orders` by two routes neither of which is to-one

#### Scenario: A restricted population narrows a home only on the home's own paths

- **WHEN** `customers` carries the model filter `segment = 'retail'`, and a query with
  `population: "customers"` measures `sum(orders.amount)`, once grouped by `orders.status` and once
  by `customers.region`, over the seed of "Rows of an inferred query are the row supply"
- **THEN** by `orders.status` the rows are completed 150, open 500 and NULL with NULL — every order
  counts, its home reading no customer, and C4, which has no order, keeps the NULL-status row; by `customers.region` the rows are EAST 300, NORTH NULL and
  WEST 300 — the corporate customer's order reaches no region and lands in the NULL tuple, which is
  no row

#### Scenario: Omitted population infers

- **WHEN** a query omits `population`
- **THEN** its rows are its row supply and its dimension anchor is inferred from its dimensions

#### Scenario: A pinned anchor keeps the rows inferred

- **WHEN** a query has `population: "customers"`, `population_inferred: true`, the dimension
  `customers.region` and the metric `orders.total_revenue`, over the seed of "Rows of an inferred
  query are the row supply"
- **THEN** the rows are EAST 350 and WEST 300, exactly as the same query without `population`

#### Scenario: The inferred marker needs a population

- **WHEN** a query sets `population_inferred: true` without `population`
- **THEN** it fails with a typed validation error naming `population_inferred`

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
stage names, or reach a sibling stage by a hop (`queries/references` › A query reference is anchored at its first
segment), SHALL be inferred as any root-less query is, each such sibling standing in as the dataset its schema
defines (`queries/multi-stage` › A stage is read as the dataset its schema defines): its output columns, its grain
as a key, its inherited stage edges, and the relationships the query's `extensions` give it; a sibling read outside
the dimensions SHALL NOT anchor the rows (› A sibling stage read outside the dimensions never anchors the rows). A
stored query-backed model SHALL stand in the same way: its stored fields, its saved relationships, and the edges its
final stage inherits. A sibling stage at which no item of the query anchors SHALL NOT be a candidate. A stored stage
that omits `population` SHALL be inferred by the same rule whenever it runs, and SHALL fail closed the same way.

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

- **WHEN** a query list holds stages `carriers` (distinct carrier codes), `names` (code and name) and `operated`
  (flight id and carrier code), and a final query omitting `population` with dimension `names.v`, metric
  `count(operated.r0)` and extension relationships `carriers → names` and `operated → carriers`, both declared to-one
- **THEN** it returns the rows the same query over the datasets returns (`American 4`, `Delta 2`, no row for the
  carrier with no flight), and reports the inferred population by the stage's name

#### Scenario: A time dimension or a partition key on a sibling is a dimension

- **WHEN** a stage omitting `population` has a time dimension on a sibling stage's column, or a computed
  dimension `sum(orders.amount, partition_by=[isl.code])` whose partition key reads the sibling `isl`
- **THEN** each is inferred with the sibling standing in as a dataset, returning the rows, population and warnings
  the same query over a stored dataset holding the sibling's rows returns

#### Scenario: A hop into a sibling stage without a population

- **WHEN** a stage in a multi-stage query omits `population` and a dimension, time dimension or partition key reaches
  the sibling stage `sx` by the hop `a.sx`
- **THEN** it is inferred over `a`, with the outcome the same stage with `population: a` has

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

#### Scenario: A sibling grouped by an edge's key ties with its target

- **WHEN** a stage `s1` groups `orders` by `customer_id` only, and a query without `population` reads `s1.customer_id` and `customers.region`
- **THEN** it is refused with the tie error naming `s1` and `customers`, since the edge `s1` inherits to `customers` is one-to-one; with `population: "s1"` it runs

### Requirement: Datasource scoping for root-less queries

For a query omitting `population`, the candidate datasources SHALL be those
containing every referenced anchor name that matches a saved model — the anchors of its
dimensions, field-typed filters and metrics, a saved metric counted by the datasets its
definition reads; an explicit execution-level datasource argument SHALL pin scoping to that
datasource before anchor voting. A filter reference that resolves to a saved measure —
including one reached through a named join — SHALL NOT contribute an anchor through the filter
to datasource scoping. A reference anchored at a sibling stage SHALL scope by the datasets that
sibling reads, never by a stored dataset sharing the sibling's name. Exactly one candidate datasource
SHALL remain, else inference fails closed naming them.

#### Scenario: Anchor intersection resolves the datasource

- **WHEN** the referenced model names all exist together in exactly one datasource
- **THEN** inference proceeds within that datasource

#### Scenario: Ambiguous datasources fail closed

- **WHEN** two datasources both contain every referenced model name and no
  datasource argument is given
- **THEN** the error names both datasources

#### Scenario: Saved-measure filter does not steer datasource scoping

- **WHEN** a rootless query's only reference to a foreign model is a filter that
  resolves to a saved measure reached via a named join
- **THEN** that reference contributes no anchor and datasource scoping is the same
  as without the filter

#### Scenario: Saved-measure name colliding with a sibling stage

- **WHEN** a stage query omitting `population` has a filter resolving to a saved
  measure whose model name equals a sibling stage's name, and its dimensions are
  anchored elsewhere
- **THEN** the sibling-stage diagnostic is not raised; inference proceeds from the
  dimensions' anchors

#### Scenario: A stage naming only siblings takes their datasource

- **WHEN** several datasources exist, sibling stage `s` names `population: customers`, a dataset of
  exactly one of them, and a stage omitting `population` has no dimensions and the one metric
  `count(s.*)`, with no datasource argument
- **THEN** it runs in that datasource and returns one row

#### Scenario: A measures-only query scopes by its metrics

- **WHEN** a query without `population` and without dimensions measures `orders.total_revenue`,
  and `orders` exists in exactly one datasource
- **THEN** it runs in that datasource

#### Scenario: Metric homes in two datasources fail closed

- **WHEN** a query without `population` measures `orders.total_revenue` and `count(events.*)`,
  and no datasource holds both `orders` and `events`
- **THEN** it fails closed naming the datasources involved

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

### Requirement: Root-less queries reach every query surface

The REST query endpoint and the MCP query tool SHALL accept a query without
`population` and run inference end to end.

#### Scenario: REST rootless query

- **WHEN** a REST query body omits `population`
- **THEN** the query executes and the response reports the inferred population

#### Scenario: MCP rootless query

- **WHEN** the MCP query tool is called without `population`
- **THEN** the query executes and the response reports the inferred population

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

### Requirement: A population is named, and typed at construction

A query's `population` SHALL accept exactly two forms — a saved model or stage name (a string), or a joined relation
(`queries/joined-relations` › A population may be a joined relation) — or be omitted, and SHALL be validated when the
query is constructed, before any engine resolution. An object carrying `alias`, or a `joins` list whose every entry
carries `type` (an empty list included), is a joined relation; an object whose `joins` entries are relationships is a
legacy root extension, and a `joins` list mixing the two SHALL be rejected naming the entry. Any
other object without `source_name` SHALL be rejected at construction with an error stating that inline models are not
accepted and that `population` names a stored model or stage, or joins them, with `extensions` for query-local measures
and joins. Any other object carrying `source_name` is a legacy root extension: it SHALL be converted into `extensions`
as the `queries/extensions` capability specifies. Any other value SHALL be rejected at construction. Validation errors
SHALL name the offending keys of the form the object was classified as. The query's JSON schema SHALL describe
`population` as a string, a joined relation, or null.

#### Scenario: Extension object validates as a typed extension

- **WHEN** a query is constructed without a version with `population` =
  `{"dataset": "orders", "metrics": [{"name": "double_amount", "expression": "sum(amount * 2)"}]}`
- **THEN** the query's `population` is `orders`, its `extensions` hold one typed extension
  of `orders` whose `metrics` are typed objects, and the query executes exactly as before

#### Scenario: Joined relation validates as a typed joined relation

- **WHEN** a query is constructed with `population` =
  `{"dataset": "orders", "alias": "o", "joins": [{"type": "left", "dataset": "customers", "alias": "c", "on": "o.customer_id = c.id"}]}`
- **THEN** the query's `population` is a typed joined relation of `orders` as `o` and `customers` as `c`, it carries no
  extension, and no deprecation warning is emitted

#### Scenario: Inline model object is rejected

- **WHEN** a query is constructed with `population` =
  `{"name": "ad_hoc", "sql_table": "things", "data_source": "ds", "fields": [...]}`, as a
  dict or as a `SlayerDataset` instance, directly, via REST or via the MCP query tool
- **THEN** construction fails with the inline-model error, and nothing executes

#### Scenario: Copies keep the name form

- **WHEN** a query is copied (without re-validation) with a replacement `population` string
- **THEN** `population_name` follows the replacement

#### Scenario: Unknown extension key is rejected

- **WHEN** a query is constructed with an extension
  `{"dataset": "orders", "filters": ["subtotal > tax_paid * 5"]}`, in `extensions` or
  in the legacy `population` form
- **THEN** construction fails with a validation error naming `filters` as an unexpected
  key, and nothing is silently dropped

#### Scenario: Object with source_name plus model keys is an extension, never a model

- **WHEN** a query is constructed with `population` =
  `{"dataset": "orders", "name": "x", "sql_table": "t", "data_source": "ds"}`
- **THEN** construction fails with a validation error naming `name`, `sql_table`, and
  `data_source` as unexpected extension keys

#### Scenario: Joined relation with an unknown key is rejected

- **WHEN** a query is constructed with `population` =
  `{"dataset": "orders", "joins": [], "metrics": [{"name": "m", "expression": "sum(amount)"}]}`
- **THEN** construction fails with a validation error naming `metrics` as an unexpected joined-relation key

#### Scenario: Non-spec value is rejected

- **WHEN** a query is constructed with `population` = `42` or `[1, 2]`
- **THEN** construction fails with a validation error

#### Scenario: Legacy inline shapes still migrate before validation

- **WHEN** a stored version-1 query carries an extension object spelled with `dimensions`
  (the pre-v2 key), directly or inside a stored query-backed model's stages
- **THEN** the migrations rewrite it to `columns`, move it into `extensions`, and inline its
  columns as `models/stored-upgrade` › Stored extension columns are inlined specifies, and
  the query validates with a typed extension

#### Scenario: Typed spec round-trips through serialization

- **WHEN** a query holding extensions, or a joined-relation population, is dumped (python or JSON mode) and validated
  again
- **THEN** the result equals the original; dumping with none-valued fields excluded adds
  no null-valued keys, and an extension or joined relation carrying only non-defaulted values dumps back to
  exactly the object the author supplied

#### Scenario: Schema advertises a name or null

- **WHEN** the query's JSON schema is generated
- **THEN** `population` is described as a string, a joined relation, or null, with no `SlayerDataset`
  reference, `extensions` as a list of `DatasetExtension` references — and the MCP query tool's
  input schema carries the same definitions

#### Scenario: REST body rejects a malformed spec at validation

- **WHEN** `POST /query` carries a `population` that is neither a name, a joined relation nor a legacy
  extension, or an extension with an unknown key
- **THEN** the request is rejected with HTTP 422 by body validation, before the query
  reaches the engine; an inline-model body is rejected the same way, and well-formed
  extension and joined-relation bodies still execute

### Requirement: Rows of an inferred query are the row supply

A query omitting `population` SHALL list its **row supply**, before measure-typed filters,
`order` and `limit`. An aggregate grouped by the query's dimensions whose home determines or
associates each of them over a join path is **full-grain**; it supplies its cells — the dimension
tuples its filtered home rows reach along the home's own null-extending paths, so a home row with
no related row lands in the NULL tuple. Any other aggregate (an explicit `partition_by=`, a ranked
aggregation whose grain drops its ranking key, an aggregate homed on an unrelated dataset, whose
cell is the one empty tuple, or one that falls back
to broadcast) has cells on a coarser grain; they SHALL extend to the cells of the dimension anchor
agreeing with them there. A metric SHALL supply the union of its full-grain aggregate operands'
cells, through combinations and transforms, and with none, the union of its operands' extended
cells. A second-order aggregation (`queries/semantics` › Second-order aggregation over attached
values) SHALL supply its operand's rows, read on the query's dimensions. Its operand's rows are
this same row supply taken at the operand's union grain: the union of the cells of every
constituent typed at that grain, a transform or second-order constituent contributing its own
operand's rows by this same rule, and, when no constituent is typed at it, the union, over its
constituents, of the cells of that grain's dimension anchor agreeing with the constituent's cells
— never one constituent's home alone, never only the cells agreeing with every constituent, and
never depending on the order its source writes them in; a constituent coarser than that union
grain SHALL supply none beside one typed at it. A second-order aggregation whose operand's union
grain is the query's dimensions SHALL return exactly the rows of its operand written as a metric,
and report the same `row_sources`. A reference to a saved metric SHALL supply the rows of its
formula written out, wherever in a metric it is written. The rows
SHALL be the NULL-safe union of every metric's
supply; with no metrics, the
dimension anchor's cells (the rows of the query anchored at that dataset); with no dimensions,
exactly one row. The query's metrics SHALL define the row supply: an aggregate in a filter, an
order entry or a computed dimension SHALL read the rows it defines — the dimension anchor's cells
when there are no metrics — and SHALL add none. An unwindowed `first` / `last` SHALL supply the same
cells as `sum` over the same home and dimensions. A windowed aggregate SHALL supply the same cells
as the same aggregate without `window=` over the same home and dimensions; its value in every row
SHALL depend only on that row's cell, never on the dataset hosting the query or on the sibling
metrics. Each term SHALL attach to the rows on its own grain, a cell it lacks taking its
empty value. Field filters SHALL restrict every supply before its tuples are taken and SHALL NEVER
choose the dimension anchor or a supply. Rows a row-level security policy or a model filter
removes SHALL NOT exist for any of this: a home row reaching only such a row lands in the NULL
tuple. Spine queries are governed by `queries/time-spine` and keep `time_spine × P`.

Scenario seed data (Ossie Layer 3 Appendix B), executed on SQLite and DuckDB: `customers(customer_id
PK, region, segment)` C1 EAST retail, C2 EAST corporate, C3 WEST retail, C4 NORTH retail;
`orders(order_id PK, customer_id, amount, status)` O1 C1 100 completed, O2 C1 200 open, O3 C2 50
completed, O4 C3 300 open; `returns(return_id PK, customer_id, amount)` R1 C1 25, R2 C4 10;
`visits(visit_id PK, customer_id)` V1 C4, V2 C4, V3 C3; `orders`, `returns` and `visits` each
joined many-to-one to `customers`; `tickets(ticket_id PK)` T1, T2, T3 with no join path to any of
them. The **orphan variant** adds order O5 C9 70 open. Saved metrics `customers.customer_count =
count(*)`, `orders.total_revenue = sum(amount)`, `returns.total_returns = sum(amount)`,
`visits.visit_count = count(*)`, `tickets.ticket_count = count(*)`. No query below names
`population`.

The **association seed**, executed on SQLite and DuckDB: `customers(id, name, credit, signup_at)`
Ann 50 2024-03-01, Bob 70 2024-02-01, Cy 60 2024-01-15, Eve NULL 2024-04-01, Fay 25 2024-05-01;
`orders(id, customer_id, status, amount, ordered_at)` 1 Ann open 30 2024-03-01, 2 Bob paid 5
2024-02-01, 3 Cy open 60 2024-04-01, 4 Cy paid 8 2024-01-10, joined many-to-one to `customers`;
`order_items(id, order_id, product_id, qty)` items of orders 1 (P1), 2 (P2) and 4 (P2), joined
many-to-one to `orders` and to `products(id, category)` P1 food, P2 toys, P5 books. Eve and Fay
have no orders; order 3 has no items. A `window='60d'` frame of a month bucket holds the rows whose
time lies in `[bucket_end − 60 days, bucket_end)`.

#### Scenario: A dimension value no metric reaches is not a row

- **WHEN** a query groups by `customers.region` and measures `orders.total_revenue`, and another
  measures `returns.total_returns`
- **THEN** the first returns EAST 350 and WEST 300; the second EAST 25 and NORTH 10

#### Scenario: An orphan home row lands in the NULL tuple

- **WHEN** over the orphan variant a query groups by `customers.region` and measures
  `orders.total_revenue`, once with no filter and once with the filter `orders.amount > 60`
- **THEN** the first returns EAST 350, WEST 300 and NULL 70; the second EAST 300, WEST 300 and
  NULL 70, keyed `customers.region` and `orders.total_revenue` in both

#### Scenario: Two metrics union their rows

- **WHEN** a query groups by `customers.region` and measures `orders.total_revenue` and
  `returns.total_returns`
- **THEN** the rows are EAST (350, 25), WEST (300, NULL) and NORTH (NULL, 10)

#### Scenario: A count reads 0 on a row another metric supplies

- **WHEN** a query groups by `customers.region` and measures `orders.total_revenue` and
  `visits.visit_count`
- **THEN** the rows are EAST (350, 0), WEST (300, 1) and NORTH (NULL, 2)

#### Scenario: A metrics-only query returns one row

- **WHEN** a query measures `sum(orders.amount) / count_distinct(customers.customer_id)`; another
  measures `orders.total_revenue` and `tickets.ticket_count`; another measures
  `orders.total_revenue` with the filter `1 = 0`
- **THEN** the first returns one row 162.5 (180 over the orphan variant); the second one row
  (650, 3); the third one row NULL

#### Scenario: Dimension-only rows come from the anchor

- **WHEN** a query groups by `customers.region` with no metrics, once with no filter and once
  with the filter `orders.amount > 100`
- **THEN** the first returns EAST, WEST and NORTH; the second EAST and WEST, keyed
  `customers.region`, the customers restricted by association

#### Scenario: Only metrics supply rows

- **WHEN** a query groups by `customers.region` and measures `orders.total_revenue`, in turn with
  the measure-typed filter `sum(returns.amount) >= 0 or orders.total_revenue > 0`, with an order
  entry on `sum(returns.amount)`, and with the computed dimension `case when sum(returns.amount,
  partition_by=[customers.region]) > 0 then 'y' else 'n' end`
- **THEN** every result's regions are EAST and WEST: NORTH, which only `returns` reaches, is not a
  row

#### Scenario: A filter aggregate with no metrics reads the anchor's cells

- **WHEN** a query groups by `customers.region` with no metrics and the filter
  `sum(orders.amount) > 0`
- **THEN** the rows are EAST and WEST: the filter reads the dimension anchor's cells EAST, WEST
  and NORTH and removes NORTH, whose sum is NULL

#### Scenario: A filter never brings rows back

- **WHEN** a query groups by `customers.region` and measures `orders.total_revenue` with the
  filter `orders.amount > 100`, and again with `orders.order_id` as a second dimension
- **THEN** the first returns EAST 200 and WEST 300; the second (O2, EAST) and (O4, WEST); and with
  the filter `1 = 0` the grouped query returns no rows

#### Scenario: A filter restricts every home

- **WHEN** a query groups by `customers.region`, measures `orders.total_revenue` and
  `returns.total_returns`, and filters `orders.amount > 100`
- **THEN** the rows are EAST (200, 25) and WEST (300, NULL), the returns restricted to customers
  with such an order, with a `semi_join_pushed` warning naming `returns.total_returns`

#### Scenario: A cross-dataset filter

- **WHEN** a query groups by `customers.region`, measures `orders.total_revenue` and filters
  `orders.status = 'completed' and customers.region = 'EAST'`
- **THEN** the only row is EAST 150

#### Scenario: An unrelated metric supplies the anchor's cells

- **WHEN** a query groups by `customers.region` and measures `orders.total_revenue` and
  `tickets.ticket_count`
- **THEN** the rows are EAST (350, 3), WEST (300, 3) and NORTH (NULL, 3), with `associated` and
  `unrelated_dataset` warnings naming `tickets.ticket_count`

#### Scenario: An associated metric supplies the tuples its home rows reach

- **WHEN** a query groups by `orders.status` and measures `customers.customer_count`
- **THEN** the rows are completed 2, open 2 and NULL 1 (C4 has no orders), with an `associated`
  warning

#### Scenario: A partitioned metric supplies its own cells extended by the anchor

- **WHEN** a query groups by `customers.region` and `customers.segment` and measures
  `sum(orders.amount, partition_by=[customers.region])`
- **THEN** the rows are (EAST, retail) 350, (EAST, corporate) 350 and (WEST, retail) 300; NORTH,
  which no order reaches, is not a row

#### Scenario: A filtered-out dimension row does not exist

- **WHEN** `customers` carries the model filter `region <> 'WEST'`, and separately a row-level
  security policy hides C3, and a query groups by `customers.region` and measures
  `orders.total_revenue`
- **THEN** in both cases the rows are EAST 350 and NULL 300: O4, whose customer does not exist for
  the query, lands in the NULL tuple

#### Scenario: Ossie's home routing answers a query the population could not route

- **WHEN** `orders → customers → regions`, `regions → managers` and `orders → managers` are
  many-to-one, and a query groups by `regions.name` and measures `orders.total_revenue`
- **THEN** it executes, each order reaching its region through `customers`, never refused as
  ambiguous

#### Scenario: Producer forms supply rows alike

- **WHEN** a query groups by `customers.region` and measures `returns.total_returns` beside, in
  turn, a ranked aggregate `last(orders.amount, orders.order_id)`, a windowed aggregate, a
  time-shifted transform, a second-order aggregate, an aggregate over a list child, and an
  aggregate homed on a keyless dataset, each over the orphan variant
- **THEN** every result's rows are the union of both metrics' supplies, the orphan landing in the
  NULL tuple where its metric is full-grain, and each value equals the value of that metric alone
  in its own rows

#### Scenario: An absent cell and an all-NULL cell are alike

- **WHEN** a query groups by `customers.region`, measures `orders.total_revenue` and
  `sum(returns.amount)`, and filters `sum(returns.amount) is null`, with one customer's only
  return carrying a NULL amount
- **THEN** a region whose returns are all NULL and a region with no returns both survive the
  filter, with the same NULL value

#### Scenario: Key types agree across row sources

- **WHEN** a query whose rows union several homes groups by a nullable decimal, a timestamp and a
  text dimension, one home supplying only NULL tuples
- **THEN** it executes on every dialect with each key column of one type

#### Scenario: An associated ranked metric supplies the tuples its home rows reach

- **WHEN** over the association seed a query groups by `orders.status` and measures
  `last(customers.credit, customers.signup_at)`, and another measures `sum(customers.credit)`
- **THEN** the first's rows are open 50, paid 70 and NULL 25 — the NULL row from the customers
  with no orders, Fay signing up latest — the same row set as the second's, on SQLite and DuckDB

#### Scenario: A ranked metric adds no row its home rows do not reach

- **WHEN** over the association seed a query groups by `products.category` and measures
  `last(orders.amount)`, and another measures `sum(orders.amount)`
- **THEN** the first's rows are food 30, toys 5 and NULL 60, with no `books` row, the same row
  set as the second's, on SQLite and DuckDB

#### Scenario: A windowed metric supplies the cells of its unwindowed twin

- **WHEN** over the association seed a query groups by `products.category` and the month of
  `orders.ordered_at` and measures `sum(customers.credit, window='60d')`, another measures
  `count(customers.*, window='60d')`, and another `sum(customers.credit)`
- **THEN** the first returns (food, March) 50, (toys, January) 60, (toys, February) 130, (NULL,
  April) 60 and (NULL, NULL) NULL; the second reads 0 in (NULL, NULL), whose frame is empty; and
  the third returns the same five rows with 50, 60, 70, 60 and 25

#### Scenario: A windowed value is the same whatever hosts the query

- **WHEN** over the association seed a query groups by `orders.status` and the month of
  `customers.signup_at` and measures `count(customers.*)` and `count(customers.*,
  window='60d')`, alone and beside `sum(orders.amount)`, and again naming `population:
  customers`
- **THEN** in every case both metrics read 1 in the (NULL, April) and (NULL, May) cells (Eve and
  Fay, who have no orders), and each windowed value equals, cell by cell, its value in the query
  naming `population: customers`

#### Scenario: A windowed spine metric supplies its home's tuples

- **WHEN** over the association seed a query groups by `orders.status` and the month of
  `time_spine.timestamp` over January to June 2024 and measures only `count(customers.*,
  window='60d')`, and again naming `population: customers`
- **THEN** both return open, paid and NULL × January–June; NULL reads 1 in April and May and 0
  elsewhere, open 1 in January to March, paid 1, 2, 1 in January to March, and every other cell 0

#### Scenario: A second-order metric supplies every constituent's cells

- **WHEN** a query groups by `customers.region` and measures only
  `sum(coalesce(sum(returns.amount), 0) + count(orders.order_id))`, another only
  `sum(count(orders.order_id) + coalesce(sum(returns.amount), 0))`, and another only the operand
  `coalesce(sum(returns.amount), 0) + count(orders.order_id)`
- **THEN** all three return EAST 28, NORTH 10 and WEST 1 and report `row_sources`
  `["orders", "returns"]`, on SQLite and DuckDB — NORTH, which only `returns` reaches, and WEST,
  which only `orders` reaches, both rows whichever constituent is written first

#### Scenario: A nested or partitioned second-order metric supplies its constituents' cells

- **WHEN** a query groups by `customers.region` and measures only, in turn,
  `sum(sum(sum(returns.amount) + 0 * count(orders.order_id)))` and
  `sum(sum(returns.amount) + 0 * count(orders.order_id), partition_by=customers.region)`
- **THEN** each returns EAST 25, NORTH 10 and WEST NULL, the rows of
  `sum(returns.amount) + 0 * count(orders.order_id)` as a metric, on SQLite and DuckDB

#### Scenario: A coarser constituent of a second-order metric supplies no rows

- **WHEN** a query groups by `customers.region` and measures only
  `avg(sum(returns.amount) / sum(orders.amount, partition_by=[]))`
- **THEN** the rows are EAST 25/650 and NORTH 10/650 — WEST, which only the coarser constituent's
  home reaches, is not a row — on SQLite and DuckDB

#### Scenario: An operand with no full-grain constituent supplies the union of its extended cells

- **WHEN** with `A` = `sum(returns.amount, partition_by=[customers.region])` and `B` =
  `count(orders.order_id, partition_by=[customers.segment])`, a query groups by `customers.region`
  and `customers.segment` and measures only, in turn, `coalesce(A, 0) + coalesce(B, 0)`,
  `sum(coalesce(A, 0) + coalesce(B, 0))` and `sum(coalesce(B, 0) + coalesce(A, 0))`
- **THEN** all three return (EAST, corporate) 26, (EAST, retail) 28, (NORTH, retail) 13 and
  (WEST, retail) 3 and report `row_sources` `["customers"]`, on SQLite and DuckDB — (WEST, retail),
  which no return reaches, a row through `B` alone, whichever constituent is written first

#### Scenario: A finer operand's rows are read on the query's dimensions

- **WHEN** with `F` = `coalesce(sum(returns.amount, partition_by=[customers.customer_id]), 0) +
  coalesce(sum(returns.amount, partition_by=[customers.region]), 0)`, a query groups by
  `customers.region` and measures only, in turn, `sum(F)` and
  `sum(sum(F, partition_by=[customers.region]))`, and another groups by `customers.customer_id`
  and `customers.region` and measures only `F`
- **THEN** the first two return EAST 75 and NORTH 20, and the third (C1, EAST) 50, (C2, EAST) 25
  and (C4, NORTH) 20, each reporting `row_sources` `["customers"]`, on SQLite and DuckDB — C2,
  which only the region-grain constituent reaches, counts in EAST, and WEST, whose customer
  neither constituent reaches, is not a row

#### Scenario: A saved metric inside an aggregation supplies the rows of its formula

- **WHEN** the model-scoped metric `revenue_per_customer` is `sum(orders.amount) /
  count(distinct customers.customer_id)`, and a query groups by `customers.region` and measures
  only `max(revenue_per_customer)`, and another only `max(sum(orders.amount) /
  count(distinct customers.customer_id))`
- **THEN** both return EAST 175, NORTH NULL and WEST 300 and report the same `row_sources`, on
  SQLite and DuckDB — NORTH, whose customer has no orders, a row in both

### Requirement: A metric homed in one group of a product anchor broadcasts across the other groups

In a query omitting `population` whose dimension anchor is a product (Dimension-determined default) and whose
`to_many_handling` is not `error`, an aggregate
whose home reaches by a join path only the dimensions of one group, and the time spine through its own axis, SHALL
have its cells on those dimensions, and they SHALL extend to every cell of the dimension anchor agreeing with them
there (Rows of an inferred query are the row supply). A metric whose aggregates are all homed in one group SHALL
return the rows of the same query without the other groups' dimensions, each paired with every cell of the other
groups' anchors and carrying its value there. Under `error` the query SHALL fail as `queries/unrelated-datasets` ›
Product-anchor metrics resolve the other groups' dimensions per mode requires.
A re-aggregation with a `window=` of its own or a written `partition_by=` on it or on an aggregate in its operand,
and one whose operand reads more than one group, SHALL instead fail with `UnrelatedDatasetError` in every order of
the dimension groups (until DEV-2540).
The rows and values SHALL NOT depend
on the order in which the query
lists its dimension groups. A field filter reading one group SHALL restrict the homes of another group only as
`queries/unrelated-datasets` › Filters across a product hop are one-sided associations requires. A query naming
`population` SHALL keep refusing a dimension of a dataset no join path reaches from it
(`queries/unrelated-datasets` › Other row-level reads across a product hop fail closed).

The scenarios run on SQLite and DuckDB over the seed of Rows of an inferred query are the row supply, where
`tickets(ticket_id PK, priority)` holds T1 high, T2 low, T3 low. The **promos variant** adds
`promos(promo_id PK, channel)` P1 web, P2 store, with no join path to any other dataset. No query below names
`population` unless stated.

#### Scenario: A count homed in the first group broadcasts across the second

- **WHEN** a query groups by `customers.region` and `tickets.priority` and measures `customers.customer_count`
- **THEN** the rows are EAST 2, NORTH 1 and WEST 1, each once for `high` and once for `low`; the population is
  `customers × tickets` and the row sources are `customers` and `tickets`

#### Scenario: A metric reaching the first group through a join supplies only its own regions

- **WHEN** the query measures `sum(orders.amount)` instead
- **THEN** the rows are EAST 350 and WEST 300, each for `high` and for `low`, and there is no NORTH row

#### Scenario: The order of the dimension groups does not matter

- **WHEN** each of the two queries above lists `tickets.priority` before `customers.region`
- **THEN** it returns the same rows and values

#### Scenario: A product anchor on the spine keeps each home's buckets

- **WHEN** the queries above, and one measuring `customers.customer_count / orders.total_revenue`, add the time
  dimension `time_spine.timestamp` at month with `date_range: ["2025-01-01", "2025-02-28"]`
- **THEN** each returns the rows of the same query without `tickets.priority`, each paired with `high` and with
  `low` and carrying its value there: for `customers.customer_count` (EAST, January) 2, (EAST, February) 1,
  (WEST, January) 0 and (WEST, February) 1; for `sum(orders.amount)` (EAST, January) 150, (EAST, February) 200,
  (WEST, January) NULL and (WEST, February) 300

#### Scenario: Filters on either group

- **WHEN** the `customers.customer_count` query filters `tickets.priority = 'high'`, and separately
  `customers.segment = 'retail'`, and separately `tickets.priority = 'urgent'`
- **THEN** the first returns EAST 2, NORTH 1 and WEST 1, each for `high` only; the second EAST 1, NORTH 1 and
  WEST 1, each for `high` and for `low`; the third returns no rows

#### Scenario: Metrics of both groups, alone and combined

- **WHEN** the query measures `customers.customer_count` and `tickets.ticket_count`, and another measures
  `customers.customer_count / tickets.ticket_count`
- **THEN** the first returns each region's customer count beside each priority's ticket count (`high` 1, `low` 2)
  in all six rows; the second returns EAST `high` 2 and `low` 1, NORTH `high` 1 and `low` 0.5, WEST `high` 1 and
  `low` 0.5

#### Scenario: Three unconnected groups

- **WHEN** over the promos variant a query groups by `customers.region`, `tickets.priority` and `promos.channel` and
  measures `customers.customer_count`
- **THEN** the twelve rows pair every region with every priority and every channel, each carrying the region's count

#### Scenario: A named population still refuses the other group's dimension

- **WHEN** the first query names `population: customers`
- **THEN** it fails with the typed error naming `tickets`, `tickets.priority`, `customers` and the aggregate remedy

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

### Requirement: A sibling stage read outside the dimensions never anchors the rows

A stage omitting `population` SHALL read a sibling stage in a filter, a metric, an aggregate inside a
computed dimension, or an order entry without the sibling-stage refusal. Its rows SHALL be its row supply
(› Rows of an inferred query are the row supply), the sibling supplying, restricting and warning exactly as
a stored dataset with the same rows and relationships would: unrelated, its aggregate extends to the
dimension anchor's cells with the `unrelated_dataset` warning; reaching the dimensions over its inherited
edges, it supplies the cells its rows reach. With no dimensions the result SHALL be exactly one row
whatever the metrics read, and the rows and values SHALL NOT depend on the order the metrics are written
in. A first segment naming a sibling stage SHALL read the stage even when a stored dataset shares its
name. This SHALL hold alike for the final stage and a non-final one, for a spine query, in raw-row mode,
and for a saved query-backed dataset run by name, which SHALL return the rows of the same list run
directly.

Scenario stages, over the row-supply seed (› Rows of an inferred query are the row supply), executed on
SQLite and DuckDB. `isl` has `population: tickets` and the one dimension `upper(tickets.ticket_id)` aliased
`code`: its rows are T1, T2 and T3, and no relationship reaches it. `big` has `population: orders` and the
dimensions `orders.customer_id` and `orders.amount` aliased `amount`: it inherits `orders`' edge to
`customers`. The reading stage names no `population`.

#### Scenario: A filter on an unrelated sibling

- **WHEN** the reading stage groups by `customers.region` and measures `orders.total_revenue`, with the
  filter `isl.code = 'T1'`, and again with `isl.code = 'none'`
- **THEN** the first returns EAST 350 and WEST 300 with a `semi_join_pushed` warning and reports
  `population` `customers`; the second returns no rows

#### Scenario: A filter on a related sibling restricts by association

- **WHEN** the reading stage groups by `customers.region` and measures `returns.total_returns`, with the
  filter `big.amount > 100`
- **THEN** the only row is EAST 25: the returns of customers with such a `big` row

#### Scenario: A filter on a sibling with no metrics

- **WHEN** the reading stage groups by `customers.region` with no metrics and the filter `isl.code = 'T1'`,
  once grouped and once with `distinct_dimension_values: false`
- **THEN** the first returns EAST, WEST and NORTH; the second one row per customer, EAST twice

#### Scenario: A metric on an unrelated sibling supplies the anchor's cells

- **WHEN** the reading stage groups by `customers.region` and measures `orders.total_revenue` and
  `max(isl.code)`, and again `max(isl.code)` alone
- **THEN** the first returns EAST (350, T3), WEST (300, T3) and NORTH (NULL, T3); the second EAST, WEST
  and NORTH, each T3; both with an `unrelated_dataset` warning naming the sibling's metric

#### Scenario: A metric on a related sibling supplies the cells its rows reach

- **WHEN** the reading stage groups by `customers.region` and measures `returns.total_returns` and
  `max(big.amount)`
- **THEN** the rows are EAST (25, 200), WEST (NULL, 300) and NORTH (10, NULL), with `row_sources` `big`
  and `returns` and no `unrelated_dataset` warning

#### Scenario: No dimensions returns one row in any metric order

- **WHEN** the reading stage has no dimensions and measures, in turn, `max(isl.code)` alone;
  `max(isl.code)` then `orders.total_revenue`; `orders.total_revenue` then `max(isl.code)`; and
  `orders.total_revenue` with the filter `isl.code = 'T1'`
- **THEN** each returns exactly one row with `row_sources` `["unit"]` and `population` `null`: T3;
  (T3, 650); (650, T3); 650

#### Scenario: An aggregate over a sibling in a filter, an order entry or a computed dimension

- **WHEN** the reading stage groups by `customers.region` and measures `orders.total_revenue`, in turn with
  the filter `max(isl.code) > 'T0'`, with an order entry on `max(isl.code)`, and with the computed
  dimension `case when max(isl.code, partition_by=[customers.region]) > 'T0' then 'y' else 'n' end`
- **THEN** every result's regions are EAST and WEST: the sibling adds no row

#### Scenario: A sibling named like a stored dataset is read as the stage

- **WHEN** a sibling named `returns` has `population: tickets` and the dimension `upper(tickets.ticket_id)`
  aliased `code`, and the reading stage groups by `customers.region` and measures `orders.total_revenue`
  and `count(returns.*)`; and again measures `orders.total_revenue` with the filter `returns.amount > 1`
- **THEN** the first returns EAST (350, 3), WEST (300, 3) and NORTH (NULL, 3); the second is refused as an
  unknown reference of stage `returns`, never with a population-inference error

#### Scenario: A non-final stage reads a sibling

- **WHEN** a non-final stage `mid` names no `population`, groups by `customers.region` and measures
  `orders.total_revenue` aliased `rev` and `max(isl.code)`, and the final stage over `mid` measures
  `sum(mid.rev)` and `count(mid.*)`
- **THEN** the result is one row (650, 3)

#### Scenario: A spine stage reads a sibling

- **WHEN** the reading stage buckets `time_spine.timestamp` over a `date_range` and measures
  `orders.total_revenue`, once with the filter `isl.code = 'T1'` and once with the second metric
  `max(isl.code)`
- **THEN** neither is refused, each returns one row per bucket of the range, and each bucket's revenue
  equals that of the same stage without the sibling

#### Scenario: A saved list reads a sibling as the direct run does

- **WHEN** the lists of "No dimensions returns one row in any metric order" and of "A metric on an
  unrelated sibling supplies the anchor's cells" are each saved as a query-backed dataset and run by name
- **THEN** each save succeeds and each run returns the rows of the same list run directly

#### Scenario: The demo's island

- **WHEN** over the demo, stage `island` has `population: supplies` and the dimensions
  `upper(supplies.sku)` aliased `code` and `supplies.cost` aliased `cost`, and the final stage names no
  `population`, groups by `stores.name` and measures `count(orders.*)`, in turn with nothing else, with the
  filter `island.cost > 1`, with the second metric `max(island.cost)`, with that second metric and no
  dimensions, and with an order entry on `max(island.cost)`
- **THEN** none is refused; the first, second and fifth return the stores with orders, each with the count
  of the same query naming `population: orders`; the third returns every store, `max(island.cost)`
  repeated on each, with an `unrelated_dataset` warning; the fourth returns one row

### Requirement: An inferred query does not depend on which dataset hosts it

A query omitting `population` SHALL return the same rows, values, column names, warnings, reported
population and `row_sources` whichever of its datasets its statement is emitted from. Its metrics SHALL
NOT change how its dimensions, its field filters or its order keys are resolved: a dimension SHALL be
resolved from the query's dimension anchor, and each aggregation's home SHALL read the query's
references through that aggregation's own source (`queries/references`), back along the source's
written path. A reference in any position (a field filter, an order key, a computed dimension, a
window key) that the dimension anchor reaches by more than one path SHALL be refused as ambiguous only
when the anchor's own rows are read: when the anchor supplies cells (Rows of an inferred query are the
row supply) or an aggregation is homed on it. An error or a warning SHALL name a dimension as the
query writes it.

Scenario seed: the orphan variant of the seed of Rows of an inferred query are the row supply. The
**parallel variant** declares two many-to-one relationships from `orders` to `customers` on
`customer_id`, named `customer` and `buyer`. The **routing seed**, executed on SQLite and DuckDB:
`regions(region_id PK, name, manager_id)` r1 North m1, r2 South m2; `managers(manager_id PK, name)`
m1, m2; `customers(customer_id PK, region_id, segment)` C1 r1, C2 r1, C3 r2; `orders(order_id PK,
customer_id, manager_id, amount)` O1 C1 m2 100, O2 C2 m1 50, O3 C3 m1 300; `orders → customers →
regions`, `regions → managers` and `orders → managers` many-to-one; `orders.total_revenue =
sum(amount)`.

#### Scenario: A measure homed across one of two parallel relationships

- **WHEN** over the parallel variant a query without `population` groups by `orders.order_id` and
  measures `count(orders.customer.*)`
- **THEN** it returns O1 1, O2 1, O3 1, O4 1 and the NULL tuple 1 (customer C4, who has no order);
  order O5, whose customer does not exist, is not a row; and it reports `population` `orders` and
  `row_sources` `["customers"]`

#### Scenario: The same measure grouped by another field of the anchor

- **WHEN** over the parallel variant a query without `population` groups by `orders.status` and
  measures `count(orders.customer.*)`
- **THEN** it returns completed 2, open 2 and the NULL tuple 1

#### Scenario: A named population keeps its own rows

- **WHEN** the query of "A measure homed across one of two parallel relationships" names
  `population: "orders"`
- **THEN** it returns O1 1, O2 1, O3 1, O4 1 and O5 0

#### Scenario: A filter the anchor cannot route restricts the home

- **WHEN** over the routing seed a query without `population` groups by `regions.name`, measures
  `orders.total_revenue` and filters `orders.amount > 60`
- **THEN** it returns North 100 and South 300: `regions` reaches `orders` by two paths, but supplies
  no rows, and `orders` reads the filter on its own rows

#### Scenario: The same filter is refused when the anchor's rows are read

- **WHEN** over the routing seed a query without `population` groups by `regions.name`, measures
  `count(regions.*)` and filters `orders.amount > 60`
- **THEN** it is refused as ambiguous, naming `orders.amount` and both paths from `regions`

#### Scenario: Adding a metric never changes how a dimension resolves

- **WHEN** over the parallel variant a query without `population` groups by `orders.order_id` and
  measures `orders.total_revenue`, and another adds `count(orders.customer.*)` beside it
- **THEN** the first returns O1 100, O2 200, O3 50, O4 300 and O5 70; the second returns those rows
  with the same `orders.total_revenue` and counts 1, 1, 1, 1 and 0, plus the NULL tuple with
  `orders.total_revenue` NULL and count 1, and reports `row_sources` `["customers", "orders"]`

#### Scenario: A warning names the dimension as written

- **WHEN** the query of "A measure homed across one of two parallel relationships" runs
- **THEN** its association warning names the dimension `orders.order_id`

### Requirement: A filled dimension lists every value of its fill set as a row

A dimension written `fill(k, V)` or `fill(k)` (`fill(k)` ≡ `fill(k, k)`), in `dimensions` or as a `time_dimensions` field, SHALL be **filled**. Its fill set SHALL be taken as `queries/partitioned-aggregates` › A filled inner level crosses its fill set with the other keys' tuples takes it — the distinct non-NULL values of `V` over its dataset's rows that the field filters reading that dataset directly or over its to-one hops keep, spine bounds included, a filter on any other dataset never restricting it —, never by association and never from the query's measures. A query with filled dimensions SHALL return the rows `R ∪ F₁ × … × Fₙ × π(R)`: `R` the rows the same query returns with each filled dimension written as its `k` — under a named, inferred, spine (`time_spine × P`) or stage population alike —, `Fᵢ` the fill sets, and `π(R)` the distinct tuples of `R` over the other dimensions, the one empty tuple when there are none, even when `R` is empty. So a row whose `k` is NULL, or holds a value outside the fill set, SHALL keep its row, and an empty fill set SHALL add no row. A cell with no rows SHALL take each aggregation's empty value — 0 for the count family, `[]` for `collect`, NULL otherwise — and an expression SHALL be evaluated over the cell. Measure-typed filters, order, limit and offset SHALL apply to these rows; under a named population adding or removing a measure SHALL never change them; and a query that runs under `to_many_handling: error` SHALL return the same rows as under the default. A filled dimension SHALL be named, and referenced by filters and order, as its `k`; `fill` over a spine bucket SHALL be that bucket. The population SHALL be reported as each `fill(…)` as written, joined by ` × `, followed by ` × ` and `R`'s reported population, and `row_sources` SHALL add each fill set's dataset or stage. A saved query SHALL keep its filled dimensions as written and pin `R`'s population. Refused with a typed error before any SQL runs: a filled dimension in raw-row mode (`distinct_dimension_values: false`), the same `k` listed filled and unfilled, a `k` that is aggregate-valued or has no home dataset, and a `V` incomparable with `k`.

"The grid seed" uses `transitions` (id, region, tier_last_year, tier_this_year, amount): 1 N bronze bronze 10, 2 N bronze silver 25, 3 N bronze silver 15, 4 S silver gold 50, 5 S gold plat 100, 6 N plat gold 80, 7 S silver silver NULL; `nullable_events` (cat_a, cat_b, val): (NULL, X, 10), (A, Y, 20), (A, NULL, 30); and the spine seed of `queries/time-spine`, its orders carrying `channel` web, store and web, with a `calendar` dataset of one row per day from 2025-01-01. "The tier matrix" lists `fill(transitions.tier_last_year)` and `fill(transitions.tier_this_year)` and selects `count(transitions.*)`. Values are executed on SQLite, DuckDB and Postgres.

#### Scenario: The tier matrix
- **WHEN** the tier matrix runs, and then the same query with plain `transitions.tier_last_year` and `transitions.tier_this_year`
- **THEN** the first returns 16 rows — (bronze, silver) 2, (bronze, bronze), (silver, gold), (gold, plat), (plat, gold) and (silver, silver) 1, the ten other cells 0 — and the second only the 6 observed moves

#### Scenario: A filled dimension beside an unfilled one
- **WHEN** a query lists `transitions.region` and `fill(transitions.tier_this_year)` and selects `count(transitions.*)`
- **THEN** it returns 8 rows, regions N and S × the four tiers: N bronze 1, silver 2, gold 1, plat 0; S bronze 0, silver 1, gold 1, plat 1

#### Scenario: Values from another dataset
- **WHEN** on the spine seed a query lists `fill(orders.customer_id, customers.id)` and selects `count(orders.*)` and `sum(orders.amount)`
- **THEN** it returns customer 1 (2, 170), customer 2 (1, 50) and customer 3 (0, NULL)

#### Scenario: A value outside the fill set keeps its row
- **WHEN** a query list's stage `first` lists `customers.id` filtered to `customers.id = 1`, and the main query lists `fill(orders.customer_id, first.id)` and selects `count(orders.*)`
- **THEN** it returns customer 1 (2) and customer 2 (1)

#### Scenario: A NULL key keeps its own cell
- **WHEN** a query lists `fill(nullable_events.cat_a)` and `fill(nullable_events.cat_b)` and selects `sum(nullable_events.val)`
- **THEN** it returns (NULL, X) 10, (A, Y) 20, (A, NULL) 30 and the filled (A, X) NULL

#### Scenario: No matching row still lists the fill set
- **WHEN** the values-from-another-dataset query adds the filter `orders.amount > 1000`
- **THEN** it returns customers 1, 2 and 3, each with count 0 and sum NULL: the filter reads `orders`, never restricting the `customers` fill set

#### Scenario: A filter on the fill's dataset scopes it
- **WHEN** the tier matrix adds the filter `transitions.region = 'N'`
- **THEN** it returns 6 rows, {bronze, plat} × {bronze, silver, gold}: (bronze, bronze) 1, (bronze, silver) 2, (plat, gold) 1, the others 0

#### Scenario: Which filters restrict a fill set
- **WHEN** the values-from-another-dataset query runs once with `customers` carrying the dataset filter `region <> 'E'`, and once adding the query filter `orders.channel = 'web'`
- **THEN** the first returns customers 1 and 2 only, and the second returns customer 1 (2, 170), customer 2 (0, NULL) and customer 3 (0, NULL)

#### Scenario: An empty fill set adds nothing
- **WHEN** the stage `first` is filtered to `customers.id = 99` instead
- **THEN** the main query returns customer 1 (2) and customer 2 (1), the rows of `R`

#### Scenario: A measure filter removes the empty cells
- **WHEN** the tier matrix adds the filter `count(transitions.*) > 0`
- **THEN** it returns the 6 observed moves

#### Scenario: A computed key
- **WHEN** a query lists `fill(lower(transitions.region))` and `fill(transitions.tier_this_year)` and selects `count(transitions.*)`
- **THEN** it returns 8 rows, regions n and s × the four tiers, with the values of the filled-beside-unfilled query

#### Scenario: With the spine
- **WHEN** a query lists `fill(orders.customer_id, customers.id)` and the spine month with `date_range: ["2025-01-01", "2025-03-31"]` and selects `count(orders.*)` and `cumsum(count(orders.*))`
- **THEN** it returns 9 rows: customer 1 reads (1, 1), (1, 2), (0, 2), customer 2 (1, 1), (0, 1), (0, 1), customer 3 (0, 0) in every month; the population is reported `fill(orders.customer_id, customers.id) × time_spine × orders` and `row_sources` holds `orders` and `customers`

#### Scenario: Two filled dimensions with the spine
- **WHEN** a query lists `fill(orders.customer_id, customers.id)`, `fill(orders.channel)` and the spine month over Jan–Feb and selects `count(orders.*)`
- **THEN** it returns 12 rows, 3 customers × 2 channels × 2 months: (1, web, Jan), (2, store, Jan) and (1, web, Feb) count 1, every other row 0

#### Scenario: With a named population
- **WHEN** on the spine seed a query names `population: customers`, lists `customers.region` and `fill(orders.channel)` and selects `count(orders.*)`, then the same query without `population`, then the named query with `sum(orders.amount)` added
- **THEN** the first returns 7 rows — N web 2, N store 0, S web 0, S store 1, E web 0, E store 0, and E with NULL channel 0, the cell `R` holds for a customer without orders —, the second 4 rows with no region E, and the third the first's 7 rows

#### Scenario: Beside a product of unrelated groups
- **WHEN** a query over the grid seed and the spine seed's `customers` lists `transitions.region`, `customers.region` and `fill(transitions.tier_this_year)` and selects `count(transitions.*)`
- **THEN** it returns 24 rows, each of the 6 (transitions.region, customers.region) tuples × the four tiers, each carrying its (region, tier) count of the filled-beside-unfilled query

#### Scenario: A time bucket of the key
- **WHEN** a query lists `fill(date_trunc('month', orders.order_date), calendar.date)`, filtered to `calendar.date < '2025-04-01'`, and selects `count(orders.*)`; and another lists the time dimension `{"field": "fill(orders.order_date, calendar.date)", "granularity": "month"}` with the same filter and metric
- **THEN** both return January 2, February 1 and March 0

#### Scenario: A filled stage feeds the next stage
- **WHEN** a query list's stage `per_tier` lists `fill(transitions.tier_this_year)` and selects `count(transitions.*)` named `n`, and the main query over `per_tier` selects `count(*)` and `sum(per_tier.n)`
- **THEN** the main query reads 4 and 7

#### Scenario: Order and limit over the filled rows
- **WHEN** the tier matrix orders by `count(transitions.*)` descending, then `transitions.tier_last_year` and `transitions.tier_this_year` ascending, with `limit: 3`
- **THEN** it returns (bronze, silver) 2, (bronze, bronze) 1 and (gold, plat) 1

#### Scenario: The same rows under the error mode
- **WHEN** the tier matrix and the values-from-another-dataset query run with `to_many_handling` omitted and set to `error`
- **THEN** each returns the same rows and values in both runs

#### Scenario: A saved filled query
- **WHEN** the tier matrix is saved as a query-backed dataset and loaded again
- **THEN** its dimensions read `fill(transitions.tier_last_year)` and `fill(transitions.tier_this_year)`, its population is pinned as `transitions` with `population_inferred: true`, and it returns the same 16 rows

#### Scenario: Refused filled dimensions
- **WHEN** a query lists `fill(transitions.region)` with `distinct_dimension_values: false`; another lists both `transitions.region` and `fill(transitions.region)`; another lists `fill(count(transitions.*, partition_by=[transitions.region]))`; another `fill(1)`; and another `fill(orders.customer_id, calendar.date)`
- **THEN** each fails before any SQL runs with its typed error, the last naming both types

#### Scenario: A filled time dimension reads a dimension's alias
- **WHEN** a query whose population is `orders` aliased `o` `inner`-joined to `customers` aliased `c` on `c.id = o.customer_id` has the dimension `o.created_at` aliased `status`, the time dimension `fill(status)` at month, and measures `sum(o.discount)` aliased `amount`
- **THEN** it returns the rows of the same query with `fill(o.created_at)` in place of `fill(status)` — the unfilled query's rows plus each filled month — keyed `status`, `o.created_at` and `amount`

#### Scenario: A dimension alias spelled like a filled time dimension's field
- **WHEN** a query with `population: "orders"` has the dimension `orders.status` aliased `created_at`, the time dimension `fill(orders.created_at)` at month, and measures `sum(orders.discount)` aliased `amount`
- **THEN** it returns `R ∪ F × π(R)`: every status of `R` in every month with an order, keyed `created_at`, `orders.created_at` and `amount`

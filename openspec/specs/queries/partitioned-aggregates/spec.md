# queries/partitioned-aggregates Specification

## Purpose
Defines how `partition_by=` aggregations (measures computed at an explicitly declared grain, attached back to the query rows) compose with the rest of the query surface: `window=`, `first`/`last`, transforms, filters, ORDER BY, and other measure kinds.

## Requirements

### Requirement: Partitioned aggregate combined with window=
An aggregation SHALL accept `partition_by=` and `window=` together. The value is the rolling-window aggregate computed at the partition grain, evaluated per time bucket of the query's active time dimension, attached to every query row of the partition.

#### Scenario: Rolling total at a coarser grain
- WHEN a query selects dimensions `[region, city, date_trunc('month', ordered_at)]` and the measure `sum(revenue, partition_by=region, window='90d')`
- THEN every row carries the trailing-90-day region-wide revenue total as of that row's month, identical across cities of the same region and month, and adding the measure changes neither the row count nor any other column's values

#### Scenario: Requires a resolvable time dimension
- WHEN `window=` is combined with `partition_by=` in a query with no resolvable time dimension
- THEN the query fails with the same clear time-dimension resolution error that plain `window=` measures raise

### Requirement: Partitioned first and last aggregations
`first` and `last` aggregations SHALL accept `partition_by=`, returning the value at the earliest/latest ranking timestamp within the partition, attached to every query row of the partition without multiplying rows. An unwindowed one whose ranking key is an exact member of its `partition_by=` drops that key from its grain (`queries/semantics` › A ranked aggregation's grain drops its ranking key).

#### Scenario: Region-wide latest value on city rows
- WHEN a query selects dimensions `[region, city]` and the measure `last(price, partition_by=region)`
- THEN every city row of a region shows the price at the region's latest ranking timestamp, and the row count equals the same query without the measure

#### Scenario: Temporal partition keys do not hijack the ranking column
- WHEN the partition set contains a time-bucket dimension and the aggregation does not name an explicit ranking column
- THEN ranking still uses the model's resolved ranking time column, not the partition key

#### Scenario: A partition naming the ranking key drops it
- WHEN on the snapshot fixture of › Re-aggregation over ranked and windowed operands a query by `customer_id` and the raw `snapshot_date` selects `last(balance, snapshot_date, partition_by=[customer_id, snapshot_date])`
- THEN it equals `last(balance, snapshot_date, partition_by=customer_id)` — 160 on every row of customer 100, NULL on every row of customer 200 — with no warning

### Requirement: Partitioned aggregates nested inside transforms
A transform SHALL accept a partitioned aggregate as its input when used as a measure — rank-family transforms and temporal transforms (`time_shift`, `change`, `change_pct`, `lag`, `lead`, `cumsum`, `consecutive_periods`) alike, a temporal transform's operand grain containing the query's active time bucket (Axiom 11.3; otherwise it fails per `queries/type-errors` › The time-axis violation is a type error, not an unimplemented feature). The transform evaluates over its operand's domain — the attached aggregate's cells at its `partition_by=` grain, else at the query grain (Axiom 11.1; `queries/transforms` › Transforms evaluate over their operand's domain) — and the measure consumer broadcasts the result onto the query grain (Axiom 11.4); it MUST never fail with an internal error.

#### Scenario: Running total of partition-grain values
- WHEN a query selects dimensions `[region, city, date_trunc('month', ordered_at)]` and the measure `cumsum(sum(revenue, partition_by=[region, ordered_at]))`
- THEN the running total accumulates the region-month totals across months within each region (the operand's non-time grain), each `(region, city, month)` row carrying its region-month value, verified by executed values

#### Scenario: Ranking result rows by an attached total
- WHEN a query selects the measure `rank(sum(revenue, partition_by=region), direction='desc')`
- THEN the regions are ranked by their totals and each row carries its region's rank: `rank(sum(amount, partition_by=region))` over the `sales` fixture by `[region, city]` reads ranks 1 to 4 over the four regions with a total, Void's all-NULL total ranking NULL, never ranks over the city rows

#### Scenario: Change over a partitioned aggregate executes
- WHEN a query by `region` over a month time dimension selects `change(sum(amount, partition_by=[region, ordered_at]))` or `change_pct(sum(amount, partition_by=[region, ordered_at]))`
- THEN the query executes with the hand-computed bucket-over-previous-bucket difference (or ratio) of the attached value, never an internal rendering error; the same transforms over `sum(amount, partition_by=region)` fail with a `TimeAxisError`

#### Scenario: Ranking partition cells of a computed band
- WHEN a `sales` query by `[spend_band, city]` selects `rank(sum(amount, partition_by=spend_band), direction='desc')`
- THEN the bands are ranked among themselves and `lo` reads 2 on each of its cities

### Requirement: Filters referencing partitioned aggregates
Query filters SHALL be able to reference partitioned aggregates. Such predicates type as measures: they apply after attachment, prune result rows, and MUST NOT alter the aggregate values of surviving rows. Each top-level conjunct of a filter types independently as a field (aggregate-free after reference resolution) or a measure (legal as a declared measure in the same query); a conjunct valid as neither fails with a clear typing error naming both failed typings.

#### Scenario: Keep rows whose partition total qualifies
- WHEN a query over dimensions `[region, city]` filters on `sum(revenue, partition_by=region) > 5000`
- THEN only rows belonging to qualifying regions remain and every remaining value equals the unfiltered query's value for that row

#### Scenario: Conjunction splits by scope
- WHEN one filter string is an AND of a partitioned-aggregate predicate and a row-level predicate
- THEN the results equal the same query with the two predicates given as separate filters

#### Scenario: Mixing with a plain aggregate in one predicate is legal
- WHEN a single predicate combines a partitioned-aggregate reference with a plain aggregate reference (e.g. `sum(revenue, partition_by=region) > 5000 AND sum(revenue) > 100`)
- THEN the whole predicate evaluates after aggregation and attachment, and the results are correct by executed values

#### Scenario: Mixing a computed dimension's aggregate with a row-level reference is legal
- WHEN a query bands a computed dimension on `sum(amount, partition_by=city)` and one predicate combines that aggregate with a row-level reference (e.g. `sum(amount, partition_by=city) > 5000 AND status = 'ok'`)
- THEN the predicate types as field — both references resolve at row scope — and applies per base row before re-aggregation, correct by executed values, never the former split-the-conjuncts error

#### Scenario: Mixing a computed dimension's aggregate with a plain aggregate is legal
- WHEN the same query's predicate combines the computed dimension's aggregate with a plain aggregate (e.g. `sum(amount, partition_by=city) > 5000 AND sum(amount) > 100`)
- THEN the predicate types as measure and masks result cells after evaluation at query grain, with surviving values unchanged, by executed values

#### Scenario: No common scope fails closed
- WHEN a single OR predicate mixes a partitioned-aggregate reference with a reference resolvable only before aggregation
- THEN the query fails with the typing error naming the aggregate that blocks field typing and the row-level reference that blocks measure typing — not with an internal error

### Requirement: Row and combined attachment coexistence
A query SHALL support partitioned aggregates consumed inside computed dimensions and as measures simultaneously, whether they share the same partition set, use independent partition sets, or are the very same aggregate in both roles.

#### Scenario: Dimension banding and a partitioned measure together
- WHEN a query has a computed dimension banding `sum(amount, partition_by=city)` and the measure `sum(amount, partition_by=region)`
- THEN both the band and the measure are correct by executed values in one result

#### Scenario: Same aggregate in both roles
- WHEN the same partitioned aggregate appears inside a computed dimension and as a directly selected measure
- THEN both values are correct and consistent with each other

#### Scenario: ORDER BY the raw aggregate alongside a computed dimension using it
- WHEN a computed dimension bands `sum(amount, partition_by=city)` and `order` names the raw `sum(amount, partition_by=city)`
- THEN rows sort by the partition-grain value; ordering by the computed dimension's name instead sorts by the banded value; neither form raises an internal placeholder error

#### Scenario: Cross-model dual role without the partition key in the grain is rejected
- WHEN the same cross-model partitioned aggregate is consumed by a computed dimension and selected as a measure while its partition key is not among the query dimensions
- THEN the query fails at plan time with the clear partition-key error of the combined-consumer requirement — identical in shape to the local variant — never with an internal join-back failure

### Requirement: Coexistence with other isolated measure kinds
A partitioned aggregate SHALL be usable in the same query as windowed, `first`/`last`, cross-model, and transform measures, with every measure retaining the value it has when queried alone.

#### Scenario: Partitioned plus windowed measure
- WHEN a query selects both `sum(revenue, partition_by=region)` and `sum(revenue, window='90d')`
- THEN each measure's executed values equal its value in a query where it appears alone

#### Scenario: Partitioned plus first/last, cross-model, and transform measures
- WHEN a query combines a partitioned aggregate with a `first`/`last` measure, a cross-model measure, or a transform measure
- THEN all measures are correct by executed values and the row count is unchanged

### Requirement: Attachment preserves cardinality structurally
Attaching a partitioned aggregate MUST never change the query's row count or any other column's values. The planner SHALL verify structurally that the attachment joins on the producer's complete unique key, and that a keyless attachment is provably single-row. The same verification SHALL apply to every nested attachment inside a producer — including attachments nested inside target-rooted (cross-model) producers — so no attach at any depth can multiply rows.

#### Scenario: Adding a partitioned measure is cardinality-neutral
- WHEN any supported query runs with and without an additional partitioned-aggregate measure
- THEN both runs return the same rows and identical values in all shared columns

#### Scenario: Empty partition set attaches the overall total
- WHEN a measure declares `partition_by=[]`
- THEN every row carries the overall total and the row count is unchanged

#### Scenario: Nested attachments inside a target-rooted producer are cardinality-checked
- WHEN a cross-model producer internally attaches a nested producer (e.g. a computed dimension it groups by)
- THEN the nested attach joins on the nested producer's complete unique key and the outer producer's row count is unchanged by it

### Requirement: Producers may require their own intermediate relations
A partitioned aggregate whose computation itself needs intermediate relations (rolling windows, rankings, transform steps) SHALL render correctly, including several such producers in one query, with no name collisions in the generated SQL.

#### Scenario: Two complex producers in one query
- WHEN a query uses two partitioned aggregates whose producers each need internal intermediate relations of the same shape
- THEN the generated SQL is valid on every supported dialect's emission path and executes with correct values

### Requirement: Existing partitioned-aggregate behavior is preserved
All partitioned-aggregate shapes supported before this change SHALL keep byte-identical generated SQL against the committed golden baselines, except divergences individually approved and recorded.

#### Scenario: Golden baselines hold
- WHEN the golden-SQL suites for previously supported partitioned-aggregate shapes run
- THEN every baseline matches byte-for-byte

### Requirement: Temporal transforms compose with partitioned measures
A partitioned measure SHALL be usable in the same query as `time_shift`, `change`, and `change_pct`, producing valid SQL on every supported dialect: the shifted re-aggregation groups only by real query dimensions, and reserved internal placeholder names never reach the emitted statement.

#### Scenario: Partitioned measure with a time-shift measure executes
- WHEN a query selects `sum(amount, partition_by=region)` and `time_shift(sum(amount), periods=-1)` over a month time dimension
- THEN the query executes with correct values for both measures and the emitted SQL contains no reserved placeholder prefix

#### Scenario: Shifted re-aggregation grain excludes the attached value
- WHEN the shifted comparison period is computed for such a query
- THEN it groups by the query's dimensions and shifted time bucket only, and joins back on exactly that grain

### Requirement: Grain-union broadcasting across consumption contexts
An arithmetic expression combining aggregates at different declared partition grains SHALL be well-defined at the union of those grains: each aggregate is computed at its own declared grain and broadcast over the grain keys it lacks. The expression SHALL be consumable at any grain refining the union — as a measure, the query grain — with every operand broadcast to the consuming rows; combining aggregates at different grains is never, by itself, an error. A transform over such an expression SHALL evaluate over the union grain's domain and broadcast its result onto the consuming rows. Filter conjuncts referencing such expressions apply after attachment and MUST NOT alter surviving rows' values.

#### Scenario: Mixed-grain arithmetic as a measure
- WHEN a query over dimensions `[region, city]` selects the measure `sum(a, partition_by=region) - sum(b, partition_by=city)`
- THEN each row's value is its region total minus its city total, by executed values

#### Scenario: Same-grain partitioned arithmetic as a measure
- WHEN a query selects the measure `sum(a, partition_by=region) - sum(b, partition_by=region)` (the degenerate union of two identical grains)
- THEN each row's value is the difference of its two broadcast region totals, by executed values

#### Scenario: Plain and partitioned aggregates mix in one expression
- WHEN a query selects the measure `sum(amount) - sum(amount, partition_by=region)`
- THEN each row's value is its query-grain total minus its broadcast region total, by executed values

#### Scenario: Transform over mixed-grain arithmetic as a measure
- WHEN a query selects the measure `rank(sum(a, partition_by=region) - sum(b, partition_by=city), direction='desc')`
- THEN the `(region, city)` cells are ranked by the difference and each row carries its cell's rank, and adding the measure changes no other column's values

#### Scenario: Filter over mixed-grain arithmetic
- WHEN a query filters on `sum(a, partition_by=region) - sum(b, partition_by=city) > 0`
- THEN only qualifying rows remain and every surviving value equals the unfiltered query's value for that row

### Requirement: Bare windowed and ranked measures compose as full-grain partitioned aggregates
A windowed aggregation without `partition_by=` and a `first`/`last` aggregation over rows without `partition_by=` SHALL behave as partitioned at the query's full projected grain — less the ranking key when an unwindowed `first`/`last` ranks by one of the query's dimensions (`queries/semantics` › A ranked aggregation's grain drops its ranking key): they compose with transforms, arithmetic/composite/scalar expressions, and filters exactly as partitioned aggregates do, while keeping their established public result keys, aliases, and executed values. Explicit `partition_by=` on the same aggregation remains a strict generalization; the bare form and an explicit form at the same effective grain are equivalent.

#### Scenario: Transform over a bare windowed measure
- WHEN a query selects `cumsum(sum(amount, window='90d'))` over a month time dimension
- THEN the running total of the rolling window executes with hand-computed values

#### Scenario: Bare windowed measure inside arithmetic
- WHEN a query selects `sum(amount, window='90d') / sum(amount)`
- THEN the composite evaluates per result row over the attached rolling total and the plain aggregate, correct by executed values

#### Scenario: Filter-only reference to a bare windowed measure
- WHEN a query filters on `sum(amount, window='90d') > 20` without selecting that measure
- THEN qualifying rows survive with unchanged values and the emitted SQL contains no leaked internal names

#### Scenario: One predicate mixing a bare windowed and a plain aggregate
- WHEN a single filter predicate combines `sum(amount, window='90d')` with `sum(amount)`
- THEN the whole predicate evaluates after attachment, correct by executed values

#### Scenario: Temporal transform over a bare first/last measure
- WHEN a query selects `time_shift(last(amount), -1)` over a month time dimension
- THEN each row carries the previous bucket's last value, correct by executed values

#### Scenario: Bare and explicit partition twins are equivalent
- WHEN one query selects a bare windowed (or `first`/`last`) measure and another declares the same aggregation with `partition_by=` naming the full projected grain
- THEN both return identical executed values and render one shared producer relation when combined in a single query

#### Scenario: Migrated families keep their executed values
- WHEN previously supported bare windowed and `first`/`last` queries run after the migration
- THEN executed values are identical to before; generated-SQL divergences are individually approved and recorded

### Requirement: Structurally identical producers render once
When several consumed aggregates resolve to the same producer — same source and root, same effective grain (a grain the aggregate takes by default is the same as its bare spelling, at the top level or as an operand; a written grain keeps its own), same normalized aggregate set including per-measure filters and ranking/window kernel context, the same inherited row-filter context, and recursively identical nested producers (a producer whose sub-plan embeds other producers matches only one whose embedded producers are identical by this same rule) — the query SHALL compute that producer once and attach it at every consuming position: across both attach phases (dimension and measure roles) and across nesting scopes, including a producer consumed both at the top level and inside another producer's sub-plan. Producers that differ in any part of that specification — a different inherited filter, a different frame-bound rewrite of the rows the producer reads, a different window duration, measure-level filter, ranking column, or a differing nested sub-plan producer — MUST stay separate; a moved frame that restricts none of a producer's rows leaves it the same producer. Sharing a producer MUST NOT change, duplicate, or drop any response warning: each warning surfaces once per semantic event regardless of how many scopes consume the producer.

#### Scenario: Same aggregate in both roles shares one producer
- WHEN the same partitioned aggregate appears inside a computed dimension and as a selected measure
- THEN the emitted SQL contains a single producer relation for it, with both roles' values correct

#### Scenario: Different producer inputs stay separate
- WHEN two aggregations differ in window duration, in a measure-level filter, or in an explicit ranking column
- THEN they render as separate producers and each value is correct

#### Scenario: A producer shared between a nested sub-plan and the top level renders once
- WHEN a query groups by a dimension banding `sum(amount, partition_by=city)` and selects `sum(amount, window='1y')`, so the city-total producer is needed by both the base's computed dimension and the windowed producer's sub-plan
- THEN the emitted SQL contains exactly one city-total producer relation, referenced from both scopes, with executed values unchanged

#### Scenario: Differing inherited filter context prevents merging
- WHEN two structurally identical aggregates are consumed in scopes that inherit different row-filter conjuncts into their producers
- THEN each scope keeps its own producer relation and each consumer's executed values are correct

#### Scenario: Consumers at different depths keep their own attach coordinates
- WHEN one shared producer is consumed at two nesting depths whose attach join keys differ in coordinates
- THEN each consumer joins the shared relation on its own keys and both executed values are correct

#### Scenario: A shared producer's warning surfaces once
- WHEN a producer that triggers a broadcast warning or a `semi_join_pushed` entry is consumed from two scopes
- THEN the response carries that warning or entry exactly once per semantic event

#### Scenario: An aggregate and the same aggregate as a transform operand share one producer
- WHEN a query over `customers` by `customers.region` and the month of `orders.order_date` selects `count(customers.id)` and `first(count(customers.id))`
- THEN the query plans one producer for `count(customers.id)`, the emitted SQL holds one relation with its body, and both values are unchanged

#### Scenario: A grain written equal to the default grain keeps its own producer
- WHEN a query selects a cross-dataset aggregate both bare and with `partition_by=` naming exactly the query's dimensions
- THEN the written spelling keeps its own producer, the emitted SQL holds no two relations with one definition, and both values are unchanged

#### Scenario: A ranked or windowed aggregate keeps its own grain
- WHEN a query selects a `first`/`last`, a `rank`-family or a windowed aggregate both bare and as an operand
- THEN each executed value is unchanged and the emitted SQL holds one relation per distinct producer body

#### Scenario: An axis-free producer under time_shift is the in-frame producer
- WHEN a spine query by month filters on `orders.amount > 2 * avg(orders.amount, partition_by=orders.customer_id)` and selects a `time_shift` whose moved frame restricts none of that average's rows
- THEN the query plans one producer for the average, the emitted SQL holds one relation with its body, and every value is unchanged

#### Scenario: A producer whose rows the moved frame restricts stays separate
- WHEN a `time_shift`'s moved frame restricts the rows a producer reads — through its domain, a filter, a window or the spine buckets it groups by
- THEN the shifted and in-frame producers stay separate and each value is correct

### Requirement: Measure-local filters stay inside the producer
An aggregation's own filter SHALL restrict only the rows aggregated by its producer, never the query's result rows; query- and model-level row filters SHALL apply consistently to both the query and the producer.

#### Scenario: A filtered measure is cardinality-neutral
- WHEN a windowed or `first`/`last` measure carrying its own filter is added beside unfiltered measures
- THEN the row count and every companion value are unchanged, and only the filtered measure's value reflects the filter

### Requirement: Partition keys are attributable from the aggregate's root
Under `to_many_handling: "broadcast"` and `"error"`, every explicit `partition_by=`
key SHALL be attributable from the aggregate's root — expressible over join hops that
are provably many-to-one. An unattributable partition key is a hard error in those
modes, naming the key, the failing hop, and the remedy; the producer MUST never join
through an unproven or fanning hop to express a declared grain. When the mode is
omitted or `"associate"`, an explicit partition key not attributable from the root is
legal: the aggregate
attributes at the declared grain by distinct-entity association (per
`queries/attribution-modes`), without warning.

#### Scenario: Joined partition key over a provably safe hop works
- **WHEN** a local aggregate declares `partition_by=` naming a dimension reached over a
  provably many-to-one join
- **THEN** the producer computes at that grain with correct executed values

#### Scenario: Partition key over an unproven hop errors
- **WHEN** an aggregate declares `partition_by=` naming a dimension reachable only
  across a join with unproven arity, under `"broadcast"` or `"error"` mode
- **THEN** the query fails with a clear error naming the key and the remedy, never
  silently double-counting inside the producer

#### Scenario: Unattributable partition key attributes under associate
- **WHEN** the same aggregate runs under `to_many_handling: "associate"`
- **THEN** it computes at the declared grain over distinct associated entities with
  correct executed values and no warning

### Requirement: Combined-consumer partition keys are determined by the query grain
Every explicit partition key of a partitioned aggregate consumed in a combined position — as a non-dimension measure, inside an arithmetic / scalar-call composite or transform used as a measure, as a raw ORDER BY target, or as a filter-only reference — SHALL be determined by the query grain (`queries/semantics` Axiom 5), for local and cross-model aggregates alike: a query dimension, a time dimension's source column (rewritten to its truncated bucket), or any other key the query grain determines (› Determined partition keys execute as their by-name spelling). A key the query grain does not determine SHALL fail at plan time with a clear error naming the offending key and the remedy, never with an internal join-back failure. A partitioned aggregate consumed only inside computed dimensions or as a re-aggregation operand keeps the finer-grain exemption (its partition set declares an internal producer grain; the outer aggregation is the combined consumer and carries the rule). A filter or ORDER BY reference to a computed dimension's own aggregate is a row-scope reference, legal at any partition grain: such a filter restricts the aggregated population per base row at the partition grain, and MAY therefore change surviving groups' aggregate values — unlike a combined-scope partitioned-aggregate filter, which only prunes result rows. Whether a filter conjunct or order target is a combined consumer SHALL be decided by its position typing (field vs measure) — a measure-typed conjunct that also references a computed dimension's own aggregate is a combined consumer of that aggregate. A sub-expression equal to a computed dimension's entire expression is instead that dimension's value in every position, measures included, a transform-bearing one too (per `queries/positions` › A dimension value reads the dimension's grouped value in every position), and is not a combined consumer of its partition keys; an aggregate nested inside a computed dimension's band or transform remains a combined consumer wherever else it is referenced. The rule SHALL apply identically to the explicit outer partition keys of a re-aggregation: a re-aggregation consumed only inside computed dimensions keeps the finer-grain exemption, and one consumed in any combined position carries the rule; the error SHALL name the consuming position (measure, filter or order), never a dimension.

#### Scenario: Keyless dual-role measure fails cleanly, local and cross-model alike
- WHEN the same partitioned aggregate — local or cross-model — is consumed inside a computed dimension's band or transform and selected as a measure while a partition key is not determined by the query grain
- THEN the query fails at plan time with the same clear error in both variants, naming the key and the remedy (add it to dimensions/time_dimensions), never with an internal error

#### Scenario: Keyless raw ORDER BY target fails cleanly
- WHEN `order` names the raw partitioned aggregate alongside a computed dimension banding or transforming it and a partition key is not determined by the query grain
- THEN the query fails at plan time with the same clear partition-key error as the measure role, local and cross-model alike

#### Scenario: Composite and transform consumers are combined positions
- WHEN the keyless partitioned aggregate is consumed inside an arithmetic composite measure or as a transform input used as a measure
- THEN the query fails at plan time with the same clear partition-key error

#### Scenario: Dimension-only consumption keeps the finer-grain exemption
- WHEN a partitioned aggregate with partition keys finer than the query grain is consumed only inside computed dimensions (with row-scope filter or ORDER-BY-name references at most)
- THEN the query plans and executes without any partition-key error

#### Scenario: Re-aggregation operands keep the finer-grain exemption
- WHEN a partitioned aggregate whose partition keys are not query dimensions is consumed only as the operand of an outer aggregation
- THEN the query plans and executes without any partition-key error, and the outer aggregation's own explicit keys still carry the combined-consumer rule

#### Scenario: Measure-typed filter over a computed dimension's finer-grained aggregate fails cleanly
- WHEN a computed dimension bands `sum(amount, partition_by=[city, region])` over dimensions `[region, <band>]` and the filter `sum(amount, partition_by=[city, region]) < sum(amount)` types as measure
- THEN the query fails at plan time with the partition-key error naming `city` — the same error as the query without the computed dimension — never with an internal join-back failure

#### Scenario: Re-aggregation in a computed dimension keeps the finer-grain exemption
- WHEN a query over dimensions `[region, x]` declares `x` = `CASE WHEN avg(sum(amount, partition_by=[city, region, product]), partition_by=[city, region]) > 30 THEN 'hi' ELSE 'lo' END`
- THEN the query executes, the re-aggregation is computed per `(city, region)` cell and broadcast onto its rows, and `sum(amount)` by `(region, x)` is correct by executed values

#### Scenario: Re-aggregation outer keys carry the rule in every combined position
- WHEN the re-aggregation `avg(sum(amount, partition_by=[city, region, product]), partition_by=[city, region])` over dimensions `[region]` (with or without a computed dimension banding it) is consumed as a measure, as a raw ORDER BY target, inside an arithmetic measure, inside a transform used as a measure, or in a measure-typed filter conjunct (including one produced by splitting an AND filter)
- THEN the query fails at plan time with the partition-key error naming `city` and the consuming position, never with an internal error

#### Scenario: Cross-model re-aggregation outer key carries the rule
- WHEN a cross-model re-aggregation declares an outer partition key that the query grain does not determine and is consumed as a measure
- THEN the query fails at plan time with the partition-key error naming that key

#### Scenario: An aggregate equal to a whole computed dimension is that dimension's value
- WHEN a query over dimensions `[region, x]` declares `x` = `sum(amount, partition_by=[city, region])` and consumes `sum(amount, partition_by=[city, region])` as a measure, as an order target, or in the measure-typed filter `sum(amount, partition_by=[city, region]) < sum(amount)`
- THEN the query executes with each position reading `x`, while the same consumers beside a dimension that only bands that aggregate still fail with the partition-key error naming `city`

### Requirement: Re-aggregation consumes attached operands as datasets
A partitioned aggregate, an explicitly grained transform, or a composite of them
SHALL be a legal aggregation source: the outer aggregation consumes the operand
dataset's cells per `queries/semantics` › Second-order aggregation over attached
values. A transform is a constituent like a partitioned aggregate, typed at the union of
its inner aggregates' effective grains — each inner's explicit `partition_by=`, else
the query grain (its dimensions and time buckets), a windowed inner contributing the
query's active time bucket (per `queries/computed-dimensions` › Transforms inside
dimension expressions) — and evaluated at that grain, the query's active time bucket
reaching the constituent's own producer so a windowed inner resolves it; a time-ordered
transform constituent whose grain does not contain its time axis SHALL fail with the same
time-axis error a dimension-position transform raises, the axis being named in
`partition_by=` exactly as in dimension position (and as in every other position, per
`queries/type-errors` › The time-axis violation is a type error, not an unimplemented
feature); an inner
aggregate homed on a joined model whose `partition_by=` names the host's time axis — a
key reachable from the inner's own root only across a fanning join hop — SHALL resolve
per `to_many_handling` exactly like the same aggregate outside the re-aggregation:
associated per bucket under the default and `associate`, and failing with the
partition-key attributability error under `broadcast` and `error`; a
`first` / `last` constituent over an aggregate is typed at its own grain, its ranking
key dropped (per `queries/semantics` › A ranked aggregation's grain drops its ranking key),
so a dropped axis resolves per `to_many_handling` like any dimension the operand
grain lacks; a transform with no explicitly grained inner aggregate types
at the query grain and follows the degenerate rule. The outer
aggregation SHALL support the plain scalar aggregation family —
`sum`, `avg`, `min`, `max`, `count`, `count_distinct`, `median`,
parametric aggregations, model-defined custom aggregations, and the ranked `first` /
`last` (per `queries/semantics` › first and last over an aggregate rank their operand's cells); `count` counts
the operand's cells with a non-null value and `count_distinct` its distinct
values. The outer aggregation MAY declare its own `partition_by=`, its keys judged
against the operand dataset per › A re-aggregation's outer grain is judged against
its operand dataset, and its value behaves as a normal attached value in every consumer context —
measure, arithmetic or transform input, ORDER BY target, filter-only reference,
and computed dimension (with an explicit outer grain, per the dimension
grain-self-containment rule). `first`/`last` over an aggregated first argument
are this second-order aggregation, never a transform. The outer aggregation's parameters — explicit,
positional, or defaulted by the aggregation definition — follow
`queries/semantics` › Aggregation parameters are typed by the home dataset's
grain against the operand dataset's grain: an aggregate grained within the
operand grain, a grained transform whose result grain the operand grain determines
(riding the carrier as a constituent exactly like a transform source constituent),
or a column that grain determines, is picked once per cell and
read by the outer aggregation, and its partition keys are exempt from the
combined-consumer partition-key rule exactly as the source's constituents are;
a population-row column against a coarser cell grain, a definition default
naming such a column, or an aggregate or transform grained outside the operand grain
is a typed error naming the parameter and the remedy. The outer aggregation SHALL
accept `window=` and `FILTER (WHERE c)` like any aggregation over its home, the home's
rows being the operand dataset's cells — `first` / `last` included, and the two
together. `FILTER (WHERE c)` SHALL aggregate only the operand cells where `c` is true,
restricting every input the outer aggregation reads: the cell value, every cell-picked
parameter, the ranking key of `first` / `last` and every cell a custom aggregation's
formula reads; an outer cell with no passing operand cell SHALL take the aggregation's
empty value. `c` SHALL be determined by the operand grain, judged on the whole condition
through its dependency closure exactly as an outer parameter is — a grain member, a time
bucket in the grain, or a field reached from a grain member over provably to-one hops;
a condition the grain does not determine SHALL fail at plan time with an
`AggregationFilterError` naming the column, the operand grain and the `partition_by=`
remedy, and `FILTER` SHALL never re-home the aggregation onto rows; an aggregate, a
transform or a metric inside `c` is refused exactly as over rows. `window=` SHALL
aggregate, per output cell, the operand cells whose time bucket lies in that cell's
trailing interval (`aggregations/trailing-window` › A trailing window over an aggregate
reads its operand's cells); the operand grain SHALL contain the query's active time
bucket by exact structural match, else the query fails at plan time with a
`TimeAxisError` naming the bucket and the `partition_by=` remedy, and a query with no
time dimension fails exactly as a windowed aggregation over rows does. The windowed
outer aggregation's grain SHALL include the active bucket, an explicit outer
`partition_by=` notwithstanding; query dimensions the operand grain does not determine
SHALL resolve per `to_many_handling` exactly as for the unwindowed outer aggregation,
the window only narrowing the cells each outer cell reads. A filtered or windowed outer
aggregation and the same aggregation unfiltered, unwindowed or filtered by another
condition SHALL never share a result key, a producer or a value.

Scenarios marked "the dated fixture" use `orders(region, city, amount, ordered_at)` with
the rows North/Alpha 10 (2024-01-10), North/Alpha 20 (2024-02-10), North/Alpha 30
(2024-02-12), North/Beta 5 (2024-02-20), South/Alpha 40 (2024-01-15), South/Gamma 100
(2024-03-05), North/Beta 7 (2024-03-25) and South/Alpha 1 (2024-04-02), a to-one
`cities(name, country)` reached from `city` (Alpha UK, Beta FR, Gamma UK), the derived
fields `is_alpha` (`city = 'Alpha'`) and `big` (`amount > 15`), the custom aggregation
`dsum` (`SUM({value})`), and a month time dimension on `ordered_at` unless stated otherwise. `CRM` is
`sum(amount, partition_by=[city, region, ordered_at])` — cells (Alpha, North, Jan) 10,
(Alpha, North, Feb) 50, (Beta, North, Feb) 5, (Alpha, South, Jan) 40,
(Gamma, South, Mar) 100, (Beta, North, Mar) 7 and (Alpha, South, Apr) 1 — and `CR` is
`sum(amount, partition_by=[city, region])` — cells (Alpha, North) 60, (Beta, North) 12,
(Alpha, South) 41 and (Gamma, South) 100.

#### Scenario: Count and parametric outer aggregations
- **WHEN** a query over `[region]` selects
  `count(sum(amount, partition_by=[city, region]))` and
  `percentile(sum(amount, partition_by=[city, region]), p=0.9)`
- **THEN** each region row carries the number of its city cells with a non-null
  total and the 0.9-percentile of those totals, by executed values

#### Scenario: Grained transform constituent executes through the carrier
- **WHEN** a query over a month time dimension selects
  `sum(cumsum(sum(amount, partition_by=[region, ordered_at])) - 1)`
- **THEN** it executes with the hand-computed sum over regions of running totals
  minus one per cell on SQLite and DuckDB, the plan carries exactly one producer for
  the transform at its `(region, month)` grain inside the carrier, the emitted
  statement has one flat `WITH`, scopes are closed, and no placeholder leaks

#### Scenario: Every transform family executes as a constituent
- **WHEN** a query over a month time dimension selects, over
  `sum(amount, partition_by=[region, ordered_at])`, a `change`, a `lag`, a
  `consecutive_periods` and a `first`/`last` constituent under `sum`
- **THEN** each executes with hand-computed values on SQLite and DuckDB: the
  shift family through its self-join series, `lag` and `consecutive_periods` per
  cell, and `first`/`last` — ranked aggregations, their month key dropped — at the
  `(region)` grain

#### Scenario: Windowed inner under a transform constituent fails closed
- **WHEN** a query over a month time dimension selects
  `sum(rank(sum(amount, window='90d', partition_by=region), direction='desc'))`
- **THEN** it no longer fails with the windowed time-dimension error — it executes per
  the next scenario; the former fail-closed pin is retired

#### Scenario: Windowed inner under a transform constituent executes
- **WHEN** a query over a month time dimension selects
  `sum(rank(sum(amount, window='90d', partition_by=region), direction='desc'))`
- **THEN** it executes with hand-computed values on SQLite and DuckDB — exactly one
  result row per bucket, every value non-NULL — the plan carries exactly one nested
  producer for the windowed inner grained by the query's active bucket, that exact
  bucket key is among the producer's projected grain and join keys, the emitted
  statement has one flat `WITH`, scopes are closed, and no placeholder leaks — never
  the former windowed time-dimension error

#### Scenario: A pure re-aggregation counts operand cells, not base rows
- **WHEN** a query over a month time dimension selects
  `sum(rank(sum(amount, window='90d', partition_by=region), direction='desc'))` over a source with several
  base rows per (region, month) cell
- **THEN** the outer aggregation counts each operand cell once — its home is the operand
  dataset (Axiom 2.4), so the producer joins at the query grain as a second-order
  re-aggregation, never a row-grain attach that would multiply by the base-row count;
  the mixed `sum(amount * min(X, partition_by=region))` over the same rows instead counts
  every base row, since its row leaf homes it on the model rows

#### Scenario: Cross-model grained inner naming a host time axis is a permanent boundary
- **WHEN** a query rooted at `orders` over a month time dimension selects
  `sum(cumsum(sum(customers.spend, partition_by=[customers.tier, ordered_at])))`
- **THEN** under `broadcast` and `error` it fails at plan time with the partition-key
  attributability error naming `ordered_at` and the remedy; under the default and
  `associate` it returns Jan 100 · Feb 150 · Mar 200 · Apr 420 per month, the inner
  associated per (tier, month) over the distinct customers ordering in that month, exactly
  as the bare inner is.

#### Scenario: A to-one cross-model partition key on a local-homed inner stays legal
- **WHEN** a query rooted at `orders` over a month time dimension selects
  `sum(cumsum(sum(amount, partition_by=[customers.tier, ordered_at])))`
- **THEN** it compiles: `customers.tier` is determined from `orders` over the to-one
  hop, so the constituent is grained at `(customers.tier, month)` — the boundary above
  is specific to a target-homed inner naming a host axis, not to cross-model partition
  keys

#### Scenario: Transform constituent without its time axis fails cleanly
- **WHEN** a query over a month time dimension selects
  `sum(cumsum(sum(amount, partition_by=region)))`
- **THEN** it fails with the time-axis error directing the author to include the time
  key in `partition_by=`, the same error the dimension-position form raises, and
  never returns duplicated or misgrained rows

#### Scenario: Time transform without a time dimension fails as a constituent
- **WHEN** a query with no `time_dimensions` selects
  `sum(cumsum(sum(amount, partition_by=[region, ordered_at])))`
- **THEN** it fails with the same unambiguous-time-dimension error a top-level
  `cumsum` raises

#### Scenario: Operand-grain parameter executes
- **WHEN** a query over `[region]` selects
  `weighted_avg(sum(amount, partition_by=[city, region]), weight=count(id, partition_by=[city, region]))`,
  and separately the custom `wavg(sum(amount, partition_by=[city, region]), weight=count(id, partition_by=[city, region]))`
  with the weight passed positionally
- **THEN** each region row carries the row-count-weighted average of its city totals,
  by hand-computed executed values on SQLite and DuckDB, the keyword and positional
  spellings identical, and the emitted SQL carries the parameter as a column of the
  operand carrier — one producer relation for the operand, no duplicate

#### Scenario: Parameter partition keys need not be query dimensions
- **WHEN** the outer aggregation's parameter is an aggregate grained at the operand grain
  and that grain's keys are not query dimensions
- **THEN** the query plans and executes without the combined-consumer partition-key
  error, exactly as the source's constituents are exempt

#### Scenario: Transform over a re-aggregated value
- **WHEN** a query selects `rank(avg(sum(amount, partition_by=[city, region])), direction='desc')`
- **THEN** result rows are ranked at the query grain by the attached
  re-aggregated value, and no other column's values change

#### Scenario: Explicit outer grain broadcasts per the combined rules
- **WHEN** a query over `[region, product]` selects
  `avg(sum(amount, partition_by=[city, region]), partition_by=region)`
- **THEN** the per-region average broadcasts across `product` exactly as any
  explicit-grain partitioned measure does, with no implicit-broadcast warning

#### Scenario: Filter on the re-aggregated value prunes only
- **WHEN** a query filters on `avg(sum(amount, partition_by=[city, region])) > 100`
- **THEN** only qualifying result rows remain and every surviving value equals
  the unfiltered query's value for that row

#### Scenario: Row-phase filters reach the inner producer
- **WHEN** the query carries a row-level filter conjunct
- **THEN** it restricts the inner producer's population per the established
  producer filter routing, and the re-aggregated value reflects it

#### Scenario: Row filters bound the operand dataset's cells
- **WHEN** a row filter removes every operand row of a union-grain cell and the
  operand is consumed through a NULL-restoring composite (e.g. `coalesce(…, 0)`)
- **THEN** the operand dataset excludes that cell — the composite cannot
  fabricate it — by executed values

#### Scenario: Column-reference outer parameter fails closed
- **WHEN** the outer aggregation carries a parameter the operand grain does not
  determine — explicit (`wavg(sum(amount, partition_by=[city, region]), weight=id)`)
  or defaulted by its aggregation definition to such a column
- **THEN** it fails at plan time with a typed error naming the parameter, the grain,
  and the remedy — never invalid SQL, a render-time failure, or a silently wrong value

#### Scenario: Outer window and outer filter are accepted
- **WHEN** a query selects `sum(sum(amount, partition_by=[city, region]), window='90d')`
  or gives the outer aggregation a measure-local `filter=`
- **THEN** neither fails as an unsupported combination any longer: the window form fails
  with the typed errors of › Outer window without the active bucket fails as a time-axis
  error because its operand grain lacks the bucket, and executes per › Outer window over
  the operand's cells once the grain carries it; the filter form executes per › Outer
  FILTER aggregates the passing cells — the former fail-closed pin is retired

#### Scenario: First and last over a partitioned aggregate rank its cells
- **WHEN** a query over a month time dimension selects
  `last(sum(amount, partition_by=[city, region]))`, and again
  `last(sum(amount, partition_by=[city, region, ordered_at]))`
- **THEN** the first fails with a `TimeAxisError` — its operand grain lacks the month
  bucket — as the former transform reading did, and the second executes as the
  second-order `last` at `(city, region)`, each row carrying its city's latest monthly
  total, by executed values

#### Scenario: Transform-valued outer parameter rides the carrier
- **WHEN** a query over `[region]` selects
  `weighted_avg(sum(amount, partition_by=[city, region]), weight=rank(count(id, partition_by=[city, region]), direction='desc'))`
- **THEN** the rank of each city cell's row count (across all cells: Alpha/North 1;
  Alpha/South, NULL/Gap and Xi/Void 2; every other cell 5) is a constituent of the
  operand carrier, and each region carries the rank-weighted average of its city
  totals — North 55, South 580 / 7, East 60, Gap 64 / 7, Void NULL — by executed
  values on SQLite and DuckDB, the emitted SQL scope-closed

#### Scenario: Transform-valued outer parameter outside the operand grain fails closed
- **WHEN** the outer parameter is `rank(count(id, partition_by=product), direction='desc')` — a grain
  `[product]` the operand grain `[city, region]` does not determine
- **THEN** the query fails at plan time with the typed determination error naming the
  parameter and the grain, never a scope leak or a value

#### Scenario: Outer window over the operand's cells
- **WHEN** on the dated fixture a query by `region` selects `sum(CRM, window='3m')`,
  `avg(CRM, window='3m')`, `count(CRM, window='3m')` and, beside them,
  `sum(amount, window='3m')`
- **THEN** on SQLite and DuckDB the windowed outer sum is North Jan 10 · Feb 65 · Mar 72 and
  South Jan 40 · Mar 140 · Apr 101, equal to the row-level `sum(amount, window='3m')`; the
  average is North 10 · 65 / 3 · 18 and South 40 · 70 · 50.5 — North March 18, the mean
  of four cells, never the row mean 14.4; the count is North 1 · 3 · 4 and South 1 · 2 · 2

#### Scenario: A cell's window time is its bucket
- **WHEN** on the dated fixture a query by `region` selects `sum(CRM, window='90d')`,
  `sum(CRM, window='1m')` and `sum(amount, partition_by=[region, ordered_at])`
- **THEN** the 90-day sum is North Jan 10 · Feb 65 · Mar 62 and South Jan 40 · Mar 100 ·
  Apr 101 — March's interval starts 2024-01-02, after the January cells' bucket — while
  the row-level `sum(amount, window='90d')` reads North March 72; the one-month sum equals
  the per-month total in every bucket, February included

#### Scenario: The outer aggregation equals the same aggregation over the operand as a stage
- **WHEN** on the dated fixture a two-stage query first groups `orders` by `region`, `city`
  and the month of `ordered_at` into `total = sum(amount)`, then selects by `region` and that
  month column `sum(total, window='3m')`, `sum(total, window='90d')` and
  `sum(total) FILTER (WHERE city = 'Alpha')`
- **THEN** each equals, row for row, `sum(CRM, window='3m')`, `sum(CRM, window='90d')` and
  `sum(CRM) FILTER (WHERE city = 'Alpha')` over the same dimensions — the operand dataset
  read as the virtual model it is (Axiom 6), its month column the cells' window time

#### Scenario: Outer window over an operand without the region associates
- **WHEN** on the dated fixture a query by `region` selects
  `sum(sum(amount, partition_by=[city, ordered_at]), window='3m')` under the default mode,
  and again under `to_many_handling: "error"`
- **THEN** the first reads North Jan 50 · Feb 105 · Mar 112 and South Jan 50 · Mar 150 ·
  Apr 101 — each (city, month) cell counted in a region it has a row of, within the
  interval — and the second fails with the re-aggregation attributability error naming
  `region`

#### Scenario: Outer window without the active bucket fails as a time-axis error
- **WHEN** on the dated fixture a query selects `sum(sum(amount, partition_by=city), window='3m')`
  by month, and a query by `region` with no time dimension selects
  `sum(sum(amount, partition_by=[city, region]), window='3m')`
- **THEN** the first fails at plan time with a `TimeAxisError` naming the month bucket and
  the `partition_by=` remedy, and the second with the error a windowed aggregation over
  rows raises without a time dimension — neither returns a value

#### Scenario: Windowed outer keeps the bucket in its grain
- **WHEN** on the dated fixture a query by `region` selects
  `sum(CRM, window='3m', partition_by=region)` and
  `weighted_avg(CRM, weight=sum(amount), window='3m')`
- **THEN** the first equals `sum(CRM, window='3m')` in every (region, month) row, and the
  second — its ungrained weight typed at the windowed outer grain, bucket included, so
  each cell is weighted by its own (region, month) total — reads North 10 · 3125 / 120 ·
  3174 / 127 and South 40 · 11600 / 140 · 10001 / 101, never the unweighted average

#### Scenario: Outer FILTER aggregates the passing cells
- **WHEN** a query by `region` with no time dimension on the dated fixture selects
  `sum(CR) FILTER (WHERE city = 'Alpha')`, `avg(CR) FILTER (WHERE city <> 'Gamma')`,
  `count(CR) FILTER (WHERE city = 'Beta')`, `sum(CR) FILTER (WHERE city = 'Beta')`,
  `sum(CR) FILTER (WHERE cities.country = 'UK')` and the custom `dsum(CR) FILTER (WHERE city = 'Alpha')`
- **THEN** on SQLite and DuckDB they read North 60 / 36 / 1 / 12 / 60 / 60 and South 41 / 41 /
  0 / NULL / 141 / 41

#### Scenario: Filtered and unfiltered outer aggregations stay distinct
- **WHEN** one query selects `sum(CR)`, `sum(CR) FILTER (WHERE city = 'Alpha')` and
  `sum(CR) FILTER (WHERE city = 'Beta')` unnamed, and another the same three named, beside
  `sum(CRM, window='3m')` and `sum(CRM)`
- **THEN** every measure carries its own value under its own result key — North 72 / 60 /
  12, South 141 / 41 / NULL — the windowed and unwindowed sums differ where their intervals
  differ, and the plan builds one producer per distinct outer aggregation

#### Scenario: Outer FILTER the operand grain does not determine fails closed
- **WHEN** on the dated fixture a query by `region` with no time dimension selects
  `sum(sum(amount, partition_by=city)) FILTER (WHERE region = 'North')`, another
  `sum(CR) FILTER (WHERE big)`, and another `sum(CR) FILTER (WHERE is_alpha)`
- **THEN** the first two fail at plan time with an `AggregationFilterError` naming the
  column (`region`, `big`), the operand grain and the `partition_by=` remedy — never the
  row-weighted value of the `CASE WHEN` spelling, which is a mixed source homed on the
  rows, nor any other value — and the third, its derived field reading only `city`,
  reads North 60 and South 41

#### Scenario: Outer FILTER and window together
- **WHEN** on the dated fixture a query by `region` selects
  `count(CRM, window='1m') FILTER (WHERE city = 'Beta')` and
  `sum(CRM, window='1m') FILTER (WHERE city = 'Beta')`
- **THEN** North reads 0 / NULL in January, 1 / 5 in February and 1 / 7 in March, and
  South 0 / NULL in every bucket — an interval with no passing cell takes the empty value

#### Scenario: A windowed or filtered outer aggregation in every position
- **WHEN** on the dated fixture `W = sum(CRM, window='3m')` is selected by `region` as the
  measure filter `W > 70`, as a descending order key, in `W - sum(amount)`, in
  `cumsum(W)`, as the source of `max(sum(CRM, window='3m', partition_by=[region, ordered_at]))`
  by month alone, as the `weight=` of a `weighted_avg` over the same (region, month) cells,
  and in the computed dimension `CASE WHEN sum(CRM, window='3m', partition_by=[region, ordered_at]) > 70 THEN 'hi' ELSE 'lo' END`
  with the measure `sum(amount)` by that dimension and month
- **THEN** the filter keeps exactly North March, South March and South April with their
  values unchanged; the order follows W; the difference is North 0 · 10 · 65 and South 0 ·
  40 · 100; the running total is North 10 · 75 · 147 and South 40 · 180 · 281; the maximum
  by month is Jan 40 · Feb 65 · Mar 140 · Apr 101; the weighted average matches its hand
  oracle; and the banded query reads (lo, Jan) 50, (lo, Feb) 55, (hi, Mar) 107 and
  (hi, Apr) 1

#### Scenario: Outer FILTER picks among passing cells for first and last
- **WHEN** on the dated fixture a query by `region` selects
  `last(CRM, partition_by=region) FILTER (WHERE city = 'Alpha')`,
  `last(CRM, partition_by=region)`, `first(CRM, partition_by=region) FILTER (WHERE city = 'Beta')`
  and `first(sum(amount, partition_by=[region, ordered_at]), window='3m')`
- **THEN** the filtered `last` reads North 50 and South 1 on every row of its region, the
  unfiltered `last` North 7 and South 1, the filtered `first` North 5 and South NULL, and
  the windowed `first` North 10 in every month and South Jan 40 · Mar 40 · Apr 100

#### Scenario: Outer window over a spine-backed operand
- **WHEN** a spine query by month of the time spine from January to June 2024 on the dated
  fixture selects `count(sum(amount, partition_by=[region, time_spine.timestamp]), window='1m')`,
  `sum(sum(amount, partition_by=[region, time_spine.timestamp]), window='1m')` and the same two with
  `window='3m'`
- **THEN** the one-month count and sum read Jan 2 / 50 · Feb 1 / 55 · Mar 2 / 107 · Apr 1 / 1
  and May and June 0 / NULL — empty buckets kept, the count family's empty value 0 — and the
  three-month pair reads May 3 / 108 and June 1 / 1, by executed values

### Requirement: Nested producers compose to arbitrary depth
Producers SHALL nest to arbitrary depth: a producer's sub-plan may carry nested
producers that themselves carry producers, at any grain admitted by the
consumption seam (equality included). Every attach at every depth joins on the
nested producer's complete grain; structurally identical producers render once
across all depths and scopes; the emitted statement carries one flat `WITH`;
each warning surfaces once per semantic event regardless of consuming depth.

#### Scenario: Depth-three re-aggregation
- **WHEN** a query over `[product]` selects
  `max(avg(sum(amount, partition_by=[city, region, product]), partition_by=[region, product]))`
- **THEN** it executes with hand-computed values — per product, the maximum over
  regions of the average over cities — with one flat `WITH` and closed scopes

#### Scenario: One producer consumed at two depths renders once
- **WHEN** a computed dimension bands `sum(amount, partition_by=[city, region])`
  and a measure selects `avg(sum(amount, partition_by=[city, region]))`
- **THEN** the emitted SQL contains a single city-region producer relation,
  consumed by both the row attach and the outer producer, with correct values

#### Scenario: A producer attached at two phases emits its nested producer first
- **WHEN** a producer carrying a nested producer (a re-aggregation over an attached
  operand) is attached both before aggregation (as a mixed constituent) and after it
  (standalone), so the base relation and the final select both read it
- **THEN** on every Tier-1 dialect the one flat `WITH` lists the nested producer before
  the producer that reads it, and that producer before the base relation — no relation
  references one declared later — and the statement executes on engines that reject
  forward references

### Requirement: Re-aggregation null, empty, and keyless cases are pinned
A NULL grain-key value SHALL form its own cell (null-safe grouping and
attachment). An outer cell whose operand cells all carry NULL values SHALL
yield NULL for value aggregations and 0 for `count`. A population cell with no
operand rows at all is governed by the population rules (no fabricated rows); a
degenerate re-aggregation reads its operand's value there (`queries/semantics` › A
degenerate re-aggregation reads its operand's value in every cell). A
keyless inner aggregate (`partition_by=[]`) forms a single-cell dataset; its
re-aggregation is the degenerate identity and follows the degenerate-warning
rule.

#### Scenario: Null grain component is one cell
- **WHEN** the inner grain contains a nullable column and rows with NULL exist
- **THEN** the NULL value forms exactly one inner cell, aggregated and attached
  null-safely, on every supported engine

#### Scenario: All-null operand values
- **WHEN** every inner cell of an outer cell has a NULL value
- **THEN** `avg`/`sum` yield NULL and `count` yields 0 for that cell, by
  executed values

#### Scenario: Keyless inner aggregate
- **WHEN** a query selects `avg(sum(amount, partition_by=[]))`
- **THEN** it executes as the global total (identity re-aggregation) with the
  degenerate-re-aggregation warning and no error

#### Scenario: Keyless degenerate re-aggregation over no rows
- **WHEN** a query with no dimensions selects `max(coalesce(sum(amount, partition_by=[]), 0))`
  over a dataset with no rows, once naming it as `population` and once omitting `population`
- **THEN** each returns one row reading 0, the value `coalesce(sum(amount, partition_by=[]), 0)`
  reads as a metric, by executed values on SQLite and DuckDB

### Requirement: Partitioning by an attach-carrying computed dimension
An aggregate whose `partition_by=` names a computed dimension whose expression
itself contains an attached aggregate SHALL compile: the aggregate's producer
materializes the dimension's value (row-attaching the nested producer) and
groups by it. It SHALL be legal as a measure when the computed dimension is a
query dimension, and inside another computed dimension under the dimension
finer-grain exemption.

#### Scenario: Measure partitioned by a banded dimension
- **WHEN** a computed dimension `spend_band` bands
  `sum(amount, partition_by=[city, region])` and a measure selects
  `sum(revenue, partition_by=spend_band)` with `spend_band` a query dimension
- **THEN** the query executes with correct values and unchanged cardinality

#### Scenario: Nested inside another computed dimension
- **WHEN** a second computed dimension's expression contains an aggregate
  partitioned by `spend_band`
- **THEN** the query plans and executes without the nested-attach error

### Requirement: Cross-model ranked partitioned aggregates
A `first`/`last` aggregation over another model's column with an explicit `partition_by=`
SHALL compile and execute like its local twin: ranked inside a producer rooted at the
aggregate's own model at the declared partition grain, attached back without changing
cardinality. The shape SHALL be legal in every position — measure, filter, order target,
and computed-dimension expression — with identical values in each (position parity).

#### Scenario: Cross-model last with partition_by executes
- **WHEN** a query rooted at `orders` selects `last(customers.spend, partition_by=region)`
  alongside a plain measure
- **THEN** each row carries its region's last customer-spend value, correct by
  hand-computed executed values on SQLite and DuckDB, with row count and the sibling
  measure's values unchanged — never the former not-yet-supported error

#### Scenario: Cross-model ranked partitioned aggregate in filter and order positions
- **WHEN** the same aggregate is referenced only in a filter, and separately only as an
  ORDER BY target
- **THEN** the filter masks by the same per-region value the measure form returns and the
  order sorts by it, both by executed values

### Requirement: Cross-model partitioned aggregates nest inside transforms
A transform whose input contains a cross-model `partition_by=` aggregate SHALL compile:
the inner aggregate is computed in its own producer exactly as when consumed directly, and
the transform consumes the attached value like any local partitioned input. This includes
ranked inners (`first`/`last`) and holds in measure, filter, and order positions; a
time-ordered transform's operand grain SHALL contain the query's active time bucket
(`queries/type-errors` › The time-axis violation is a type error, not an unimplemented
feature).

#### Scenario: Transform over a cross-model partitioned sum executes
- **WHEN** a query selects `rank(sum(customers.spend, partition_by=region), direction='desc')` with `region` among the query dimensions, and another selects `cumsum(sum(customers.spend, partition_by=region))` over a month time dimension
- **THEN** the rank orders the regions by their cross-model totals, correct by hand-computed executed values on SQLite and DuckDB; the `cumsum` fails with the typed time-axis error whose remedy adds the time key to `partition_by`, in measure, filter and order positions alike, as in dimension position

#### Scenario: Transform over a cross-model ranked partitioned aggregate executes
- **WHEN** a query over a month time dimension with `region` among the query dimensions
  selects `rank(last(customers.spend, partition_by=region), direction='desc')`, and another
  uses `change(last(customers.spend, partition_by=region))` as a measure, in a filter and as
  an order key
- **THEN** the rank orders the regions by their last values and each row carries its
  region's rank, correct by executed values; the `change` fails with a `TimeAxisError` in
  every position

#### Scenario: Nested producer plan shape is pinned
- **WHEN** two consumers (for example a measure and a filter) share one cross-model
  partitioned inner aggregate under transforms
- **THEN** the plan contains exactly one producer for that aggregate, attached in the
  combined phase on its complete partition grain, and the emitted SQL contains one producer
  relation for it — no duplicate producers and no incomplete attach key

### Requirement: Mixed sources carry the full expression-source surface
An aggregation source mixing row-level references with attached values SHALL
behave as a row-level expression source: everything legal for a plain
expression source is legal for it, and nothing more. Row leaves MAY be host-model
or joined-model columns, homed per `queries/semantics` › Home dataset of a
row-level aggregation source; an explicitly grained transform is an attached
constituent exactly like a partitioned aggregate, and so is a re-aggregation — an
aggregate over attached values, hand-written or a `first`/`last` over an aggregate
— evaluated at its own grain and broadcast per partition onto the source's
rows, an empty grain broadcasting its one value onto every row. The outer aggregation
SHALL support the plain scalar family, `count` (base rows with a non-null
operand value) and `count_distinct`, parametric and model-defined custom
aggregations — including multi-input built-ins and column-reference parameters
resolvable at row scope — and its own `partition_by=` and `window=`, each
resolved by the same rules as over a plain expression source. `first`/`last`
over the mixed expression SHALL be the ranked aggregation, picking the mixed
value at the ranked row of each cell. The shape SHALL be legal in measure, filter (typing as a
measure: pruning result rows without altering surviving values), and ORDER BY
positions, and as a computed dimension when grain-self-contained (the outer and
every inner aggregate explicitly grained). No producer or grouping step may
group by the row leaf or the attached value themselves — they feed the outer
aggregation only — and the mixed shape SHALL never be compiled through the
fully-attached carrier (whose cell-over-cell value differs). Row leaves keep
every existing expression-source restriction; attached constituents may be
cross-model, windowed, grained transforms, or themselves attached-input
aggregations. Discovery SHALL treat an aggregation that
owns attached inputs as opaque below its inputs (source and parameters): those
inputs belong to it — row-attached when it evaluates inline, owned by its own
producer when it is itself a producer answer — and are never discovered as
consumers of the enclosing level; its partition keys are not inputs and stay
visible to the enclosing level, so an attach-carrying computed dimension in
its `partition_by=` still gets the outer attach the grain join needs.

#### Scenario: Outer partition_by over a mixed source
- **WHEN** a query over `[region, product]` selects
  `sum(quantity * avg(unit_price, partition_by=product), partition_by=region)`
- **THEN** every row of a region carries that region's row-weighted total,
  broadcast exactly as any explicit-grain partitioned measure, by executed
  values

#### Scenario: Outer window over a mixed source
- **WHEN** a query with a month time dimension selects
  `sum(quantity * avg(unit_price, partition_by=product), window='90d')`
- **THEN** each bucket carries the trailing-90-day row-weighted total as of that
  bucket, by executed values

#### Scenario: Windowed constituent inside a mixed source
- **WHEN** a query with a month time dimension selects
  `sum(qty * sum(revenue, window='90d'))`
- **THEN** the windowed inner is exactly one nested producer at the bucket
  grain, row-attached into the outer aggregation's input relation — never an
  attach of the enclosing level — and each bucket carries the hand-computed
  row-weighted value, by executed values

#### Scenario: Transform constituent inside a mixed source
- **WHEN** a query over `[region]` selects
  `sum(quantity * rank(avg(unit_price, partition_by=product), direction='desc'))`
- **THEN** the transform is exactly one nested producer at its `(product)` grain,
  row-attached into the outer aggregation's input relation, and each region carries
  the hand-computed row-weighted value, by executed values — never the former
  nested-transform rejection

#### Scenario: Ranked second-order constituent inside a mixed source
- **WHEN** a query over a month time dimension selects `sum(amount * last(X))` with
  `X = sum(amount, partition_by=[region, ordered_at])`
- **THEN** it executes with the hand-computed values Jan 375 / Feb 825 / Mar 900 on
  SQLite and DuckDB: `last(X)`, its month key dropped, is one value per region,
  broadcast onto each row of that region, multiplied by the row's `amount` and summed
  per month — never a fail-closed error

#### Scenario: Hand-written re-aggregation constituent inside a mixed source
- **WHEN** a query over a month time dimension selects
  `sum(amount * min(X, partition_by=region))`
- **THEN** it executes with hand-computed values on SQLite and DuckDB, the plan carries
  exactly one producer for the re-aggregation at its `(region)` grain, row-attached on
  `region` and never attached at the enclosing level, the emitted statement has one
  flat `WITH`, scopes are closed, no placeholder leaks, and the query's row count is
  unchanged — never the internal grain-cover assertion

#### Scenario: Empty-grain re-aggregation constituent broadcasts one value
- **WHEN** a query over a month time dimension selects
  `sum(amount * last(sum(amount, partition_by=ordered_at)))`
- **THEN** the `last` constituent, its month key dropped, has an empty grain — one
  value — attached with no
  join keys onto every row, and the query executes with hand-computed values on both
  engines with unchanged cardinality, never an empty join predicate

#### Scenario: Re-aggregation constituent as an attached parameter
- **WHEN** a query over a month time dimension selects
  `weighted_avg(amount, weight=min(X, partition_by=region))`
- **THEN** the parameter is attached at its `(region)` grain through the same path as a
  source constituent and the query executes with hand-computed values on both engines

#### Scenario: Mixed re-aggregation root combined with a coarser measure
- **WHEN** a query over `[region]` with a month time dimension selects
  `sum(amount * min(X, partition_by=region)) + sum(amount, partition_by=region)`
- **THEN** it executes with hand-computed values on both engines, the coarser term
  broadcast across months exactly as any explicit-grain partitioned measure, with
  unchanged cardinality

#### Scenario: Mixed collapse in filter and order positions
- **WHEN** `sum(amount * last(X))` appears only in a filter or only as an ORDER BY target
- **THEN** the filter types as a measure — pruning result rows with surviving values
  unchanged — and the order sorts by the same value the measure form returns

#### Scenario: The mode axis is not bypassed by an attached re-aggregation
- **WHEN** a query selecting `sum(amount * min(X, partition_by=region))` also groups by
  a dimension the source's home does not determine
- **THEN** under broadcast mode the value repeats across that dimension's cells with
  the self-announcing warning, and under error mode the query fails with the mode
  error — exactly as a mixed source with a plain attached aggregate

#### Scenario: Joined-model row leaf inside a mixed source
- **WHEN** a query rooted at `orders` over `[status]` selects
  `sum(customers.discount * avg(amount, partition_by=status))`
- **THEN** the source is homed at `orders`, the attached average is row-attached per
  order, and each status carries the hand-computed value, by executed values

#### Scenario: Parametric outer with a row-valued parameter
- **WHEN** a query selects
  `wavg(quantity * avg(unit_price, partition_by=product), weight=qty)` (a
  weighted average whose weight is a row column)
- **THEN** it executes with the hand-computed row-weighted average, never a
  column-parameter rejection

#### Scenario: Custom and multi-input aggregations over a mixed source
- **WHEN** a model-defined custom aggregation or a two-input built-in (e.g.
  `corr(quantity * avg(unit_price, partition_by=product), qty)`) consumes a
  mixed source
- **THEN** each executes with correct values through its own rendering path

#### Scenario: Count semantics over a mixed source
- **WHEN** a query selects `count(quantity * avg(unit_price, partition_by=product))`
- **THEN** each cell counts its base rows whose operand value is non-null

#### Scenario: Ranked aggregation over a mixed source keeps the expression error
- **WHEN** a query selects `first(quantity * avg(unit_price, partition_by=product))`
- **THEN** it is no longer an error: each cell carries `quantity` times its
  product's average unit price on the cell's earliest row by the ranking key, by
  hand-computed executed values on SQLite and DuckDB — never the second-order
  reading, a mixing error or wrong values

#### Scenario: Filter and order positions
- **WHEN** the mixed measure appears only in a filter
  (`sum(quantity * avg(unit_price, partition_by=product)) > 100`) or only as an
  ORDER BY target
- **THEN** the filter types as a measure — pruning result rows with surviving
  values unchanged — and the order sorts by the same value the measure form
  returns

#### Scenario: Grain-self-contained dimension position
- **WHEN** a query groups by a computed dimension banding
  `sum(quantity * avg(unit_price, partition_by=product), partition_by=region)`
- **THEN** rows group by the band with correct executed values and unchanged
  cardinality, and the plan carries one attach for the banded aggregation with
  the inner `avg` nested inside its producer — no separate top-level attach for
  the inner

#### Scenario: Adding a mixed measure is cardinality-neutral
- **WHEN** any supported query runs with and without an additional mixed-source
  measure
- **THEN** both runs return the same rows and identical values in all shared
  columns, and the emitted SQL leaks no internal placeholder names

#### Scenario: Never the fully-attached carrier
- **WHEN** the emitted SQL for a mixed-source measure is inspected
- **THEN** no relation groups by the attached value or the row leaf; the outer
  aggregation consumes base rows with the attached value joined on the
  constituent's complete grain

#### Scenario: A producer-bound mixed aggregation owns its inners
- **WHEN** a mixed aggregation is itself a producer answer (it carries its own
  `partition_by=`, `window=`, or is cross-model) and the plan is inspected
- **THEN** its inner constituents appear only inside that producer's plan,
  never as attaches of the enclosing level

#### Scenario: Partition keys stay visible through an opaque root
- **WHEN** a mixed aggregation declares `partition_by=` on an attach-carrying
  computed dimension of the query
- **THEN** that dimension's own attach is still planned at the enclosing level
  and the aggregation's producer joins back on it, with executed values equal
  to the same query spelled with a plain dimension

#### Scenario: One producer per distinct attached input
- **WHEN** the same attached aggregate appears twice — as a source constituent
  and as a parameter of one aggregation, or as an input of two different
  row-attach aggregations
- **THEN** the plan carries exactly one producer and one attach for it, every
  occurrence substitutes to that attach, total routing holds after
  substitution, and the executed values are correct

#### Scenario: A re-aggregation used both standalone and as a mixed constituent is deferred
- **WHEN** one query selects both `min(X, partition_by=region)` on its own and
  `sum(amount * min(X, partition_by=region))` — the same re-aggregation standalone
  (combined phase) and as a mixed row-level constituent (row phase) — over `[region]`
  and a month time dimension, in measure, filter, or order position
- **THEN** it is no longer deferred — never the former checker error — and executes on
  every engine with the values each use has alone: the
  standalone value is the region minimum broadcast onto every month cell (North 10,
  South 5, NULL where the region has no non-null cell) and the mixed value is the
  per-cell `amount` times that minimum, summed (North 100 / 200 / 300, South 25 / 75);
  the emitted statement carries exactly one producer relation for the re-aggregation
  and one for its nested operand, and adding either measure changes no other value

### Requirement: Attached parameters on row-level sources
An aggregation over a row-level source whose parameter — keyword or
positional; a definition default is Mode-A text and cannot carry an attached
value — is an attached value (an aggregate or a grained transform) SHALL
compile when the aggregation's operating grain determines the parameter. An
aggregate is determined by a grain iff that grain determines each of its
partition keys: a grain member, a column reached from a grain member over
provably to-one join hops, or an aggregate-valued key whose own grain is so
determined; an expression-valued partition key is determined only as an exact
grain member; a transform is determined iff its result grain is — the union of its
inner aggregates' grains (each inner's explicit `partition_by=`, else the query's
dimensions and time buckets, a windowed inner contributing the query's active time
bucket). A `first`/`last` over an aggregate is an aggregate whose grain is its own
(`queries/semantics` › A ranked aggregation's grain drops its ranking key). A transform parameter is classified,
normalised, lowered and checked exactly as a transform source constituent, in the
keyword and positional positions alike: a time-ordered transform parameter whose
grain does not contain its time axis SHALL fail with the same time-axis error in
every position and mode; its own `partition_by=` is exempt from the
combined-consumer partition-key rule exactly as the source's constituents are; the
association and trailing-window kernels pick it once per cell exactly like an
aggregate-valued parameter; and a transform nested inside an attached aggregate
parameter resolves bottom-up like any nested attached input. The
parameter's producer is computed at the parameter's OWN home (Axiom 2, resolved
bottom-up from the parameter's own inputs) — at its own
declared grain, and its value attached into the aggregation's input relation
per home row of the aggregation, in every `to_many_handling` mode, null-safely
on the producer's complete grain; the attachment is well-defined only when the
home determines every member of the parameter's resolved grain, judged by one
home-determination rule on the plain and association paths alike; the mode
governs the aggregation's own unattributable dimensions and, inside the
parameter's own producer, its explicit-partition-key rule — never where the
parameter is computed. The source alone decides that the aggregation runs over rows: a
source with any row-level leaf, or with no attached constituent at all (a
literal), is row grain; a parameter never changes that, and an attached
parameter beside a mixed source is attached by the same mechanism as the
source's constituents. A cross-model attached parameter on a local root
attaches through a target-rooted producer like any cross-model attached
constituent, subject to the existing input-safety rules. A NULL grain-key value
forms its own cell and attaches null-safely, per the established null rules. A
parameter the operating grain does not determine SHALL keep its typed
rejection. A parameter whose own explicit partition key is unattributable from
the parameter's own home resolves per the mode inside the parameter's own
producer (`queries/attribution-modes` › Unattributable explicit partition keys
resolve per the mode); a parameter with a dependency no dialect can analyse
SHALL fail closed with the existing typed error in every mode; the enclosing
aggregation never inspects the parameter's interior. Outer parameters on
fully-attached (re-aggregation) sources keep their existing rules. The shape
SHALL be legal in measure, filter (typing as a measure) and ORDER BY positions.

#### Scenario: Associate-mode attached parameter executes
- **WHEN** a query rooted at `orders` over `[status]` under
  `to_many_handling: "associate"` selects
  `weighted_avg(customers.spend, weight=sum(amount, partition_by=customers.regions.name))`
- **THEN** each status cell carries the average of its distinct associated
  customers' spend, weighted by each customer's region total, by hand-computed
  executed values on SQLite and DuckDB

#### Scenario: A NULL-region entity weights by the NULL cell
- **WHEN** an associated customer has no region
- **THEN** its weight is the NULL-region cell's total — the NULL key forms its
  own cell and attaches null-safely, so an order with no customer counts in
  that same cell — by executed values

#### Scenario: Ordinary-mode attached parameter executes
- **WHEN** a locally-rooted query selects
  `weighted_avg(amount, weight=sum(amount, partition_by=region))` with `region`
  determined per row
- **THEN** it executes with the row-attached per-region weight, by executed
  values

#### Scenario: Attached parameter beside a mixed source
- **WHEN** a query over `[region]` selects
  `weighted_avg(quantity * avg(unit_price, partition_by=product), weight=sum(amount, partition_by=region))`
- **THEN** both attached inputs are row-attached into the aggregation's input
  relation, the executed value equals the hand-computed row-weighted average,
  and the emitted SQL leaks no placeholder — never a render-time failure

#### Scenario: Literal source with an attached parameter is row grain
- **WHEN** a query over `[region]` selects the model-defined
  `wsum(1, weight=sum(amount, partition_by=region))`
- **THEN** it aggregates over the population rows with the region total
  attached per row — each region equals its row count times its total — by
  executed values, never a re-aggregation over an empty grain

#### Scenario: Default-mode twin of the associate shape
- **WHEN** the associate-mode query above runs under
  `to_many_handling: "broadcast"`
- **THEN** it executes: the parameter's producer is rooted at `orders` (its own
  home) grouped by the customer's region, attached per customer row inside the
  `customers`-rooted producer, and the customers-rooted weighted average over
  every customer — the orderless one weighted by its region's total, the
  region-less one by the NULL-region cell — is broadcast identically to both
  `status` cells (33780 / 407 on the reference dataset) with the usual broadcast
  warning naming `status`; under `to_many_handling: "error"` the query fails
  with the mode's refusal naming the dimension, never a parameter error

#### Scenario: Every mode agrees on attributable dimensions
- **WHEN** the same aggregation is selected by `customers.tier` — a dimension
  the home determines — under `broadcast`, `associate` and `error`
- **THEN** all three modes return identical hand-computed values on SQLite and
  DuckDB (gold 63.75, silver 138.33, bronze 40 on the reference dataset, the
  orphan order's NULL tier NULL) with no broadcast or association warning

#### Scenario: Cross-model attached parameter on a local root
- **WHEN** a query rooted at `orders` selects
  `weighted_avg(amount, weight=sum(customers.spend, partition_by=customers.regions.name))`
- **THEN** the parameter attaches through its target-rooted producer per order
  row and the query executes with hand-computed values; a parameter whose
  path crosses a fanning or unproven hop fails with the existing typed
  input-safety error, never wrong values

#### Scenario: Recursively nested attached parameters
- **WHEN** a query rooted at `orders` selects
  `weighted_avg(customers.spend, weight=weighted_avg(amount, weight=sum(customers.regions.pop, partition_by=customers.regions.name), partition_by=customers.regions.name))`
  — three homes: `customers` for the outer, `orders` for the per-region
  weighted average of order amounts, `regions` for the innermost population sum
- **THEN** each level's producer is rooted at its own home and attached one
  level up by its grain, and the query executes under `to_many_handling: "broadcast"`
  with the hand-computed value broadcast to every `status` cell (the region-less
  customer's NULL innermost weight excludes it), on SQLite and DuckDB

#### Scenario: Ranked transform as the attached parameter
- **WHEN** a query rooted at `orders` selects
  `weighted_avg(customers.spend, weight=rank(sum(amount, partition_by=customers.regions.name), direction='desc'))`
  — the region cells ranked by their order-amount total, the NULL-name region
  forming its own ranked cell
- **THEN** the transform is the attached input at its result grain, and the query
  executes under `to_many_handling: "broadcast"` by `status` (broadcast, warned) and under every
  mode by `customers.tier` with identical hand-computed values — 945 / 14 on both
  `status` cells; gold 475 / 8, silver 97.5, bronze 40, the orphan order's NULL tier
  NULL by tier — on SQLite and DuckDB

#### Scenario: Transform parameter whose grain the home does not determine fails closed
- **WHEN** a query rooted at `orders` over a month time dimension on `ordered_at`
  selects
  `weighted_avg(customers.spend, weight=cumsum(sum(amount, partition_by=[customers.regions.name, ordered_at])))`
- **THEN** the query fails in every mode with the typed determination error
  naming the parameter — `customers` does not determine the order month in the
  transform's grain — never a multiplied or broadcast value

#### Scenario: Windowed aggregation with an attached parameter
- **WHEN** a query rooted at `orders` over a month time dimension on
  `customers.signup_at` selects
  `weighted_avg(customers.spend, window='1y', weight=sum(amount, partition_by=customers.regions.name))`
- **THEN** each signup-month bucket carries the trailing-window weighted average
  over the customers signed up in the window, each weighted by its region's
  total, identical under every mode with no warning (100, 125, 28080 / 267,
  33780 / 407 on the reference dataset; the orphan order's NULL bucket NULL);
  in a filter or as an ORDER BY target the same value prunes or sorts the
  buckets, with no windowed column in the response

#### Scenario: Custom aggregation with a windowed attached parameter
- **WHEN** a model defines `wsum` as `SUM({value} * {weight})` on `customers`
  and a query rooted at `orders` over a month time dimension on
  `customers.signup_at` selects
  `wsum(customers.spend, window='1y', weight=sum(amount, partition_by=customers.regions.name))`
- **THEN** each signup-month bucket carries the trailing-window sum, over the
  customers signed up in the window, of spend times the region's order total,
  identical under every mode with no warning (10000, 25000, 28080, 33780 on the
  reference dataset; the orphan order's NULL bucket NULL) — the same values as
  the constituent form, the custom definition resolving on the source owner and
  the attached weight read on each interval row

#### Scenario: Unanalysable dependency inside an attached parameter fails closed
- **WHEN** an attached parameter's own source names a derived column whose
  definition no supported dialect can parse
- **THEN** the query fails at plan time in every mode with the analyzability
  error naming that column — the parameter's own producer fails closed even
  though the enclosing aggregation never inspects it

#### Scenario: Attached parameter whose own partition key fans from its own home fails with the per-mode error
- **WHEN** a query rooted at `orders` over `[status]`, and again over
  `[customers.regions.bad_pop]`, selects
  `weighted_avg(amount, weight=sum(customers.regions.pop, partition_by=customers.regions.bad_pop))`
  — the parameter's home is `regions` and `bad_pop` crosses the fanning
  `regions → region_events` hop from it
- **THEN** the parameter's own producer resolves `bad_pop` per the mode, and an
  order row does not determine the parameter's grain, so the query fails, never
  with a value: with the typed determination error naming `weight` when the mode
  is omitted or `associate`, and with the typed partition-key error naming
  `bad_pop` under `broadcast` and `error`

#### Scenario: Attached parameter keyed by a host column keeps the mode-aware rule
- **WHEN** a query rooted at `orders` over `[status]` selects
  `weighted_avg(amount, weight=sum(customers.spend, partition_by=status))` — `status`
  is a plain host column, unattributable only from the parameter's home
  `customers`
- **THEN** under `broadcast` and `error` the query fails with the explicit
  partition-key error naming `status` and `customers`; omitting the mode and under
  `associate` the parameter associates `status` per cell (per `queries/attribution-modes`) and
  each order is weighted by its cell's distinct-customer spend total — 82 / 7 for
  `ok`, 85 / 3 for `new` on the reference dataset — by executed values

#### Scenario: Attached parameter in filter and order positions
- **WHEN** the ordinary-mode measure or the mixed-plus-parameter measure above
  appears only in a filter, only as a raw ORDER BY formula, or is ordered by
  the name of its projected measure
- **THEN** the filter types as a measure — pruning result rows with surviving
  values unchanged — and each order form sorts by the same value the measure
  form returns

#### Scenario: Partition-key kinds of a parameter aggregate
- **WHEN** an associate-mode parameter aggregate is grained by an aggregate-valued
  key whose own grain the entity determines, or by an expression key that is not
  a grain member
- **THEN** the first executes with the parameter read once per entity and the
  second fails with the typed determination error naming the parameter

#### Scenario: Undetermined attached parameter stays rejected
- **WHEN** the aggregation's operating grain does not determine the attached
  parameter — e.g. `weighted_avg(customers.spend, weight=sum(customers.spend, partition_by=status))`
  rooted at `orders`, whose home `customers` does not determine the grain member
  `status` — under any `to_many_handling` mode, by an attributable
  (`customers.tier`) or an unattributable (`status`) dimension
- **THEN** the query fails with the typed determination error naming the
  parameter, never wrong values; the plain and association paths refuse alike; under
  `broadcast` and `error` a parameter whose own explicit key is unattributable from its
  own home is first refused by that key's partition-key error

#### Scenario: Positional transform parameter folds onto the declared name
- **WHEN** a query rooted at `orders` over `[customers.tier]` selects
  `weighted_avg(customers.spend, rank(sum(amount, partition_by=customers.regions.name), direction='desc'))`
- **THEN** it binds to the same aggregation identity as the `weight=` spelling and
  returns identical result keys and values (gold 475 / 8, silver 97.5, bronze 40)

#### Scenario: Associate-mode transform parameter
- **WHEN** the ranked-transform shape above is selected by `status` under
  `to_many_handling: "associate"`
- **THEN** each status cell aggregates its distinct associated customers weighted by
  their region's rank — `ok` 700 / 9 (customers 1, 2, 3, 5, 6), `new` 330 / 4
  (customers 1, 2, 4) — with the association warning, never NULL, on SQLite and DuckDB

#### Scenario: Local-root transform parameter
- **WHEN** a query rooted at `sales` selects
  `weighted_avg(amount, weight=rank(sum(amount, partition_by=region), direction='desc'))` by `region`,
  by `[region, city]` with the inner grained by `city`, and with no dimensions
- **THEN** it executes with the row-attached rank of the row's cell — by region North
  22.5, South 140 / 3, East 60, Gap 20 / 3, Void NULL; by region and city Alpha/North
  10, Beta/North 60, Alpha/South 20, Gamma/South 100, Delta/East 50, Epsilon/East 50,
  Zeta/East 80, NULL/Gap 6, Kappa/Gap 8, Xi/Void NULL; globally 810 / 33, the
  NULL-total Void cell carrying a NULL rank and so no weight, on SQLite and DuckDB alike

#### Scenario: Ranked second-order parameter drops the axis
- **WHEN** a query rooted at `orders` over an `ordered_at` month time dimension selects
  `weighted_avg(customers.spend, weight=last(sum(amount, partition_by=[customers.regions.name, ordered_at])))`
- **THEN** the parameter is typed at `[customers.regions.name]`, its month key
  dropped — each region's
  latest-month total (North 12, South 15, NULL 47) — so the query executes: under
  `to_many_handling: "broadcast"` 8165 / 128 on every month with the broadcast warning naming the month,
  and by `[customers.tier]` and month gold 3285 / 54, silver 3000 / 27, bronze 40 on
  each of the tier's months with the same warning; never a determination error

#### Scenario: Time-ordered transform parameter without its axis fails closed
- **WHEN** a query rooted at `orders` over an `ordered_at` month time dimension selects
  `weighted_avg(customers.spend, weight=cumsum(sum(amount, partition_by=customers.regions.name)))`,
  as a measure or only as a filter
- **THEN** it fails in every mode with the time-axis error naming the `partition_by=`
  remedy, never a value

#### Scenario: Time-ordered transform parameter over a determined axis executes
- **WHEN** a query rooted at `orders` over a `customers.signup_at` month time dimension
  selects
  `weighted_avg(customers.spend, weight=cumsum(sum(amount, partition_by=[customers.regions.name, customers.signup_at])))`
- **THEN** it executes in every mode with no warning: 100, 150, 1900 / 45, 5700 / 140
  for January to April 2024, the NULL bucket NULL; as a filter `> 50` it keeps January
  and February with every other value unchanged, and as a raw ORDER BY descending it
  orders February, January, March, April

#### Scenario: Transform over an ungrained inner types at the query grain
- **WHEN** a query rooted at `orders` selects
  `weighted_avg(customers.spend, weight=rank(sum(amount), direction='desc'))`
- **THEN** by `customers.tier` the inner is grained at `[customers.tier]` and the query
  executes in every mode with no warning (gold 61.25, silver 115, bronze 40, NULL tier
  NULL); by `status` the query fails in every mode with the typed determination error
  naming `weight`, since `customers` does not determine `status`

#### Scenario: Windowed inner joins the bucket to the parameter's grain
- **WHEN** a query rooted at `orders` over an `ordered_at` month time dimension selects
  `weighted_avg(customers.spend, weight=rank(sum(amount, window='1y', partition_by=customers.regions.name), direction='desc'))`
- **THEN** it fails in every mode with the typed determination error naming `weight` —
  the order-month bucket is in the transform's grain and `customers` does not
  determine it

#### Scenario: Windowed aggregation with a transform parameter
- **WHEN** a query rooted at `orders` over a `customers.signup_at` month time dimension
  selects
  `weighted_avg(customers.spend, window='1y', weight=rank(sum(amount, partition_by=customers.regions.name), direction='desc'))`
- **THEN** each signup-month bucket carries the trailing-window weighted average over
  the customers signed up in the window, each weighted by its region's rank — 100,
  125, 510 / 7, 945 / 14, the NULL bucket NULL — identical under every mode with no
  warning, and the trailing-window producer picks the transform once per interval row

#### Scenario: Transform parameter in filter and order positions
- **WHEN** the ranked-transform shape above appears only as a filter `> 50` by
  `customers.tier`, or only as a raw ORDER BY formula descending
- **THEN** the filter keeps gold and silver with every other value unchanged, and the
  order is silver, gold, bronze

#### Scenario: Transform parameter plan shape
- **WHEN** the ranked-transform shape above is planned under the `broadcast` and `error` modes
- **THEN** the `customers`-rooted attach uses the plain kernel (not an association
  kernel), the emitted SQL is scope-closed with no placeholder leak, and adding the
  measure changes neither the row count nor any other column

#### Scenario: Nested transform parameter inside an attached aggregate parameter
- **WHEN** a query rooted at `orders` selects
  `weighted_avg(customers.spend, weight=weighted_avg(amount, weight=rank(sum(amount, partition_by=customers.regions.name), direction='desc'), partition_by=customers.regions.name))`
- **THEN** each level resolves bottom-up — the innermost rank over the region cells,
  the middle weighted average per region (North 50 / 3, South 10, NULL 23.5), the
  outer over customers — and the query executes: 7556.67 / 103.5 broadcast to both
  `status` cells under `to_many_handling: "broadcast"` with the warning, and by `customers.tier`
  under every mode gold 3316.67 / 53.33, silver 123.75, bronze 40, NULL tier NULL

#### Scenario: Cross-model transform parameter on a local root
- **WHEN** a query rooted at `orders` selects
  `weighted_avg(amount, weight=rank(sum(customers.spend, partition_by=customers.regions.name), direction='desc'))`
- **THEN** the parameter's producer is rooted at `customers` grouped by region (spend
  North 280, South 195, NULL 40 → ranks 1, 2, 3) and attached per order row, the
  orphan order taking the NULL cell; the query executes in every mode with no warning —
  281 / 16 globally, `ok` 116 / 11 and `new` 33 by `status`

#### Scenario: Transform parameter with its own partition_by outside the query dimensions
- **WHEN** a query rooted at `orders` selects
  `weighted_avg(customers.spend, weight=rank(sum(amount, partition_by=[customers.regions.name, customers.tier]), partition_by=customers.regions.name, direction='desc'))`
  with no dimensions, and by `customers.tier`
- **THEN** the transform's own partition key is exempt from the combined-consumer
  partition-key rule exactly as a source constituent's is, and the query executes in
  every mode with no warning: 760 / 11 globally; gold 61.25, silver 115, bronze 40 by
  tier

#### Scenario: A weight partitioned by an aggregate
- **WHEN** a query over `[orders.region]` on an `orders` table holding North ok 45, North ok 20, North new 20,
  North ok 20, South new 25, South ok 25 and South ok 60 (region, status, amount) selects
  `weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=sum(orders.amount, partition_by=orders.status)))`
- **THEN** it returns North 15350/555 and South 15575/385 on SQLite and DuckDB — each row weighted by the total of
  the rows sharing its status total (ok 170, new 45) — and the query over `[orders.status]` with the key
  `sum(orders.amount, partition_by=orders.region)` returns new 4850/215 and ok 18275/535

#### Scenario: A weight partitioned by a transform
- **WHEN** a query with a month time dimension on `orders.order_date`, over one order per month (2024-03 10,
  2024-04 20, 2025-03 30, 2025-04 40) and a fiscal year starting in April, selects
  `weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=time_shift(sum(orders.amount), -1, 'fiscal_year')))`
- **THEN** it returns 10, 20, 30 and 40 on SQLite and DuckDB, and a transform-keyed weight that differs between the
  rows of one cell returns their weighted average by hand-computed values

### Requirement: Transform partition keys bind like aggregate partition keys
A rank-family transform's own `partition_by=` SHALL bind exactly as an aggregation's
`partition_by=` does: each element — singly or in a list — is a column reference, a
dotted joined-model reference, the name of a computed dimension declared in the
query, which resolves to that dimension's value, or a granularity call `date_trunc('<gran>', col)`
(built-in or custom granularity, `col` local, joined or a stage column) equal to one
of the query's time dimensions — that column at that granularity — which resolves to
that time dimension's bucket; the same binding applies in the measure,
aggregation-parameter, filter, order-target and computed-dimension positions.
A name that is no declared computed dimension and no column SHALL fail as an unknown
reference; a granularity call that no query time dimension determines (`queries/semantics`
Axiom 5: equal to one, or a calendar-coarser bucket of one over the same column) SHALL fail
with a partition-key error naming the bucket and suggesting adding it to `time_dimensions`;
any other element is a row-level expression (› Partition keys accept row-level
expressions), an aggregate- or transform-bearing one included, and binds as one. An attach-carrying
computed dimension (one whose expression contains an aggregate) binds the same way; its
filter and order positions execute, while its measure and aggregation-parameter
positions fail closed with a planner error, never an unknown-reference error (target
behaviour, DEV-1960: they execute like the aggregation twin).

Values below are on the sales graph with `ureg` declared as the computed dimension
`upper(region)` and `spend_band` banding `sum(amount, partition_by=[city, region]) > 45`.

#### Scenario: Measure position
- **WHEN** a query over `[ureg, city]` selects `rank(sum(amount), partition_by=ureg, direction='desc')`
- **THEN** each city is ranked by its total within its upper-cased region — EAST: Zeta 1, Delta 2, Epsilon 2; NORTH: Beta 1, Alpha 2; SOUTH: Gamma 1, Alpha 2; GAP: the NULL city 1, Kappa 2; VOID: Xi NULL (its total is NULL) — and the bound partition grain equals that of `sum(amount, partition_by=ureg)`

#### Scenario: Aggregation-parameter position
- **WHEN** a query over `[ureg]` selects `weighted_avg(amount, weight=rank(sum(amount, partition_by=[ureg, city]), partition_by=ureg, direction='desc'))`
- **THEN** each region's rows are weighted by their city's rank within the region: EAST 56, NORTH 120/7, SOUTH 36, GAP 7, VOID NULL

#### Scenario: Filter position
- **WHEN** a query over `[ureg, city]` filters `rank(sum(amount), partition_by=ureg, direction='desc') <= 1`
- **THEN** exactly the rank-1 rows survive: EAST/Zeta, NORTH/Beta, SOUTH/Gamma, GAP/NULL (VOID/Xi's NULL rank fails the predicate)

#### Scenario: Order position
- **WHEN** a query over `[ureg, city]` orders by `rank(sum(amount), partition_by=ureg, direction='desc')` ascending
- **THEN** the four rank-1 rows precede every rank-2 row

#### Scenario: Computed-dimension position with a member key
- **WHEN** a query declares `ureg` and a second computed dimension `rank(sum(amount, partition_by=[city, ureg]), partition_by=ureg, direction='desc')` named `r`, selecting `sum(amount)`
- **THEN** rows group by `(ureg, r)`: EAST r=1 80 and r=2 100, NORTH r=1 60 and r=2 30, SOUTH r=1 100 and r=2 40, GAP r=1 12 and r=2 8, VOID r=NULL NULL

#### Scenario: Mixed list of a column and a computed dimension
- **WHEN** a measure names `rank(sum(amount), partition_by=[ureg, product], direction='desc')`
- **THEN** the bound partition grain is `{upper(region), product}`, identical to the grain `sum(amount, partition_by=[ureg, product])` binds

#### Scenario: Non-column element names the construct
- **WHEN** a measure names `rank(sum(amount), partition_by=sum(amount), direction='desc')` or `sum(amount, partition_by=sum(amount))`
- **THEN** both bind, the key being the aggregate-bearing expression `sum(amount)`; over `[region]` its ungrained inner `sum(amount)` takes the query grain before the key is judged, so the key is determined by the query grain and each query executes, `sum(amount, partition_by=sum(amount))` returning on each region row the total over every region whose own total equals that region's, by executed values

#### Scenario: Undeclared name stays unknown
- **WHEN** a query over `[city]` (no `ureg` dimension) selects `rank(sum(amount), partition_by=ureg, direction='desc')`
- **THEN** binding fails with the unknown-reference error naming `ureg`

#### Scenario: Attach-carrying computed dimension in filter and order positions
- **WHEN** a query over `[spend_band, city]` filters `rank(sum(amount), partition_by=spend_band, direction='desc') <= 1`
- **THEN** exactly the rows hi/Gamma (100) and lo/Alpha (70) survive, and the same expression as an ascending order target sorts those two rows first

#### Scenario: Attach-carrying computed dimension in measure and parameter positions fails closed
- **WHEN** a query over `[spend_band, city]` selects `rank(sum(amount), partition_by=spend_band, direction='desc')`, or a query over `[spend_band]` selects `weighted_avg(amount, weight=rank(sum(amount), partition_by=spend_band, direction='desc'))`
- **THEN** the key binds to the dimension's value and planning fails with a planner error, never an unknown-reference error (target behaviour, DEV-1960: both execute like `sum(amount, partition_by=spend_band)`)

#### Scenario: Granularity call on a projected time dimension
- **WHEN** a query over `[region]` with time dimension `ordered_at` at month selects `sum(amount, partition_by=[date_trunc('month', ordered_at)])` and `rank(sum(amount), partition_by=[date_trunc('month', ordered_at)], direction='desc')`
- **THEN** its columns, rows and SQL equal those of the same query with `partition_by=[ordered_at]`

#### Scenario: Granularity call picks one of several time dimensions
- **WHEN** a query has time dimensions `ordered_at` at month and at year and selects `sum(amount, partition_by=[date_trunc('month', ordered_at)])`
- **THEN** the partition is the month bucket, while `partition_by=[ordered_at]` in the same query stays ambiguous

#### Scenario: Granularity call on a joined, custom or stage time column
- **WHEN** the time dimension is a joined model's time column, a custom-granularity bucket, or an inner stage's time column, and `partition_by=` names the matching granularity call
- **THEN** it equals the same query partitioned by that time dimension's column

#### Scenario: Granularity call matching no time dimension
- **WHEN** a query with time dimension `ordered_at` at month selects `sum(amount, partition_by=[date_trunc('week', ordered_at)])`
- **THEN** binding fails with a partition-key error naming `date_trunc('week', ordered_at)` and suggesting adding it to `time_dimensions`

### Requirement: Re-aggregation over ranked and windowed operands
A partitioned or bare `first`/`last` aggregation and a windowed aggregation SHALL be legal re-aggregation operands and compute like any other operand, per `queries/semantics` › Second-order aggregation over attached values: each ranked operand picks the value at the earliest/latest ranking timestamp per operand cell — honouring an explicit ranking column, else the model's resolved default — and each windowed operand evaluates its trailing window per operand cell, before the outer aggregation consumes the cells. This SHALL hold for every outer aggregation of the plain scalar family, for operands combining several ranked, windowed and plain constituents (each keeping its own ranking key or window), for local and cross-model operands, with or without a query time dimension, in every consumer position (measure, measure-typed filter, order key, arithmetic, transform input, computed dimension with an explicit outer grain, aggregation parameter, nested re-aggregation), and under every `to_many_handling` mode with the usual attributability rules. A ranked or windowed operand SHALL never fail with an internal error; a shape outside this requirement fails with a typed error.

The scenarios use the snapshot fixture: `account_snapshots(account_id, customer_id, snapshot_date, recorded_at, balance)` with default time dimension `snapshot_date`, many-to-one to `customers(id, name)`, holding account 10 (customer 100) balances 100 / 150 / 160 on 2025-01-05 / 01-25 / 02-10; account 11 (customer 100) 50 on 01-10 (recorded 02-01) and 70 on 01-28 (recorded 01-29); account 12 (customer 200) 30 on 01-15; account 13 (customer 200) 40 on 01-20 and NULL on 02-05; customers 100 `A`, 200 `B`, 300 `C` (no snapshots); every other `recorded_at` equals `snapshot_date`.

#### Scenario: Semi-additive last balance summed per customer
- **WHEN** a query over `account_snapshots` groups by `customer_id` and selects `sum(last(balance, snapshot_date, partition_by=[account_id, customer_id]))`
- **THEN** by executed values on SQLite and DuckDB customer 100 holds 230 and customer 200 holds 30, never an internal error

#### Scenario: Implicit and explicit ranking columns
- **WHEN** the same query omits the ranking column, and again names `recorded_at`
- **THEN** the implicit form returns 230 / 30 and the `recorded_at` form returns 210 / 30

#### Scenario: Outer aggregation family over ranked operands
- **WHEN** the query selects `avg`, `count` and `sum` over `last(balance, partition_by=[account_id, customer_id])`, and `sum` over the matching `first`
- **THEN** `avg` is 115 / 30, `count` is 2 / 1 (a NULL latest value is not counted), and `sum(first(...))` is 150 / 70

#### Scenario: Several ranked constituents in one operand
- **WHEN** the query selects `sum(last(balance, partition_by=[account_id, customer_id]) - first(balance, partition_by=[account_id, customer_id]))`, and separately an operand combining a `last` ranked by `snapshot_date` with a `last` ranked by `recorded_at`
- **THEN** the difference is 80 / 0, and each `last` in the second operand keeps its own ranking column, by executed values

#### Scenario: Ranked and plain constituents mixed
- **WHEN** the query selects `sum(last(balance, partition_by=[account_id, customer_id]) + max(balance, partition_by=[account_id, customer_id]))`
- **THEN** customer 100 holds 460 and customer 200 holds 60

#### Scenario: Ranked operand bucketed by the query time dimension
- **WHEN** the query adds a month time dimension on `snapshot_date` and selects `sum(last(balance, partition_by=[account_id, customer_id, snapshot_date]))`, with the ranking column explicit and implicit
- **THEN** both return (100, Jan) 220, (100, Feb) 160, (200, Jan) 70 and (200, Feb) NULL

#### Scenario: Windowed operands
- **WHEN** a query by `customer_id` and month selects `sum(sum(balance, window='30d'))`, `sum(sum(balance, window='30d', partition_by=[account_id, customer_id]))`, and an operand combining two windowed inners of different durations
- **THEN** each executes with hand-computed values — the first two equal to the single-stage windowed measure `sum(balance, window='30d')` by the same grain — and each windowed inner keeps its own window

#### Scenario: Every consumer position
- **WHEN** `sum(last(balance, partition_by=[account_id, customer_id]))` is consumed as a measure, as the measure-typed filter `> 100`, as a descending order key, inside `/ count(*)`, as a `cumsum` input over month (with the bucketed inner), inside a computed dimension `CASE WHEN sum(last(...), partition_by=[customer_id]) > 100 …`, as the `weight=` of `weighted_avg`, with an explicit outer `partition_by=`, and inside `max(...)` with no dimensions
- **THEN** every position computes by executed values (the filter keeps customer 100; the nested form returns 230) and none raises

#### Scenario: Structural twins share one producer
- **WHEN** the same ranked operand appears twice in one query
- **THEN** it is computed once and both consumers read the same values

#### Scenario: Cross-model ranked operand
- **WHEN** a query rooted at `customers` groups by `name` and selects `sum(last(account_snapshots.balance, partition_by=[account_snapshots.account_id, id]))` and `count` over the same operand
- **THEN** `sum` is A 230, B 30, C NULL and `count` is A 2, B 1, C 0

#### Scenario: Attributability modes over a ranked operand
- **WHEN** a query by `customer_id` selects `sum(last(balance, partition_by=[account_id]))`, whose operand grain does not determine `customer_id`
- **THEN** `broadcast` repeats 260 with its warning, `associate` and the omitted mode return 230 / 30 with the associated warning, and `error` fails with the typed re-aggregation attributability error

#### Scenario: Associated ranked picks stay a typed refusal
- **WHEN** a cross-model `first`/`last` must itself be resolved by distinct-entity association
- **THEN** under `to_many_handling: "associate"` and omitting the mode it associates like any aggregation — per cell over the distinct associated home rows, with the associated warning (semantics Axiom 8) — and under `"error"` it fails with the typed attributability error, never an internal error

### Requirement: A re-aggregation's outer grain is judged against its operand dataset
A re-aggregation's home is its operand dataset (per `queries/semantics` › Second-order
aggregation over attached values), so every member of its outer grain — each explicit
outer `partition_by=` key, else each query dimension of its default grain — SHALL be
judged once, against the operand dataset's grain, by the determination rule: a grain
member, or a field reached from a grain member over provably to-one join hops. A member
the operand grain determines SHALL be attributed — the outer aggregation partitions the
operand cells by it with exact values — even when the query's root model reaches it only
across a fanning or unproven join hop (a joined to-many model's column or time bucket).
A member the operand grain does not determine SHALL resolve by how it was stated: a
default (query-dimension) member per `to_many_handling` (per-cell association when the
mode is omitted or `"associate"`, broadcast with a self-announcing warning under
`"broadcast"`, the re-aggregation error under `"error"`); an explicit `partition_by=` key
by per-cell association when the mode is omitted or `"associate"`, and under
`"broadcast"` / `"error"` a typed partition-key error naming the key, the operand grain,
and the remedy (add it to the inner `partition_by=`, or omit the mode) — an explicit
grain is never silently broadcast. The re-aggregation's own outer keys SHALL NOT be judged against the
query's root model; each constituent's and parameter's own partition keys keep their
existing attributability rules. A query that the operand dataset makes well-typed SHALL
never fail with an internal error. Adding the re-aggregated measure MUST NOT change the
result row count or any other column's values, and a population cell with no operand
cells takes the outer aggregation's empty value (0 for the count family, NULL otherwise).

#### Scenario: Joined to-many time bucket determined by the operand grain
- **WHEN** a query rooted at `customers` (joined many-to-one from `account_snapshots`)
  over dimension `name` and a month time dimension on `account_snapshots.snapshot_date`
  selects `sum(<inner>)` where `<inner>` is `sum`, `max` or `last` of
  `account_snapshots.balance` with
  `partition_by=[account_snapshots.account_id, id, account_snapshots.snapshot_date]`
- **THEN** it executes on SQLite and DuckDB with each `(name, month)` value equal to the
  sum over that customer's `(account, month)` cells of the inner value — by
  hand-computed values, and for `sum` and `max` equal to the same query rooted at
  `account_snapshots` — and a customer with no snapshots keeps its row with a NULL
  month and a NULL value, never an internal error

#### Scenario: Windowed inner contributes the bucket to the operand grain
- **WHEN** the same query selects
  `sum(sum(account_snapshots.balance, window='60d', partition_by=[account_snapshots.account_id, id]))`
- **THEN** each `(name, month)` value is the sum over that customer's accounts of the
  trailing 60-day total ending in that month, by hand-computed values on SQLite and
  DuckDB

#### Scenario: Plain to-many column in the outer grain
- **WHEN** a query rooted at `customers` over dimensions
  `[name, account_snapshots.account_id]` selects
  `sum(max(account_snapshots.balance, partition_by=[account_snapshots.account_id, id]))`
- **THEN** each `(name, account)` row carries that account's maximum balance, a customer
  with no accounts keeps its NULL row, and the row set equals the query without the
  measure

#### Scenario: Outer grain holding only the joined bucket
- **WHEN** the time-bucket query drops `name` and keeps only the month
- **THEN** each month carries the sum over all `(account, customer, month)` cells in it,
  and the row set equals that of `sum(account_snapshots.balance)` over the same month

#### Scenario: Associated default dimension
- **WHEN** the inner is `max(account_snapshots.balance, partition_by=[account_snapshots.account_id, id])`
  (no bucket) and the query over `name` and the month runs omitting the mode, and again
  under `to_many_handling: "associate"`
- **THEN** in both runs each `(name, month)` value re-aggregates the customer's account cells
  associated with that month, with the associated-dimension warning, never an internal
  error

#### Scenario: Ungrained undetermined dimension resolves per mode unchanged
- **WHEN** the same query runs under `to_many_handling: "broadcast"` and under `"error"`
- **THEN** `"broadcast"` broadcasts the per-customer value across the months with the
  broadcast warning naming the month (the outer grain excluding it), and `"error"` fails
  with the re-aggregation attributability error, both exactly as before this change

#### Scenario: Explicit outer key determined by the operand grain
- **WHEN** a query over `[name, account_snapshots.account_id]` selects
  `sum(max(account_snapshots.balance, partition_by=[account_snapshots.account_id, id]), partition_by=[account_snapshots.account_id])`
- **THEN** it executes with each row carrying its account's value, never a partition-key
  error, though the query root reaches the key only across a fanning hop

#### Scenario: Explicit outer key the operand grain does not determine
- **WHEN** a query over `region` selects
  `avg(sum(amount, partition_by=city), partition_by=[region])` (a key the query root
  reaches over to-one hops), or a query over `name` and the month selects
  `sum(max(account_snapshots.balance, partition_by=[account_snapshots.account_id, id]), partition_by=[name, account_snapshots.snapshot_date])`
  (a key the query root reaches only across a fanning hop)
- **THEN** under `"broadcast"` and `"error"` each fails at plan time with the typed
  partition-key error naming the key, the operand grain and the remedy, and omitting the
  mode or under `"associate"` each executes by per-cell association with hand-computed
  values

#### Scenario: Positions and outer operators
- **WHEN** the plain to-many re-aggregation above is consumed as an ORDER BY key, inside
  an arithmetic measure, as a filter conjunct alongside the same projected measure, or
  with `count` as the outer operator over dimension `account_snapshots.account_id` alone
- **THEN** each executes by executed values, the arithmetic and order agree with the
  plain measure, and the customer without accounts carries 0 under `count`

#### Scenario: Other consumer shapes of an operand-determined outer key
- **WHEN** the re-aggregation with an operand-determined, fanning-reached outer key is
  nested one level deeper (a depth-three re-aggregation), used inside a computed
  dimension with an explicit outer grain, used as a transform input, or passed as an
  aggregate parameter of another aggregation
- **THEN** each executes by executed values, while a constituent whose own
  `partition_by=` crosses a fanning hop from its home resolves per the mode
  (`queries/attribution-modes` › Unattributable explicit partition keys resolve
  per the mode): associated cells when the mode is omitted or `associate`, the
  typed partition-key error under `broadcast` and `error`

#### Scenario: Outer grain determined through an attached-aggregate expression
- **WHEN** a query over `[name, band]` with
  `band = CASE WHEN max(account_snapshots.balance, partition_by=[account_snapshots.account_id, id]) > 100 THEN 'hi' ELSE 'lo' END`
  selects `sum(max(account_snapshots.balance, partition_by=[account_snapshots.account_id, id]))`
- **THEN** each `(name, band)` row carries the sum of that customer's account maxima in
  the band, by hand-computed values, with no reserved placeholder name in the result or
  any message

#### Scenario: Keyless outer grain
- **WHEN** a query rooted at `customers` with no dimensions selects
  `sum(max(account_snapshots.balance, partition_by=[account_snapshots.account_id, id]))`
- **THEN** it returns exactly one row carrying the sum over all account cells

#### Scenario: An aggregate outer key the operand grain does not determine
- **WHEN** a query over `[orders.region]` on orders Paris EU 10, Berlin EU 20, NYC US 30, LA US 40 and Rome with a
  NULL region and amount selects
  `max(sum(orders.amount, partition_by=orders.city), partition_by=sum(orders.amount, partition_by=orders.region))`
- **THEN** omitting the mode or under `"associate"` it returns EU 20, US 40 and the NULL region NULL on SQLite and
  DuckDB — each city cell associated with its region's total — equal to the same query with
  `partition_by=orders.region`, and under `"broadcast"` and `"error"` it fails at plan time with the typed
  partition-key error naming the key, never an internal error

#### Scenario: A cross-dataset aggregate outer key
- **WHEN** a query over `[orders.customers.tier]`, customers 1 gold, 2 silver and 3 gold with customer 1's orders 10
  and 20, customer 2's 30 and 40 and customer 3's one order of NULL amount, selects
  `max(sum(orders.amount, partition_by=orders.customer_id), partition_by=count(orders.customers.id, partition_by=orders.customers.tier))`
- **THEN** it returns gold 30 and silver 70 on SQLite and DuckDB, equal to the same query with
  `partition_by=orders.customers.tier`, the operand grain determining the key over the to-one hop; the same key over
  an operand partitioned by `orders.city` resolves per the mode as above

### Requirement: Partition keys accept row-level expressions
A `partition_by=` key of an aggregation or a rank-family transform SHALL be any
row-level Mode-B expression — a column being the one-leaf case — or the name of a
query dimension, computed dimension or time dimension. An expression key
structurally equal to a query computed dimension's expression or to a time
dimension's bucket SHALL be that dimension, attach-carrying computed dimensions
included; an expression key equal to a projected time dimension's source SHALL be
its bucket, exactly as a column key is, and SHALL fail with the existing ambiguity
error when that source is projected at several granularities. A key carrying an
aggregate or a transform is a row-level expression whose attached constituents are
opaque and stand for their grain members (`queries/semantics` Axiom 2.3); every
nested aggregate in it is grained (its ungrained default the query grain) before the
key is judged. An expression key SHALL follow every rule a column key follows:
the combined-consumer rule (the query grain determines it, › Combined-consumer
partition keys are determined by the query grain), attributability from the
aggregate's root judged over every leaf the expression reads (per › Partition keys
are attributable from the aggregate's root), the finer-grain exemptions, and the rank
family's operand-grain determination; a producer grouping by it SHALL group by the
expression's per-row value.

#### Scenario: Partition by an expression in a computed-dimension position
- **WHEN** a query over `[region, upper(city)]` selects
  `sum(amount, partition_by=upper(city))`
- **THEN** each row carries its upper-cased city's total, by executed values on
  SQLite and DuckDB, identical to declaring the computed dimension `ucity` and writing
  `partition_by=ucity`

#### Scenario: Expression key that is not a query dimension in a combined position
- **WHEN** a query over `[region]` selects `sum(amount, partition_by=upper(city))` as a
  measure
- **THEN** it fails at plan time with the partition-key error naming `upper(city)` and
  the remedy

#### Scenario: Expression key under the finer-grain exemption
- **WHEN** a query over `[region]` selects
  `avg(sum(amount, partition_by=[region, upper(city)]))`
- **THEN** each region carries the average of its upper-cased-city totals, by executed
  values

#### Scenario: Rank family partitioned by an expression
- **WHEN** a query over `[region, upper(city)]` selects
  `rank(sum(amount), partition_by=upper(city), direction='desc')`
- **THEN** regions are ranked within each upper-cased city, by executed values

#### Scenario: Expression key equal to a time dimension's source
- **WHEN** a query buckets `coalesce(shipped_at, created_at)` at `month`, groups by
  `region`, and selects `sum(amount, partition_by=coalesce(shipped_at, created_at))`
- **THEN** the key is the month bucket and each row carries its month's total across
  regions; projecting the same source also at `year` makes the key fail with the
  ambiguity error

#### Scenario: Joined leaf over an unproven hop errors
- **WHEN** an aggregate declares `partition_by=upper(r.name)` where `r` is reachable
  only across a join of unproven arity, under `"broadcast"` or `"error"` mode
- **THEN** the query fails with the partition-key attributability error naming the
  leaf, the hop and the remedy

#### Scenario: Aggregate-bearing inline key rejected
- **WHEN** a query over `[region]` selects, as a measure, an aggregate declaring
  `partition_by=CASE WHEN sum(amount, partition_by=city) > 100 THEN 'hi' ELSE 'lo' END`
  and no query computed dimension has that expression
- **THEN** it fails at plan time with the partition-key error naming the key and the
  computed-dimension remedy, because `[region]` does not determine the inner grain
  `city`; the same key over `[region, city]` executes with the values of declaring it as
  a computed dimension and naming it in `partition_by=`, and the same key equal to a
  query computed dimension's expression executes as that dimension

### Requirement: Determined partition keys execute as their by-name spelling
A partition key that the grain it is judged against determines (`queries/semantics` Axiom 5) but that is not a member of that grain SHALL execute with the values of the by-name spelling: the same query with the key declared as a computed dimension (a time dimension, for a bucket) and named in `partition_by=`, minus that dimension's column. A grain determines a key that has one value per cell. That is a member, a literal, a calendar-coarser bucket of a member bucket over the same source (granularities that nest, custom ones included), a field the members pin over provably to-one hops, an aggregate whose grain it determines, a transform whose result grain it determines, or a row-level combination of these. The query grain SHALL stay as written. The reader SHALL evaluate the key at each of its cells and read the partitioned value there, so no other term — no sibling's grain, value or supply, no population inference, no transform domain, no result column, no response metadata, no row count — SHALL depend on whether the key is spelled inline. A calendar-coarser key SHALL be read from the member bucket it nests over, never from the raw source, so a spine cell with no source row carries it too. A key pinned across a to-one hop that is not trusted SHALL follow the policy for any input read across such a hop: it SHALL never split or multiply a cell on data violating the declared cardinality, and SHALL fail with the typed untrusted-relationship error under `to_many_handling: "error"`. A cross-dataset aggregate's key SHALL be carried in both the reader's and the home's coordinates, and SHALL resolve per the mode exactly as the by-name spelling's key does (`queries/attribution-modes` › Unattributable explicit partition keys resolve per the mode). The rule SHALL hold in every combined position — measure, composite, transform input, measure-typed filter and order key — and in the re-aggregation-operand and computed-dimension positions.

Values below are on the DEV-2119 `orders` fixture (Paris EU 10, Berlin EU 20, NYC US 30, paris US 40, berlin EU 50, NYC US 60; customers 1 North spend 100, 2 South 200, 3 North 300; orders of customer 1: 10, 20, 60, of 2: 30, 40, of 3: 50), executed on SQLite and DuckDB. `BAND45` is `CASE WHEN sum(orders.amount, partition_by=orders.city) > 45 THEN 'hi' ELSE 'lo' END`.

#### Scenario: An expression of a dimension
- **WHEN** a query over `[orders.region, orders.city]` selects `sum(orders.amount, partition_by=lower(orders.city))`
- **THEN** it returns Berlin 70, Paris 50, berlin 70, NYC 90 and paris 50, equal to declaring `lower(orders.city)` as a dimension and naming it in `partition_by=`, and its columns are exactly `orders.region`, `orders.city` and the measure

#### Scenario: A key carrying an attached aggregate
- **WHEN** a query over `[orders.region, orders.city]` selects `sum(orders.amount, partition_by=CASE WHEN sum(orders.amount, partition_by=orders.city) > 35 THEN 1 ELSE 0 END)`
- **THEN** it returns Berlin 30, Paris 30, berlin 180, NYC 180 and paris 180, equal to the by-name spelling

#### Scenario: A key carrying a transform
- **WHEN** a query over `[orders.region, orders.city]` selects `sum(orders.amount, partition_by=CASE WHEN rank(sum(orders.amount, partition_by=[orders.region, orders.city]), partition_by=orders.region, direction='desc') = 1 THEN 'top' ELSE 'rest' END)`
- **THEN** it returns Berlin 70, Paris 70, berlin 140, NYC 140 and paris 70, equal to the by-name spelling

#### Scenario: A key whose inner aggregate is ungrained
- **WHEN** a query over `[orders.region]` selects `sum(orders.amount, partition_by=sum(orders.amount))`
- **THEN** the inner aggregate takes the query grain, the key is determined, and each region carries the total over the regions sharing its own total — EU 80 and US 130 — by executed values

#### Scenario: Filter and order positions
- **WHEN** the query over `[orders.region, orders.city]` with the measure `sum(orders.amount)` filters `sum(orders.amount, partition_by=lower(orders.city)) > 60`, and separately orders by `sum(orders.amount, partition_by=lower(orders.city))` descending then by `orders.city`
- **THEN** the filter keeps exactly Berlin, berlin and NYC with their unfiltered `sum(orders.amount)` values, and the order lists NYC first, then the two berlin cities, then the two paris cities, equal row for row to the by-name spelling; neither query has a column for the key

#### Scenario: A sibling never observes the key
- **WHEN** a query over `[orders.region, orders.city]` with the measures `sum(orders.amount)` and `count(orders.*)` adds `sum(orders.amount, partition_by=lower(orders.city))`, with the population named and again omitted
- **THEN** the rows, the sibling values, the row count and the response's columns and metadata are those of the query without it, plus the one added measure column

#### Scenario: A field pinned over a to-one hop
- **WHEN** a query over `[orders.customers.id]` selects `sum(orders.amount, partition_by=orders.customers.region)`
- **THEN** it returns 1 → 140, 2 → 70 and 3 → 140, equal to the by-name spelling

#### Scenario: A pinned key across an untrusted hop on violating data
- **WHEN** the `customers` table holds a second row for customer 1 with another region, the relationship from `orders` is not trusted, and a query over `[orders.customer_id]` selects `sum(orders.amount, partition_by=orders.customers.region)`
- **THEN** under the default mode each `orders.customer_id` appears in exactly one row and no order's amount is counted twice; under `to_many_handling: "error"` the query fails with the typed untrusted-relationship error; with the relationship marked trusted it returns the by-name spelling's values on clean data

#### Scenario: A calendar-coarser bucket
- **WHEN** a query over `[orders.region]` with the time dimension `orders.created_at` at month selects `sum(orders.amount, partition_by=date_trunc('year', orders.created_at))`
- **THEN** every 2025 row carries 150 and the 2024-12 row 60, equal to the by-name spelling; with `date_trunc('week', orders.created_at)` as the key it fails with the partition-key error naming the bucket

#### Scenario: A calendar-coarser bucket on the time spine
- **WHEN** the same measure runs over the time spine at month from 2024-11 through 2025-03
- **THEN** 2024-11, which has no orders, carries 60, its year's total, and every other month carries its year's total as above

#### Scenario: A finer key in the re-aggregation operand position
- **WHEN** a query over `[orders.region]` selects `avg(sum(orders.amount, partition_by=[orders.region, BAND45]))`
- **THEN** it returns EU 40 and US 65

#### Scenario: A cross-dataset aggregate
- **WHEN** a query over `[orders.customers.region]` selects `sum(customers.spend, partition_by=lower(customers.region))`, with the mode omitted and again under `"error"`
- **THEN** it returns North 400 and South 200 in both runs, equal to the by-name spelling

#### Scenario: A cross-dataset key unattributable from the home
- **WHEN** a query over `[orders.city]` selects `sum(customers.spend, partition_by=lower(orders.city))`
- **THEN** with the mode omitted it returns the by-name spelling's associated values, and under `"error"` it fails with the typed partition-key error naming the key, as the by-name spelling does

#### Scenario: An undetermined key keeps its error
- **WHEN** a query over `[orders.region]` selects `sum(orders.amount, partition_by=upper(orders.city))`, or `sum(orders.amount, partition_by=BAND45)`
- **THEN** each fails at plan time with the partition-key error naming the key and the remedy of adding it as a (computed) dimension, never with an internal join-back failure

#### Scenario: A re-aggregation partitioned by its own operand
- **WHEN** a query over `[orders.region]` on orders created EU 2024-01-05 10:00 and 2024-01-20 11:00, US
  2024-02-10 12:00 and 2024-02-25 09:00, and NULL region 2024-03-15 08:00 selects
  `max(min(orders.created_at, partition_by=orders.region), partition_by=min(orders.created_at, partition_by=orders.region))`
- **THEN** it returns EU 2024-01-05 10:00, US 2024-02-10 12:00 and the NULL region 2024-03-15 08:00 on SQLite and
  DuckDB, equal to the by-name spelling, and the same values when it is consumed in a measure-typed filter, as an
  order key, or as the value of a computed dimension

#### Scenario: A re-aggregation partitioned by a transform
- **WHEN** a query with a month time dimension on `orders.order_date`, over one order per month (2024-03 10,
  2024-04 20, 2025-03 30, 2025-04 40) and a fiscal year starting in April, selects
  `max(sum(orders.amount), partition_by=time_shift(sum(orders.amount), -1, 'fiscal_year'))`
- **THEN** it returns 20, 20, 30 and 40 on SQLite and DuckDB: the two months with no prior-year value share their
  maximum

#### Scenario: An aggregate key the query grain does not determine keeps its error in every position
- **WHEN** a query over `[orders.region]` consumes
  `sum(orders.amount, partition_by=sum(orders.amount, partition_by=orders.status))` as a measure, as an order key or
  as a transform input, or selects
  `max(sum(orders.amount, partition_by=orders.city), partition_by=sum(orders.amount, partition_by=orders.status))`
- **THEN** each fails at plan time with the typed partition-key error naming the key, never an internal error

#### Scenario: A key aggregate carrying its own attached parameter
- **WHEN** a query over `[orders.region]`, on an `orders` table holding North ok 45, North ok 20, North new 20,
  North ok 20, South new 25, South ok 25 and South ok 60 (region, status, amount), names the key
  `K = weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=orders.status), partition_by=orders.region)`
  and selects `sum(orders.amount, partition_by=K)`, and separately
  `weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=K))`
- **THEN** the first returns North 105 and South 110 and the second North 105/4 and South 110/3 on SQLite and DuckDB —
  `K` is North 15350/555 and South 15575/385, so each region keeps its own partition — and the same values when `K` is
  spelled without its own `partition_by=`, taking the query grain

#### Scenario: A key aggregate carrying its own parameter in every consumer position
- **WHEN** the same query over `[orders.region]` with the measure `count(orders.*)` filters
  `sum(orders.amount, partition_by=K) > 107`, separately orders by `sum(orders.amount, partition_by=K)` descending,
  separately filters `weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=K)) > 30`, separately selects
  `K` and `sum(orders.amount, partition_by=K)` as two measures, and separately declares `K` as a computed dimension
  beside each of these
- **THEN** each filter keeps only South with `count(orders.*)` 3, the order lists South then North, the two measures
  return `K` North 15350/555 and South 15575/385 beside North 105 and South 110, and declaring `K` as a computed
  dimension changes none of these values

#### Scenario: A key aggregate carrying its own parameter inside an expression key
- **WHEN** the same query over `[orders.region]` selects
  `sum(orders.amount, partition_by=CASE WHEN K > 20 THEN 1 ELSE 0 END)`
- **THEN** both regions fall in one partition and it returns North 215 and South 215 on SQLite and DuckDB

#### Scenario: A key aggregate at exactly the query grain computes in the reading plan
- **WHEN** the same query over `[orders.region]` selects `K` alone
- **THEN** it returns North 15350/555 and South 15575/385, computed in the plan that reads it with no separate producer
  for it, its SQL unchanged

#### Scenario: A key aggregate carrying its own parameter the query grain does not determine keeps its error
- **WHEN** the same `orders` table is queried over `[orders.status]` selecting `sum(orders.amount, partition_by=K)`
- **THEN** it fails at plan time with the typed partition-key error naming `K`, never an internal error

### Requirement: A dataset as a partition key is its row identity

A `partition_by=` key of an aggregation or of a rank-family transform written `D.*`, or `A.<route>.*` reaching dataset `D`, SHALL stand for `D`'s **row identity**: the fields of its primary key, else of a key unique by construction (a grouped stage's complete grain), each reached by the same path as `D`; a composite key SHALL stand for all of its fields. Grain, attribution and association SHALL treat these keys exactly as the same fields written out. A key written `D` or `A.<route>` that is no name the query declares, no model-scoped metric and no field, and that names a dataset or reaches one, SHALL be read as its star form, and the response SHALL carry one `DATASET_PARTITION_KEY` normalization warning naming the written key and its star form. A dataset key whose dataset has no row identity — no primary key and no key unique by construction, a unique key never standing in — SHALL fail with `PartitionKeyWithoutPrimaryKeyError` naming the dataset as the query spells it (a stage by its own name, never an internal one) and suggesting declaring `primary_key` on it; a keyless dataset's other uses SHALL behave as before.

#### Scenario: A dataset key equals its primary key
- **WHEN** `partsupp` (primary key `part_key`, `supp_key`) has a relationship to `part` (primary key `part_key`), and a query with `population: "partsupp"` grouped by `part.manufacturer` measures `avg(min(partsupp.supply_cost, partition_by=part.*))`
- **THEN** it returns the same rows and values as the same query with `partition_by=partsupp.part_key`

#### Scenario: A dataset key through a path
- **WHEN** `lineitem` has a relationship to `part`, and a query with `population: "lineitem"` grouped by `lineitem.ship_mode` measures `avg(max(lineitem.quantity, partition_by=lineitem.part.*))`
- **THEN** it returns the same rows and values as the same query with `partition_by=lineitem.part.part_key`

#### Scenario: A composite primary key stands for all its fields
- **WHEN** `lineitem` has a relationship to `partsupp`, and a query with `population: "lineitem"` grouped by `lineitem.ship_mode` measures `avg(count(lineitem.*, partition_by=lineitem.partsupp.*))`
- **THEN** it returns the same rows and values as the same query with `partition_by=[lineitem.partsupp.part_key, lineitem.partsupp.supp_key]`

#### Scenario: A rank-family transform takes a dataset key
- **WHEN** a query with `population: "lineitem"` grouped by `lineitem.part.part_key` and `lineitem.ship_mode` measures `rank(sum(lineitem.quantity), partition_by=lineitem.part.*, direction='desc')`
- **THEN** it returns the same rows and values as the same query with `partition_by=lineitem.part.part_key`

#### Scenario: A bare dataset key is read as its star form
- **WHEN** the queries of "A dataset key equals its primary key" and "A dataset key through a path" are written with `partition_by=part` and `partition_by=lineitem.part`
- **THEN** each returns the rows of its star form, and its response carries one `DATASET_PARTITION_KEY` warning naming the written key and its star form

#### Scenario: A keyless dataset is refused as a key
- **WHEN** `orders` has a relationship to `notes`, which declares no primary key, and a query measures `sum(orders.amount, partition_by=orders.notes.*)`
- **THEN** it fails with `PartitionKeyWithoutPrimaryKeyError` naming `notes` and suggesting declaring `primary_key` on it

#### Scenario: A stage grouped by one dimension is a dataset key
- **WHEN** stage `s1` (population `lineitem`) groups by `lineitem.ship_mode` alone with `sum(lineitem.quantity)` aliased `qty`, and the next stage (population `s1`) measures `avg(max(s1.qty, partition_by=s1.*))`
- **THEN** it returns the same value as the same stage written with `partition_by=s1.ship_mode`, exactly as a stage grouped by two dimensions does with `partition_by=s1.*`

#### Scenario: A unique key is no row identity
- **WHEN** a dataset declares a unique key and no primary key, and a query writes it as `partition_by=D.*`
- **THEN** it fails with `PartitionKeyWithoutPrimaryKeyError` naming the dataset

#### Scenario: A keyless stage is named as the query spells it
- **WHEN** a raw-row stage `s1` is written as `partition_by=s1.*` by the next stage
- **THEN** it fails with `PartitionKeyWithoutPrimaryKeyError` whose message names `s1` and no internal stage name

### Requirement: A relative partition_by is the context grain with keys added or removed

An aggregation's `partition_by=` SHALL accept a **relative** value, `plus(k, …)` or `except(k, …)`, naming at least one key, as its whole value. Its grain SHALL be the aggregation's **context grain** — the grain of the nearest enclosing aggregation, skipping a `first` / `last` over an aggregate whose grain is its operand's, else the query's dimensions — with the keys added (`plus`) or removed (`except`). A transform or window between the aggregation and the enclosing aggregation SHALL NOT change the context grain. Keys SHALL be matched against the context grain as bound keys: names and aliases resolved, paths canonical, `D.*` standing for `D`'s row identity (› A dataset as a partition key is its row identity), and a time field standing for each of its buckets; `except` SHALL remove exactly the members it matches, never a member they merely determine. A `plus` key already in the context grain, or an `except` key absent from it, SHALL change nothing, and every key SHALL still bind as a reference. An ungrained aggregation SHALL keep the query's dimensions as its grain.

A relative aggregation SHALL be exactly the aggregation partitioned by the grain it resolves to: the same values, one computation of the two, every position rule applied to the resolved grain. Its result name SHALL derive from the written text. A dataset metric written with a relative `partition_by=` SHALL be stored as written, SHALL fail at save time when a key does not bind against its dataset, and SHALL resolve in each query that reads it.

#### Scenario: Plus is the query grain plus the key
- **WHEN** on the spine seed a query with the time dimension `orders.order_date` at month selects `avg(sum(orders.amount, partition_by=plus(orders.customer_id)))`
- **THEN** January reads 75 and February 70, the same values and SQL producer as `avg(sum(orders.amount, partition_by=[date_trunc('month', orders.order_date), orders.customer_id]))`

#### Scenario: Except is the query grain minus the key
- **WHEN** a query by `customers.region` with the time dimension `orders.order_date` at month selects `sum(orders.amount, partition_by=except(orders.order_date))`
- **THEN** every N row reads 170 and the S row 50, as `sum(orders.amount, partition_by=[customers.region])` does

#### Scenario: An except key the query does not group by is ignored
- **WHEN** a query by `customers.region` only selects `sum(orders.amount, partition_by=except(orders.order_date))`
- **THEN** N reads 170 and S 50, as `sum(orders.amount)` does

#### Scenario: A time field removes each of its buckets, a bucket only itself
- **WHEN** on the spine seed with an added order (4, customer 1, 2024-12-20, 5) a query with time dimensions `orders.order_date` at year and at month selects `sum(orders.amount, partition_by=except(orders.order_date))` and `sum(orders.amount, partition_by=except(date_trunc('month', orders.order_date)))`
- **THEN** the first reads 225 on every row; the second reads 5 on the 2024 row and 220 on each 2025 row

#### Scenario: A key not in the context grain is not removed by determination
- **WHEN** a query by `orders.customers.id` and `customers.region` selects `sum(orders.amount, partition_by=except(orders.customers.id))`
- **THEN** each row reads its region's total, `customers.region` kept though `customers.id` determines it

#### Scenario: A relative inner composes with a relative outer
- **WHEN** a query by `customers.region` selects `max(avg(sum(orders.amount, partition_by=plus(orders.customer_id)), partition_by=plus(orders.order_date)))`
- **THEN** N reads 100 and S 50, the same values as `max(avg(sum(orders.amount, partition_by=[customers.region, orders.order_date, orders.customer_id]), partition_by=[customers.region, orders.order_date]))`

#### Scenario: A first or last typed by its operand is skipped
- **WHEN** a query by `customers.region` with the time dimension `orders.order_date` at month selects `sum(last(sum(orders.amount, partition_by=plus(orders.customer_id))))`
- **THEN** it executes with the inner grain `{region, month, customer_id}` — the context the outer `sum` gives, the `last` between them skipped — reading as the absolute spelling of that grain does

#### Scenario: A saved relative metric adapts to each query
- **WHEN** the dataset `orders` saves the metric `avg_per_customer` as `avg(sum(amount, partition_by=plus(customer_id)))`, and queries read `orders.avg_per_customer` by `orders.order_date` month, by `customers.region`, and with no dimensions
- **THEN** they read January 75 and February 70; N 170 and S 50; and 110

#### Scenario: A saved relative metric with an unknown key is refused at save time
- **WHEN** a dataset metric is saved as `sum(amount, partition_by=plus(no_such_field))`
- **THEN** the save fails with the unknown-reference error naming `no_such_field`

#### Scenario: Plus in measure position follows the measure rule
- **WHEN** a query by `customers.region` selects `sum(orders.amount, partition_by=plus(orders.customer_id))` as a measure
- **THEN** it fails with the partition-key error its absolute twin `partition_by=[customers.region, orders.customer_id]` raises

#### Scenario: Malformed relative values are refused
- **WHEN** a query selects an aggregation whose `partition_by=` is `[customers.region, plus(orders.customer_id)]`, `plus(except(orders.order_date))`, or `plus()`
- **THEN** each fails before any SQL runs with a typed error naming the relative form and the remedy

#### Scenario: A relative grain in top-level dimension position is refused
- **WHEN** a query lists the dimension `{"field": "sum(orders.amount, partition_by=plus(orders.customer_id))", "alias": "c"}`
- **THEN** it fails with the explicit-grain error a dimension aggregate without `partition_by=` raises

#### Scenario: A relative grain inside an explicitly grained dimension aggregate resolves
- **WHEN** a query by `orders.customer_id` lists the dimension `{"field": "max(sum(orders.amount, partition_by=plus(orders.order_date)), partition_by=[orders.customer_id])", "alias": "best_day"}` and selects `count(orders.*)`
- **THEN** customer 1 reads `best_day` 100 and customer 2 reads 50

#### Scenario: Relative forms compose with the other aggregation arguments
- **WHEN** a query by month selects `sum(orders.amount, partition_by=except(orders.order_date), window='60d')`, `sum(orders.amount, partition_by=except(orders.order_date)) FILTER (WHERE orders.amount > 60)`, a custom aggregation with `partition_by=except(orders.order_date)`, and `sum(sum(orders.amount, partition_by=plus(orders.customer_id)), window='2m')`
- **THEN** each reads what its absolute twin reads

### Requirement: An inner level may be a finer time bucket

A re-aggregation operand's partition key, written absolutely or through `plus`, SHALL be accepted when it is a time bucket that is not one of the query's time dimensions, a bucket finer than the query's bucket on the same column included; the operand SHALL be grouped on that bucket. Every other position SHALL keep refusing such a key.

#### Scenario: Average daily revenue per month
- **WHEN** a query with the time dimension `orders.order_date` at month selects `avg(sum(orders.amount, partition_by=plus(date_trunc('day', orders.order_date))))`
- **THEN** January reads 75 and February 70, as `avg(sum(orders.amount, partition_by=[date_trunc('month', orders.order_date), date_trunc('day', orders.order_date)]))` does

#### Scenario: A finer bucket outside an operand stays refused
- **WHEN** a query by month on `orders.order_date` selects `sum(orders.amount, partition_by=date_trunc('day', orders.order_date))` as a measure, as a filter and as an order key
- **THEN** each fails with the partition-key error naming the bucket

### Requirement: A filled inner level crosses its fill set with the other keys' tuples

A member of a re-aggregation operand's grain that is finer than its consumer SHALL be **filled** when it is a time-spine bucket (`queries/time-spine` › A filled spine member) or is written `fill(k, V)` or `fill(k)` (`fill(k)` ≡ `fill(k, k)`). The operand's cells SHALL then be its own cells together with every value of the member's fill set crossed with the tuples of the other members, a coarser bucket of the filled member's column derived from it, never crossed; several filled members SHALL cross all their fill sets. A filled cell with no rows SHALL take the inner aggregation's empty value — 0 for the count family, `[]` for `collect`, NULL otherwise — and every transform or window inside the operand SHALL evaluate over the filled cells. Filled cells SHALL change the outer aggregation's values, never the query's rows: the query's row supply SHALL be the unfilled operand's.

`k` SHALL be any row-level expression with a home dataset, and `fill(k)` SHALL take `k`'s own values over that dataset's rows. `fill(k, V)` SHALL take its fill set from `V`, a field reference on a dataset or a query stage, or `k` itself: the distinct non-NULL values of `V` over its dataset's rows that the query's field filters reading that dataset, directly or over its to-one hops, keep, a filter on any other dataset never restricting it. A value SHALL match a cell by SLayer's typed equality of the two values, each read in the query's zone; when `k` is a time bucket, `V`'s values SHALL be bucketed to `k`'s granularity. A fact row whose `k` is NULL SHALL keep its own cell. `V` incomparable with `k`, and a `k` that is aggregate-valued or has no home dataset, SHALL fail at plan time with a typed error. `fill` anywhere other than a member finer than its consumer in a re-aggregation operand or a query dimension (`queries/population` › A filled dimension lists every value of its fill set as a row) SHALL fail with a typed error naming a filled dimension and `population` as remedies.

#### Scenario: Customers without orders count as zero
- **WHEN** on the spine seed a query with the time dimension `orders.order_date` at month selects `avg(coalesce(sum(orders.amount, partition_by=plus(fill(orders.customer_id, customers.id))), 0))`
- **THEN** January reads 50 and February 70/3, customers 2 and 3 counted as 0 in February

#### Scenario: Weekdays from a stage
- **WHEN** a query list's stage `weekdays` lists `calendar.date` over `calendar` filtered to `EXTRACT(DAYOFWEEK FROM calendar.date) <= 5` and `calendar.date in '2025-01'`, and the main query by `customers.region` filtered to `orders.order_date in '2025-01'` selects `avg(coalesce(sum(orders.amount, partition_by=plus(fill(orders.order_date, weekdays.date))), 0))`
- **THEN** N reads 100/23 and S 50/23, the orders filter leaving the 23 weekdays of January in place

#### Scenario: A filled cell takes the empty value
- **WHEN** the customers fill selects, by month, `avg(sum(orders.amount, partition_by=plus(fill(orders.customer_id, customers.id))))`, `avg(count(orders.*, partition_by=plus(fill(orders.customer_id, customers.id))))` and `avg(count_distinct(orders.id, partition_by=plus(fill(orders.customer_id, customers.id))))`
- **THEN** February reads 70, 1/3 and 1/3: a filled `sum` is NULL and `avg` skips it, a filled count is 0

#### Scenario: A fill never adds a query row
- **WHEN** the customers fill query groups by `customers.region` instead of month
- **THEN** the rows are N and S only: region E's customer fills cells inside N's and S's operand, but supplies no row

#### Scenario: A time-bucket key buckets its fill values
- **WHEN** a query by `customers.region` filtered to `orders.order_date in '2025-01'` selects `avg(coalesce(sum(orders.amount, partition_by=plus(fill(date_trunc('week', orders.order_date), calendar.date))), 0))` with `calendar.date` restricted to January by a filter
- **THEN** each region averages over the five ISO weeks January's days fall in, one cell per week, never one per day: N reads 20 and S 10

#### Scenario: Matching a TIMESTAMP key with DATE values
- **WHEN** a dataset's TIMESTAMP field bucketed by day is filled from a DATE field, once without a time zone and once with `time_zone` set
- **THEN** each day value meets the bucket starting at its midnight in the query's zone, and no day is counted twice

#### Scenario: Incomparable fill values are refused
- **WHEN** a query selects `avg(sum(orders.amount, partition_by=plus(fill(orders.customer_id, calendar.date))))`
- **THEN** it fails before any SQL runs with a typed error naming both types

#### Scenario: A fill outside an inner level is refused
- **WHEN** a query by `orders.customer_id` selects `sum(orders.amount, partition_by=[fill(orders.customer_id, customers.id)])`, and another selects `rank(sum(orders.amount), partition_by=[fill(orders.customer_id)])`
- **THEN** both fail with the typed error naming a filled dimension and `population` as remedies

#### Scenario: A fill is the same under every to_many_handling mode
- **WHEN** the customers fill query runs with `to_many_handling` omitted and set to `error`
- **THEN** both return the same rows and values

#### Scenario: An inner level filled from its own values
- **WHEN** on the spine seed a query with the time dimension `orders.order_date` at month selects `avg(coalesce(sum(orders.amount, partition_by=plus(fill(orders.customer_id))), 0))`
- **THEN** January reads 75 and February 35: customer 2, an order customer, counts as 0 in February, and customer 3, who has no order, is no cell

#### Scenario: An expression key on an inner level
- **WHEN** the same query fills `plus(fill(orders.customer_id * 10))`, and another fills `plus(fill(count(orders.*, partition_by=[orders.customer_id])))`
- **THEN** the first reads 75 and 35, and the second fails before any SQL runs with the typed error naming the aggregate-valued key

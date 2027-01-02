# queries/computed-dimensions Specification

## Purpose
Defines computed (expression) dimensions: which expressions are legal as dimensions, how expressions containing explicitly-grained aggregates and transforms over them behave, and the error surface for shapes that are not (yet) expressible.

## Requirements

### Requirement: Measure-dimension symmetry with grain self-containment
Any measure-legal expression SHALL be legal as a computed dimension provided it is grain-self-contained: every aggregate in it carries an explicit `partition_by=` whose keys are attributable from that aggregate's root (local or cross-model alike, over provably many-to-one join hops), and every transform in it applies within such an explicitly-grained subexpression. Once declared, a computed dimension behaves everywhere as a plain dimension: it can be grouped by, banded, filtered on, ordered by, and used as a transform partition.

#### Scenario: Banded partitioned aggregate as a dimension
- WHEN a query declares the dimension `CASE WHEN sum(amount, partition_by=city) > 5000 THEN 'high' ELSE 'low' END`
- THEN rows group by the band, measures aggregate within each band, and executed values are correct

#### Scenario: Expression over two different partition sets
- WHEN a dimension expression combines `sum(x, partition_by=region)` and `sum(y, partition_by=country)` arithmetically
- THEN each aggregate is computed at its own declared grain and the expression is evaluated per row over the two attached values

#### Scenario: Cross-model aggregate source in a dimension expression
- WHEN a dimension expression bands an aggregate whose source crosses a join (e.g. `sum(customers.spend, partition_by=<customer-level dimension>)`)
- THEN rows group by the band with correct executed values and unchanged cardinality

#### Scenario: Used as a transform partition
- WHEN a query declares the computed dimension `ureg` = `upper(region)` and selects `rank(sum(amount), partition_by=ureg, direction='desc')`
- THEN the transform partitions by the dimension's value exactly as `sum(amount, partition_by=ureg)` would, in the measure, aggregation-parameter, filter, order and computed-dimension positions (values per `queries/partitioned-aggregates` › Transform partition keys bind like aggregate partition keys)

### Requirement: Transforms inside dimension expressions
A transform inside a dimension expression SHALL evaluate at the union of its inner aggregates' effective grains — the grain of its containing context — over that grain's domain, exactly as the same expression does as a measure, a filter or an order key (`queries/transforms` › Transforms evaluate over their operand's domain). An inner aggregate's effective grain is its declared `partition_by=` set, plus the query's active time bucket when the aggregate is windowed (`window=`); a `first`/`last` inner aggregate contributes its declared partition set only, less its ranking key when that key is an exact member (`queries/semantics` › A ranked aggregation's grain drops its ranking key). Each inner aggregate is computed at its own effective grain and broadcast to the union-grain rows; when all inner aggregates share one grain the union degenerates to that grain (behavior unchanged). The rule is recursive: a nested transform evaluates at the union of its OWN inner aggregates' grains and its result is broadcast into the containing union like any other grained value. Keyword references on the transform (e.g. an explicit `partition_by=`) SHALL resolve against the union grain. A time-ordered transform (e.g. `cumsum`, `lag`, `time_shift`) inside a dimension expression SHALL fail with a clear error when its evaluation grain does not contain its time-ordering key — never duplicated result rows. When a windowed inner aggregate contributes the active time bucket, that synthesized bucket IS the query's bucketed time dimension — one dimension for all grain purposes (union membership, deduplication, attachment keys) — and a mixed-grain transform with a windowed inner aggregate but no resolvable time dimension SHALL fail with the same time-resolution error as windowed measures; single-grain windowed and `first`/`last` inner aggregates remain legal.

#### Scenario: Rank of partitions as a bandable dimension
- WHEN a query declares the dimension `rank(sum(revenue, partition_by=region), direction='desc')`
- THEN each row carries its region's rank among all regions by total revenue, and grouping or banding by that rank is legal and correct

#### Scenario: Context grain distinguishes dimension use from measure use
- WHEN `rank(sum(revenue, partition_by=region), direction='desc')` is used once as a dimension and once as a measure in otherwise identical queries
- THEN both forms rank the regions at region grain, each row carrying its region's rank

#### Scenario: Different grains in one transform union and broadcast
- WHEN a dimension expression applies a transform over an arithmetic of two aggregates at different partition grains (e.g. `rank(sum(a, partition_by=region) - sum(b, partition_by=city), direction='desc')`)
- THEN each aggregate is computed at its own declared grain, both are broadcast to the (region, city) union rows, the transform evaluates over exactly those rows, and executed values are correct

#### Scenario: Keyless grain in a mixed transform
- WHEN a dimension expression ranks a share-of-total, e.g. `rank(sum(amount, partition_by=region) / sum(amount, partition_by=[]), direction='desc')`
- THEN the overall total broadcasts to every region row, the ratio and rank evaluate per region, and executed values are correct

#### Scenario: A subset grain computes at its own grain
- WHEN a mixed-grain transform combines an aggregate at the union grain with one at a strictly coarser grain (e.g. `rank(sum(a, partition_by=[region, city]) - sum(a, partition_by=region), direction='desc')`)
- THEN the union-grain aggregate is computed directly at the union grain while the coarser one is computed at its own grain and broadcast, and executed values are correct

#### Scenario: Nested transform evaluates at its own grain
- WHEN a mixed-grain transform contains a nested transform over a strictly coarser grain (e.g. `rank(cumsum(sum(a, partition_by=[region, ordered_at])) - sum(b, partition_by=city), direction='desc')`)
- THEN the inner transform evaluates over its own grain's rows (the cumulative sum accumulates across that grain's time buckets, not across union rows) before broadcasting into the union, and executed values are correct

#### Scenario: Temporal transform without its time axis in the grain fails cleanly
- WHEN a dimension expression applies a time-ordered transform over aggregates whose union grain lacks the transform's time-ordering key (e.g. `cumsum(sum(amount, partition_by=[region, city]))` in a query with a monthly time dimension)
- THEN the query fails with a clear error directing the author to include the time key in `partition_by`, and never returns duplicated rows

#### Scenario: Explicit transform partition over union rows
- WHEN a mixed-grain transform declares `partition_by=` naming a key of the union grain (e.g. `rank(sum(a, partition_by=region) - sum(b, partition_by=city), partition_by=region, direction='desc')`)
- THEN the transform partitions the union-grain rows by the declared key, and executed values are correct

#### Scenario: Transform keyword outside the union grain fails cleanly
- WHEN a mixed-grain transform declares `partition_by=` naming a key not in the union grain
- THEN the query fails with a clear reference error, not an internal producer-slot error

#### Scenario: Union attach is cardinality-neutral on the complete union grain
- WHEN a query runs with and without a mixed-grain transform dimension
- THEN the attach joins on the complete union grain, and both runs return the same rows with identical values in all shared columns

#### Scenario: Same mixed-grain transform as dimension and measure in one query
- WHEN the same mixed-grain transform expression appears both as a dimension and as a measure
- THEN both forms evaluate over the union grain's domain and carry the same value in every row of one result

#### Scenario: Different grains in one transform are deferred, not misgrained
- WHEN a mixed-grain transform's inner aggregates include a `window=` or `first`/`last` aggregation at a different grain than a sibling aggregate
- THEN the query is no longer deferred: each aggregate is computed at its own effective grain (a windowed one contributing the active time bucket) and broadcast to the union rows, returning correct executed values — never a misgrained value and never the former not-yet-supported error

#### Scenario: A windowed inner aggregate contributes the time bucket to the union
- WHEN a dimension expression applies a transform over `sum(a, window='90d', partition_by=region) - sum(b, partition_by=region)` in a query with a month time dimension
- THEN the union grain is (region, month bucket), the plain region total broadcasts across the region's buckets, and executed values are correct

#### Scenario: First/last inner aggregate mixes with a different-grain sibling
- WHEN a dimension expression applies a transform over `last(a, partition_by=region) - sum(b, partition_by=city)`
- THEN the union grain is (region, city), each value broadcasts from its own grain, and executed values are correct

#### Scenario: Windowed inner aggregate without a resolvable time dimension fails
- WHEN such a transform-in-dimension contains a windowed inner aggregate but the query has no resolvable time dimension
- THEN the query fails with the same clear time-resolution error as windowed measures

### Requirement: First and last inside dimension expressions
`first`/`last` aggregations with `partition_by=` SHALL be legal inside dimension expressions. A `first`/`last` over an aggregate SHALL be legal there without `partition_by=`: its default grain is its operand's, never the query's dimensions (`queries/semantics` › first and last over an aggregate rank their operand's cells).

#### Scenario: Latest timestamp per partition as a dimension
- WHEN a query declares the dimension `last(ordered_at, partition_by=region)`
- THEN every row carries its region's latest order timestamp and rows group by it correctly

#### Scenario: A second-order last as a dimension
- WHEN a query over a month time dimension declares the dimension `last(sum(amount, partition_by=[region, ordered_at]))`
- THEN every row carries its region's latest monthly total, rows group by it correctly, and the values equal the former transform reading

### Requirement: Windowed aggregations inside dimension expressions
`window=` aggregations with `partition_by=` SHALL be legal inside dimension expressions, evaluated per the partition keys plus the query's active time bucket; the time bucket need not itself be a selected dimension.

#### Scenario: Rolling partition total as a dimension
- WHEN a query with a resolvable time dimension declares a dimension banding `sum(revenue, window='90d', partition_by=region)`
- THEN each row is banded by its region's trailing-90-day total as of the row's time bucket

#### Scenario: Fails cleanly without a time dimension
- WHEN such a dimension is declared in a query with no resolvable time dimension
- THEN the query fails with the same clear time-resolution error as windowed measures

### Requirement: Computed dimensions cross stage boundaries as plain columns
A computed dimension derived from aggregation and banding SHALL be consumable by downstream query stages exactly like a stored column, and internal placeholder names MUST never appear in public schemas, response metadata, or emitted SQL column names.

#### Scenario: Downstream stage consumes a regrouped dimension
- WHEN a multi-stage query's earlier stage produces an aggregation-banded dimension and a later stage selects, filters on, orders by, and re-aggregates over it
- THEN the later stage behaves as if the column were stored, with correct executed values

#### Scenario: No internal names leak
- WHEN any query using computed dimensions over aggregates runs
- THEN result keys, stage schemas, and emitted SQL contain no internal placeholder prefixes

### Requirement: Computed dimensions coexist with transform measures
A grain-self-contained computed dimension (one whose aggregates all carry explicit `partition_by=`) SHALL be legal in the same query as transform measures — `time_shift`, `change`, `change_pct`, `cumsum`, `lag`, `lead`, `consecutive_periods`, and rank-family transforms of a measure — alone and alongside plain and partitioned measures, with correct executed values and unchanged result cardinality.

#### Scenario: Banded dimension with a time-shift measure
- WHEN a query groups by a dimension banding `sum(amount, partition_by=city)` and selects `time_shift(sum(amount), periods=-1)` over a month time dimension
- THEN each row carries the previous month's total for its (band, other-dimension) group, and the band values match the same query without the transform measure

#### Scenario: Banded dimension with change and change_pct
- WHEN the same banded dimension is combined with `change(sum(amount))` or `change_pct(sum(amount))`
- THEN the derived values equal the hand-computed difference (or ratio) between the group's bucket and its previous bucket

#### Scenario: Banded dimension with a running total
- WHEN the same banded dimension is combined with `cumsum(sum(amount))`
- THEN each row carries the running total accumulated within its (band, other-dimension) group across time buckets

#### Scenario: Bare partitioned aggregate as a dimension with a transform measure
- WHEN a query groups directly by `sum(amount, partition_by=city)` as a dimension and selects a transform measure
- THEN the query executes with correct values for both

#### Scenario: Transform-root dimension with a transform measure
- WHEN a query groups by `rank(sum(amount, partition_by=city), direction='desc')` as a dimension and selects a transform measure
- THEN the producer-grain rank and the query-grain transform are both correct in one result

#### Scenario: Alongside a partitioned measure
- WHEN a computed dimension over a partitioned aggregate, a partitioned measure (`partition_by=`), and a transform measure appear in one query
- THEN all three are correct by executed values, each equal to its value when queried alone

#### Scenario: Adding a transform measure is cardinality-neutral
- WHEN a query with an aggregation-derived dimension (banded, bare, or transform-root) runs with and without an additional transform measure
- THEN both runs return the same rows and identical values in all shared columns

### Requirement: Transform grain includes every dimension
The grain at which a transform measure evaluates SHALL include every projected dimension of the query — plain columns, derived columns, computed expressions, and aggregation-derived dimensions alike — and SHALL exclude time buckets (the transform's ordering axis) and attached partitioned-measure values. Rank-family transforms keep their default of ranking across the whole result set; an explicit `partition_by=` on a transform always takes precedence.

#### Scenario: Running total partitions by a computed dimension
- WHEN a query groups by a computed expression dimension and a plain dimension and selects `cumsum(sum(amount))` over a time dimension
- THEN the running total accumulates separately per (expression value, plain value) group, not across the expression dimension's groups

#### Scenario: Attached partitioned-measure value never widens the grain
- WHEN a query selects a partitioned measure alongside any transform measure
- THEN the attached value participates in neither the transform's partition nor a shifted re-aggregation's grouping, and the transform's value is unchanged by adding the partitioned measure

#### Scenario: Explicit partition_by on the transform wins
- WHEN a transform declares an explicit `partition_by=`
- THEN the transform partitions exactly by the declared keys regardless of the query's dimensions

### Requirement: Filters compose across attach and transform phases
When a query carries an aggregation-derived dimension, top-level AND conjuncts of a single filter string SHALL split and route independently, each to its own phase: a predicate over the computed dimension applies at its established placement, a predicate over a transformed value applies to the final result, and a plain row predicate copies into the producer and consumer. A single predicate whose operands share no scope (e.g. joined by OR across phases) SHALL fail with the established split-the-filter error.

#### Scenario: Filter on a shifted value with a banded dimension
- WHEN a query with a banded dimension filters on `change(sum(amount)) > 0`
- THEN only groups whose value grew survive, band values are unchanged, and no internal placeholder appears in the emitted SQL

#### Scenario: Conjunction splits across phases
- WHEN one filter string ANDs a predicate on the banded dimension with a predicate on a shifted value
- THEN each conjunct routes to its own phase and the result equals applying the two filters separately

#### Scenario: Conjunction with a row-level predicate splits too
- WHEN one filter string ANDs a predicate on the banded dimension with a plain row predicate (`band = 1 and status = 'ok'`)
- THEN the row conjunct copies into the producer and consumer, the band conjunct applies at the final stage, and the result equals applying the two filters separately

#### Scenario: Unsplittable mixed predicate still fails closed
- WHEN one filter string ORs a predicate on the banded dimension with a predicate from another phase
- THEN the query fails with the established split-the-filter directive

### Requirement: Aggregation-derived dimensions coexist with windowed and ranked measures
An aggregation-derived dimension (banded, bare partitioned aggregate, or transform-root) SHALL be legal in the same query as bare windowed (`window=` without `partition_by=`) and bare `first`/`last` measures, with correct executed values, unchanged result cardinality, and each measure equal to its value when queried alone.

#### Scenario: Banded dimension with a bare windowed measure
- WHEN a query groups by a dimension banding `sum(amount, partition_by=city)` and selects `sum(amount, window='1y')` over a month time dimension
- THEN both the band and the rolling total are correct by executed values in one result

#### Scenario: Bare partitioned aggregate as a dimension with a bare last measure
- WHEN a query groups directly by `sum(amount, partition_by=city)` as a dimension and selects `last(amount)`
- THEN the query executes with correct values for both

#### Scenario: Transform-root dimension with a bare windowed or ranked measure
- WHEN a query groups by `rank(sum(amount, partition_by=city), direction='desc')` as a dimension and selects a bare windowed or bare `first`/`last` measure
- THEN the producer-grain rank and the measure are both correct in one result

#### Scenario: Adding a bare windowed or ranked measure is cardinality-neutral
- WHEN a query with an aggregation-derived dimension runs with and without an additional bare windowed or `first`/`last` measure
- THEN both runs return the same rows and identical values in all shared columns

#### Scenario: A dual-role aggregate coexists with a bare windowed measure
- WHEN the same partitioned aggregate appears inside a computed dimension and as a selected measure, alongside a bare windowed measure
- THEN all three values are correct and the dimension's grain treatment of the shared aggregate is unaffected by its measure role

### Requirement: Every dimension kind enters a windowed or ranked grain
A bare windowed or `first`/`last` measure SHALL compose with every legal dimension kind — plain columns, derived columns, scalar-expression computed dimensions, and aggregation-derived dimensions — with the measure evaluated at the full projected grain of the query — a ranked one less its ranking key when that key is a query dimension (`queries/semantics` › A ranked aggregation's grain drops its ranking key).

#### Scenario: Scalar-expression dimension with a bare windowed measure
- WHEN a query groups by `lower(city)` and selects `sum(amount, window='1y')` over a month time dimension
- THEN each (expression value, month) group carries its rolling total, correct by executed values

#### Scenario: Scalar-expression dimension with a bare last measure
- WHEN a query groups by `lower(city)` and selects `last(amount)`
- THEN each expression group carries its value at the latest ranking timestamp, correct by executed values

#### Scenario: A temporal dimension that is the default ranking key is dropped
- WHEN a query groups by `lower(city)` and the raw `created_at` and selects `last(amount)`
- THEN the default ranking key `created_at` is dropped from the grain: each expression group carries its value at its latest `created_at`, broadcast onto every `created_at` row of the group with no warning

### Requirement: Grain self-containment error surface
Expressions that are not grain-self-contained SHALL fail with clear errors naming the offending construct: a bare aggregate without `partition_by=`, and an aggregate whose partition keys or inputs are not attributable from its root. Two deliberate, permanent type rules govern transforms in dimension position — they are typed residue of the closure axiom, not deferrals, and their errors SHALL cite no tracking issue: a transform inside a dimension expression SHALL have at least one aggregate in its input (a transform acts on aggregates), and every aggregate contained in such a transform SHALL declare `partition_by=` explicitly — the ungrained default (the query's dimensions) would include the dimension being defined, a self-referential grain. The two violations SHALL raise distinct errors, each naming its own remedy.

#### Scenario: Bare aggregate in a dimension is rejected
- WHEN a dimension expression contains an aggregate with no `partition_by=`
- THEN the query fails with an error stating that aggregates in dimension expressions must declare `partition_by=`

#### Scenario: Aggregate over an attached value executes
- WHEN a dimension expression aggregates over a subexpression that itself contains a partitioned aggregate
- THEN the query executes as a second-order re-aggregation (lifted by DEV-1847), with correct executed values

#### Scenario: Unattributable partition key in a dimension expression is rejected
- WHEN a dimension expression's aggregate declares a partition key reachable from its root only across a join with unproven arity
- THEN the query fails with a clear error naming the key and the remedy

#### Scenario: Transform without an aggregate input in a dimension is rejected
- **WHEN** a dimension expression contains a transform over a row-level input
  (for example `cumsum(amount)`)
- **THEN** the query fails with a typed error stating that a transform in a
  dimension expression must wrap an aggregate, with no issue reference in the
  message

#### Scenario: Transform over an ungrained aggregate in a dimension is rejected
- **WHEN** a dimension expression contains a transform wrapping an aggregate
  with no `partition_by=` (for example `cumsum(sum(amount))`)
- **THEN** the query fails with a typed error naming the explicit-`partition_by`
  remedy and the self-containment rationale, with no issue reference

#### Scenario: Mixed grained and ungrained aggregates under one transform are rejected
- **WHEN** a dimension-position transform's input combines one aggregate that
  declares `partition_by=` with one that does not
- **THEN** the query fails with the explicit-`partition_by` error naming the
  ungrained aggregate, never partially compiling

### Requirement: Nested attaches render inside CTE bodies
A row regroup attach (computed dimension), a partitioned-aggregate combined attach, and a re-rooted `first`/`last` sub-plan that itself carries producers SHALL each compile and execute correctly when nested where the plan renders as a single CTE body (a non-final query stage, or inside another producer): their internal relations hoist into the enclosing statement's one flat `WITH`. No not-yet-supported coexistence guard remains for these shapes, and result cardinality is unchanged by the nesting.

#### Scenario: Computed-dimension row attach in a non-final stage executes
- WHEN a multi-stage query's earlier stage groups by a dimension banding a partitioned aggregate and a later stage consumes the result
- THEN the query executes with correct values and the earlier stage's producer relations appear in the statement's single flat `WITH`

#### Scenario: Partitioned combined attach in a non-final stage executes
- WHEN a multi-stage query's earlier stage selects a partitioned-aggregate measure and a later stage consumes the result
- THEN the query executes with correct values, never the former CTE-body deferral error

#### Scenario: Re-rooted first/last sub-plan with its own producers executes
- WHEN a `first`/`last` aggregate's sub-plan itself requires producer relations and the whole plan renders as a CTE body
- THEN the sub-plan's relations hoist and the query executes with correct values

#### Scenario: One flat WITH per emitted statement
- WHEN any query with nested attaches in CTE bodies renders
- THEN the emitted SQL contains exactly one flat `WITH` chain — never a `WITH` nested inside a CTE definition

#### Scenario: Nesting is cardinality-neutral
- WHEN such a multi-stage query's later stage runs with and without the earlier stage's nested attach
- THEN both runs return the same rows and identical values in all shared columns

#### Scenario: The lifted CTE-body guards leave no residue
- WHEN the package sources are scanned for the former CTE-body deferral errors
- THEN no reference to them remains

### Requirement: An aggregate expression shared by a computed dimension and another position evaluates per position
When the same explicitly grained aggregate expression — a partitioned aggregate, a re-aggregation, a transform over them, or a cross-model re-aggregation — appears inside a computed dimension AND in another position of the same query (measure, measure-typed filter conjunct, order target), each occurrence SHALL evaluate as that position defines it: inside the dimension at row scope, broadcast onto the rows its grain determines; elsewhere at query grain (Axiom 13). The shared expression SHALL be computed once (one producer) and the query SHALL execute with correct values or fail with a typed query error — never an internal placeholder, materialisation, hidden-slot, name-collision or join-back error. Filtering or ordering by the computed dimension's NAME uses its banded output; filtering or ordering by the underlying expression uses the expression's value.

Oracles below use the DEV-1847 `sales` fixture with `R` = `avg(sum(amount, partition_by=[city, region]), partition_by=region)` (North 45, South 70, East 60, Gap 10, Void NULL), `rlevel` = `CASE WHEN R > 50 THEN 'hi' ELSE 'lo' END`, `tlevel` = `CASE WHEN rank(R, direction='desc') > 1 THEN 'top' ELSE 'rest' END`, and `tot` = `sum(amount)`.

#### Scenario: Re-aggregation in a dimension and a measure-typed filter
- WHEN a query over dimensions `[region, rlevel]` selects `tot` and filters on `R < sum(amount)`
- THEN the rows are East/hi 180, Gap/lo 20, North/lo 90, South/hi 140 (Void's NULL fails the predicate), and the filter `R > sum(amount)` returns zero rows without error

#### Scenario: Re-aggregation in a dimension and an order target
- WHEN the same query is ordered by `R` descending
- THEN rows arrive South, East, North, Gap, then Void

#### Scenario: Re-aggregation in a dimension and a measure
- WHEN the same query also selects `R` as a measure
- THEN `R` per row equals the per-region values above and `rlevel` agrees with it

#### Scenario: Transform over a re-aggregation in a dimension
- WHEN a query over dimensions `[region, tlevel]` selects `tot`
- THEN South and Void (NULL rank) are `rest` and East, North and Gap are `top`

#### Scenario: Transform over a re-aggregation in a dimension and elsewhere
- WHEN the `tlevel` query also selects `rank(R, direction='desc')` as a measure, or filters on `rank(R, direction='desc') > 1` or `rank(R, direction='desc') < 4`, or orders by `rank(R, direction='desc')` ascending
- THEN the rank values are South 1, East 2, North 3, Gap 4, Void NULL on every supported dialect; `rank(R, direction='desc') > 1` keeps East, North, Gap; `rank(R, direction='desc') < 4` keeps South, East, North; and the ascending order is South, East, North, Gap, with Void's NULL rank sorting per the dialect's NULL ordering (last outside T-SQL)

#### Scenario: Two dimensions sharing a re-aggregation
- WHEN a query declares both `tlevel` and `rlevel` as dimensions and selects `tot` and `R`
- THEN the rows are South (rest, hi), East (top, hi), North (top, lo), Gap (top, lo), Void (rest, lo) with `tot` unchanged, and no internal name reaches the user

#### Scenario: Ordering by a transform shared with a dimension
- WHEN a computed dimension is `CASE WHEN rank(sum(amount, partition_by=region), direction='desc') > 1 THEN 'top' ELSE 'rest' END` and the query orders by `rank(sum(amount, partition_by=region), direction='desc')` ascending
- THEN rows arrive East, South, North, Gap, with Void's NULL rank sorting per the dialect's NULL ordering (last outside T-SQL), and ordering by the dimension's name instead sorts by its banded value

#### Scenario: Windowed transform over a re-aggregation in a dimension with a filter
- WHEN a monthly query declares the dimension `cumsum(min(<attached operand>, partition_by=region))` and filters on that dimension
- THEN it fails at plan time with the `TimeAxisError` naming `cumsum`, exactly as the same transform over `sum(amount, partition_by=region)` does

#### Scenario: Cross-model re-aggregation in a dimension and a measure-typed filter
- WHEN a `corders` query over dimensions `[customers.regions.name, cl]`, with `cl` banding `avg(sum(amount, partition_by=customer_id), partition_by=customers.regions.name)` at 40, filters on that re-aggregation `< sum(amount)`
- THEN the only row is North/lo with `sum(amount)` 70

### Requirement: Expressions over a computed dimension's whole aggregate evaluate as the dimension's value
When a computed dimension's whole expression is a partitioned aggregate, a re-aggregation or a transform, that expression — alone or inside arithmetic or a scalar call — in measure position (partitioned aggregate, re-aggregation) or order position (all three) SHALL evaluate as the dimension's value per result cell and execute on every supported dialect, never with an internal placeholder, render or partition-key error. The shared aggregate SHALL be computed once and attached once.

Oracles use the DEV-1847 `sales` fixture with `P` = `sum(amount, partition_by=region)` (North 90, South 140, East 180, Gap 20, Void NULL), `R` = `avg(sum(amount, partition_by=[city, region]), partition_by=region)` (North 45, South 70, East 60, Gap 10, Void NULL) and `tot` = `sum(amount)`.

#### Scenario: Arithmetic over a partitioned-aggregate dimension as a measure
- **WHEN** a query over dimensions `[region, rd]`, with `rd` = `P`, declares the measures `P + 1` and `P * 2 + sum(amount)`
- **THEN** `P + 1` is North 91, South 141, East 181, Gap 21, Void NULL and `P * 2 + sum(amount)` is North 270, South 420, East 540, Gap 60, Void NULL

#### Scenario: Arithmetic over a re-aggregation dimension as a measure
- **WHEN** a query over dimensions `[region, rd]`, with `rd` = `R`, declares the measures `R + 1` and `R * 2 + sum(amount)`
- **THEN** `R + 1` is North 46, South 71, East 61, Gap 11, Void NULL and `R * 2 + sum(amount)` is North 180, South 280, East 300, Gap 40, Void NULL

#### Scenario: Arithmetic over an aggregate dimension as an order target
- **WHEN** the `rd` = `P` query orders by `P + 1` descending, and the `rd` = `R` query orders by `R + 1` descending
- **THEN** the first arrives East, South, North, Gap, Void and the second South, East, North, Gap, Void

#### Scenario: Arithmetic over a transform dimension as an order target
- **WHEN** a query over dimensions `[region, rk]`, with `rk` = `rank(P, direction='desc')`, orders by `rank(P, direction='desc') + 1` descending
- **THEN** rows arrive in descending `rk` order

#### Scenario: A finer-grained aggregate dimension read as a measure
- **WHEN** a query over dimensions `[region, x]`, with `x` = `sum(amount, partition_by=[city, region])`, declares the measures `sum(amount, partition_by=[city, region])` and `sum(amount, partition_by=[city, region]) + 1`
- **THEN** on every row the first equals `x` and the second equals `x` plus 1

### Requirement: A named computed dimension keys by its name
A computed dimension with a user-chosen `name` SHALL surface under that name — result key `<name>` in a single query, column `<name>` in any downstream stage or when its query backs a model — whatever its expression, including a bare joined path of any length. A computed dimension without a user-chosen name whose expression is a bare joined path SHALL behave exactly as the plain dotted dimension: result key `<anchor>.<canonical route>.<field>` (`queries/references`), downstream column `<canonical path, __-joined>__<field>`. Every dimension entry SHALL project its own column, including two entries over the same joined path. A query's planned result keys SHALL equal, in projection order, the result keys its rendered SQL returns. A user-chosen name MAY equal a field name of any dataset under every conformance: fields are always qualified and names are bare, so the two never meet. A dimension entry's `alias` SHALL be a user-chosen name whatever it spells — its reference's own route and leaf joined by `_` (`orders_id` on `orders.id`, `customers_region_id` on `customers.region_id`) and a root-relative reference's own leaf included — and SHALL behave in every other respect as any other alias on the same reference. A name equal to its reference's parts joined by `_` SHALL NOT be a user-chosen name when it is the `name` of the deprecated `{expression, name}` dimension spelling, or the alias of a dimension in a query, query-backed dataset or memory stored before this change, unless that query's population is a joined relation, under which such an alias already named its column: such an entry SHALL behave exactly as the unaliased reference, a stored one SHALL load and run without warnings, and a save SHALL store it without the alias.

#### Scenario: Named one-hop path in a single query
- **WHEN** `orders` is queried with dimension `{"field": "customers.region_id", "alias": "region_id"}` and measure `{"metric": "sum(amount)", "alias": "revenue"}`
- **THEN** the result columns are `region_id` and `revenue`, with rows `(1, 160)` and `(2, 50)`

#### Scenario: Named one-hop path crosses a stage
- **WHEN** stage `cr` over `orders` declares dimensions `{"field": "customers.region_id", "alias": "region_id"}` and `customer_id` and measure `{"metric": "sum(amount)", "alias": "revenue"}`, and the next stage over `cr` selects dimensions `region_id`, `customer_id`, `revenue`
- **THEN** the query executes, with rows `(1, 1, 90)`, `(1, 2, 70)`, `(2, 3, 50)`

#### Scenario: Named two-hop path crosses a stage
- **WHEN** stage `cr` over `orders` declares dimension `{"field": "customers.regions.name", "alias": "region_name"}` and measure `revenue = sum(amount)`, and the next stage over `cr` selects dimensions `region_name`, `revenue`
- **THEN** the query executes, with rows `(RegN, 160)` and `(RegS, 50)`

#### Scenario: A downstream stage aggregates by a named joined dimension
- **WHEN** stage `cr` over `orders` declares dimensions `{"field": "customers.region_id", "alias": "rid"}` and `customer_id` and measure `revenue = sum(amount)`, and the next stage over `cr` selects dimension `rid` and measure `sum(revenue)` named `tot`
- **THEN** the query executes, with rows `(1, 160)` and `(2, 50)`

#### Scenario: A query-backed model exposes a named joined dimension
- **WHEN** a saved query-backed model `cr` over `orders` declares dimension `{"field": "customers.region_id", "alias": "region_id"}` and measure `revenue = sum(amount)`, and `cr` is queried with dimensions `region_id` and `revenue`
- **THEN** the query executes, with rows `(1, 160)` and `(2, 50)`

#### Scenario: Unnamed computed path equals the plain dimension
- **WHEN** `orders` is queried with dimension `{"field": "customers.region_id"}` and measure `revenue = sum(amount)`, alone and as stage `cr` read downstream by dimension `customers__region_id`
- **THEN** the single query's result key is `customers.region_id`, and the two-stage query executes with rows `(1, 160)` and `(2, 50)`

#### Scenario: Plain and named entries over one path each project a column
- **WHEN** `orders` is queried with dimensions `customers.region_id`, `status`, `{"field": "customers.region_id", "alias": "rid"}` and measure `revenue = sum(amount)`, alone and as stage `cr` read downstream by `customers__region_id`, `status`, `rid`
- **THEN** the single query's result columns are `customers.region_id`, `orders.status`, `rid`, `revenue` in that order with `rid` equal to `customers.region_id` on every row, and the two-stage query executes with both columns

#### Scenario: Ordering and filtering by the name
- **WHEN** `orders` is queried with dimension `{"field": "customers.region_id", "alias": "rid"}`, measure `revenue = sum(amount)`, and either order `rid` descending or filter `rid = 1`
- **THEN** the rows are keyed `rid` and come back as `(2, 50), (1, 160)` or `(1, 160)` respectively

#### Scenario: Plain dotted dimension and local rename unchanged
- **WHEN** stage `cr` over `orders` declares dimension `customers.region_id` read downstream as `customers__region_id`, or declares `{"field": "customer_id", "alias": "cust"}` read downstream as `cust`
- **THEN** both queries execute with their existing names and values

#### Scenario: A name colliding with a host column is accepted
- **WHEN** `orders` (which has a field `region`) is queried with dimension `{"field": "customers.regions.name", "alias": "region"}` and measure `revenue = sum(amount)`, under either conformance
- **THEN** it is no longer rejected: the query executes, keyed `region`, with rows `(RegN, 160)` and `(RegS, 50)`; the name is a result key, and `orders.region` still names the field

#### Scenario: A dataset-prefixed alias names its column
- **WHEN** `orders` is queried with dimension `{"field": "orders.id", "alias": "orders_id"}`, or `{"field": "orders.amount", "alias": "orders_amount"}`, grouped and with `distinct_dimension_values: false`
- **THEN** the result column is `orders_id`, respectively `orders_amount`, with the field's values

#### Scenario: A dataset-prefixed alias crosses a stage
- **WHEN** stage `s` over `orders` declares dimension `{"field": "orders.id", "alias": "orders_id"}` with `distinct_dimension_values: false`, and the next stage over `s` selects dimension `s.orders_id`, or instead `s.id`
- **THEN** the first query executes with one row per order id; the second fails with an unknown-reference error listing `orders_id` among `s`'s fields

#### Scenario: A root-relative leaf alias names its column
- **WHEN** `orders` is queried with dimension `{"field": "id", "alias": "id"}`
- **THEN** the result column is `id`

#### Scenario: A joined route's own name as alias
- **WHEN** `orders` is queried with dimension `{"field": "customers.region_id", "alias": "customers_region_id"}` and measure `revenue = sum(amount)`, alone and as stage `cr` read downstream by dimension `cr.customers_region_id` and measure `sum(cr.revenue)`
- **THEN** the single query's result columns are `customers_region_id` and `revenue`, with rows `(1, 160)` and `(2, 50)`, and the two-stage query executes with the same rows

#### Scenario: The listed columns equal the compiled ones
- **WHEN** a query-backed dataset's query declares dimension `{"field": "orders.id", "alias": "orders_id"}`, and its columns are listed without compiling the query and then read by a query over the dataset
- **THEN** the listed column is `orders_id`, and the query over the dataset reads it under that name

#### Scenario: Such an alias behaves as any other alias
- **WHEN** a query on `orders` declares dimension `{"field": "customers.region_id", "alias": "customers_region_id"}`, or the root-relative `{"field": "customer_id", "alias": "customer_id"}`, and the same query is run with each alias replaced by `x`
- **THEN** both queries infer the same population, return the same rows and raise the same errors under every `to_many_handling` mode, differing only in the column's name

#### Scenario: Refining a saved query that holds such an alias
- **WHEN** a saved query with dimension `{"field": "orders.id", "alias": "orders_id"}` is refined with that same entry, with `{"field": "orders.id", "alias": "oid"}`, or with `orders.id`
- **THEN** each refinement merges and executes exactly as it does on a saved query whose alias is `pk`, refined with `pk` in place of `orders_id`

#### Scenario: The deprecated spelling keeps its meaning
- **WHEN** `orders` is queried with dimension `{"expression": "orders.id", "name": "orders_id"}`, or `{"expression": "orders.id", "name": "oid"}`
- **THEN** the first is keyed `orders.id` and the second `oid`, each with a `deprecated_input` warning naming `expression`

#### Scenario: Stored content keeps its meaning
- **WHEN** a saved query, a query-backed dataset (whatever version it was stored at), a memory's query and an Ossie document's SLayer source queries, each stored before this change, have stage `s` declaring `{"field": "orders.id", "alias": "orders_id"}` and a later stage reading `s.id`
- **THEN** each loads and runs without warnings, keyed as before this change, and saving it stores the dimension as `orders.id` without its alias

#### Scenario: A stored alias under a joined population keeps naming its column
- **WHEN** a saved query stored before this change, whose population is the joined relation `orders` as `o` left-joined to `customers` as `c`, declares dimension `{"field": "o.id", "alias": "o_id"}` and measure `count(*)`
- **THEN** it loads and runs without warnings, keyed `o_id`, and saving it keeps the alias

#### Scenario: A stored no-op alias stays one when its field is respelled
- **WHEN** a query-backed dataset stored before derived names were renamed has a stage over `s1` declaring dimension `{"field": "s1.sum_amount_1_2", "alias": "s1_sum_amount_1_2"}`, where `sum_amount_1_2` is `s1`'s old derived name for its metric `sum(orders.amount - 1) * 2`
- **THEN** it loads without warnings, and the dimension is stored as `s1.amount_1_sum_2` without an alias

#### Scenario: SLayer SQL aliases are unchanged
- **WHEN** the SLayer SQL statement `SELECT orders.id AS orders_id FROM orders GROUP BY 1` runs
- **THEN** its result column is `orders_id`

### Requirement: A re-aggregation inside a computed dimension is a value of its grain members
A computed dimension containing an aggregation over an aggregate (a re-aggregation, e.g. `CASE WHEN max(sum(rate, partition_by=[team, name]), partition_by=team) > 50 THEN 1 ELSE 0 END` as `band`) SHALL evaluate, wherever the query computes a value grouped, partitioned or filtered by it — the query's own rows and every intermediate result it needs, whatever dataset that result is computed over — as the re-aggregation's value at its grain, read through that result's own path to the grain members. Its home and attributability SHALL be those of its grain members (`queries/semantics`): from a dataset that does not determine them, it associates in associate mode and is refused in error mode, exactly as a plain dimension over the same members. It SHALL compose with every metric, `partition_by=` key, windowed, ranked and time-ordered measure, filter and later stage a plain dimension composes with, its values independent of the query's root, and SHALL never fail with a database error. A field whose name begins with `__regroup__` SHALL be an ordinary field.

#### Scenario: Beside a metric read across a relationship
- **WHEN** a query on `contractors` (list column `skills`; `assignments` joins `contractors` many-to-one) groups by `contractors.team` and `band` and selects `count(assignments.id)`, or `count(contractors.skills.*)`, or a query on `assignments` groups the same way and selects `sum(contractors.rate * assignments.id)`
- **THEN** each query returns, per (team, band), the metric's value for that team with that team's band, correct by executed values

#### Scenario: Independent of the query root
- **WHEN** the same dimensions and the metric `sum(contractors.rate * length(contractors.skills.value))`, `sum(contractors.rate * assignments.id)` or `sum(contractors.rate * length(contractors.skills.value), partition_by=band)` are queried once from `contractors` and once from `assignments`
- **THEN** every (team, band) cell both queries return carries the same value

#### Scenario: As a partition key on one dataset
- **WHEN** a query on a single dataset `invoices (id, account_id, state, fee)` with no relationships groups by `invoices.account_id` and `band` = `CASE WHEN max(sum(invoices.fee, partition_by=[invoices.account_id, invoices.state]), partition_by=invoices.account_id) > 5 THEN 1 ELSE 0 END` and selects `sum(invoices.fee, partition_by=band)`
- **THEN** each row carries its band's total fee, correct by executed values, also when `band` is the only dimension

#### Scenario: Two re-aggregation dimensions in one partition
- **WHEN** a query declares two such dimensions `band` and `band2` and selects `sum(invoices.fee, partition_by=[band, band2])`, or, across a relationship, `sum(contractors.rate * length(contractors.skills.value), partition_by=[band, band2])` from `contractors` and from `assignments`
- **THEN** each row carries its (band, band2) total, correct by executed values

#### Scenario: Beside windowed, ranked and transform measures
- **WHEN** a query groups by a monthly `orders.ordered_at` and `band` and selects `sum(orders.amount, window='60d')`, `last(orders.amount)`, `cumsum(sum(orders.amount))`, `time_shift(sum(orders.amount), -1)` or `rank(sum(orders.amount), partition_by=band, direction='desc')`
- **THEN** each measure equals its value per (month, band) computed without the re-aggregation, from the same rows, correct by executed values

#### Scenario: Unattributable from the population associates
- **WHEN** a query on `customers` (each customer has many `orders`) groups by `customers.tier` and a `band` built over `orders.region` and selects `count(customers.*)` and `sum(customers.spend)`
- **THEN** each customer counts once in every (tier, band) cell one of its orders reaches, never once per order

#### Scenario: Unattributable from the population is refused in error mode
- **WHEN** the same query runs with `to_many_handling` set to `error`
- **THEN** it fails with the unattributable-dimension error naming `band`, never returning values

#### Scenario: Consumed by a later stage
- **WHEN** a first stage groups by `orders.region` and `band` and a second stage groups the first stage's rows by its `band` column
- **THEN** the second stage reads `band` as a plain column, correct by executed values

#### Scenario: A field named with the former reserved prefix
- **WHEN** a dataset declares a field `__regroup__0__max` and a query groups by it beside a re-aggregation dimension
- **THEN** the field reads its own column and the query succeeds

#### Scenario: Grain members that hold an aggregate
- **WHEN** a query on `invoices` declares `big` = `CASE WHEN sum(invoices.fee, partition_by=invoices.account_id) > 8 THEN 1 ELSE 0 END` and `band` = `CASE WHEN max(sum(invoices.fee, partition_by=[invoices.account_id, invoices.state, big]), partition_by=[invoices.account_id, big]) > 5 THEN 1 ELSE 0 END`, groups by `invoices.account_id`, `big` and `band` and selects `count(*)`; or, on `orders`, `big` is built on `last(orders.amount, partition_by=orders.region)`
- **THEN** each row carries its own `big` and `band`, correct by executed values

#### Scenario: Over an untyped field, as a partition key
- **WHEN** `band`'s re-aggregation reads a field that declares no type and a query selects `count(invoices.id, partition_by=band)`
- **THEN** it returns the same values as with the field typed

### Requirement: An ungrained aggregate behind a name is refused by that name
When an aggregate refused for declaring no `partition_by=` in a dimension or time dimension ("Grain self-containment
error surface"), alone, inside a larger expression or under a transform, or refused there in a raw-row query, entered
the entry through a reference — a dataset metric, a related dataset's metric, a model-scoped metric, or the alias of a
metric entry of the same query — the refusal SHALL name that reference as the query wrote it and SHALL give a fix
the writer can apply to a name. It SHALL keep the error type the formula written out in that position gets
(`queries/saved-measures` › Position parity and resolution order), and SHALL NOT state that a metric may not be a
dimension. The fix SHALL be:

- for a metric that is the whole entry: list it under the query's metrics, or write its aggregate out with
  `partition_by=`;
- for a metric inside a larger expression or under a transform: write its aggregate out with `partition_by=`;
- for the alias of a metric entry: add `partition_by=` to that entry's aggregate, or write the aggregate out;
- in a raw-row query (`distinct_dimension_values: false`), under a transform too: remove the reference, or group.

What a reference is SHALL be what the query's name resolution found for it: an alias that shadows a metric is an
alias. An aggregate the query wrote out SHALL keep its refusal, byte for byte. A metric whose formula declares
`partition_by=`, or is row-level, SHALL stay legal in dimension position.

Scenarios use the shop catalog: `orders` with metrics `revenue` = `SUM(amount)` and `order_count` = `COUNT(*)`,
`customers` with `customer_count` = `COUNT(*)`, and the model-scoped metric `revenue_per_customer`.

#### Scenario: A dataset metric as a dimension
- **WHEN** queries over `orders` with the metric `count(orders.*)` declare, in turn, the dimension `revenue`, `orders.revenue` and `customers.customer_count`
- **THEN** each fails with `ComputedDimensionError` naming `revenue`, `orders.revenue` and `customers.customer_count` respectively, with the fix to list it under metrics or write its aggregate out with `partition_by=`, and none shows a `CASE WHEN` example

#### Scenario: A model-scoped metric as a dimension
- **WHEN** a query over `orders`, and a query with no population, declares the dimension `revenue_per_customer`
- **THEN** each fails with `ComputedDimensionError` naming `revenue_per_customer`, with the same fix

#### Scenario: A metric as a time dimension
- **WHEN** a query over `orders` declares the time dimension `orders.revenue` at granularity `month`
- **THEN** it fails with `ComputedDimensionError` naming `orders.revenue`, placed at that time dimension

#### Scenario: A metric inside a larger dimension expression
- **WHEN** a query over `orders` declares the dimension `CASE WHEN revenue > 50 THEN 1 ELSE 0 END` as `b`
- **THEN** it fails with `ComputedDimensionError` naming `revenue`, with the fix to write its aggregate out with `partition_by=`, and no fix to list it under metrics

#### Scenario: A metric under a transform in a dimension
- **WHEN** a query over `orders` declares the dimension `rank(orders.revenue, direction='desc')` as `r`
- **THEN** it fails with `ComputedDimensionError` naming `orders.revenue` and never `sum(amount)`, with the fix to write its aggregate out with `partition_by=`

#### Scenario: The alias of a query metric in a dimension
- **WHEN** a query over `orders` with the metric `sum(orders.amount)` as `total` declares, in turn, the dimension `total` as `t` and the dimension `CASE WHEN total > 5 THEN 1 ELSE 0 END` as `b`
- **THEN** each fails with `ComputedDimensionError` naming `total`, with the fix to add `partition_by=` to that metric's aggregate or write the aggregate out

#### Scenario: An alias that shadows a metric is an alias
- **WHEN** a query over `orders` with the metric `sum(orders.amount)` as `revenue_per_customer` declares the dimension `revenue_per_customer` as `d`
- **THEN** it fails with the refusal of an alias, never that of the model-scoped metric `revenue_per_customer`

#### Scenario: Two references in one entry
- **WHEN** a query over `orders` declares the dimension `orders.revenue / order_count` as `a`
- **THEN** it fails with `ComputedDimensionError` naming `orders.revenue`, the first, as written

#### Scenario: A name beside a written partitioned aggregate
- **WHEN** a query over `orders` declares the dimension `orders.revenue + sum(orders.amount, partition_by=orders.status)` as `a`
- **THEN** it fails with `ComputedDimensionError` naming `orders.revenue`

#### Scenario: A raw-row query
- **WHEN** a query over `orders` with `distinct_dimension_values: false` declares the dimension `orders.revenue`
- **THEN** it fails with `DistinctDimensionValuesError` naming `orders.revenue`, with the fix to remove the reference or group, and no fix to list it under metrics

#### Scenario: A metric under a transform in a raw-row query
- **WHEN** a query over `orders` with `distinct_dimension_values: false` declares the dimension `rank(orders.revenue, direction='desc')` as `r`
- **THEN** it fails with `ComputedDimensionError` naming `orders.revenue`, with the fix to remove the reference or group

#### Scenario: A written aggregate keeps its refusal
- **WHEN** queries over `orders` declare, in turn, the dimension `sum(orders.amount)`, `CASE WHEN sum(orders.amount) > 5 THEN 1 ELSE 0 END` and `cumsum(sum(orders.amount))`, and the first again with `distinct_dimension_values: false`
- **THEN** each fails with the error type and the text it has today, byte for byte

#### Scenario: A partitioned or row-level metric stays a dimension
- **WHEN** `orders` saves `by_status` as `sum(amount, partition_by=status)` and `placed` as its timestamp field, and queries declare the dimension `orders.by_status` and the time dimension `orders.placed`
- **THEN** each runs and returns the rows of the formula written out

### Requirement: A dimension naming a query metric's alias never fails internally
A dimension whose whole text is the alias of a metric entry of the same query, written with or without an alias of its
own, SHALL be the computed dimension of that entry's expression. Written without an alias of its own, it SHALL fail
with a typed query error: the refusal of an ungrained aggregate behind a name when that entry's aggregate declares no
`partition_by=`, else the refusal of two entries sharing one name. It SHALL never fail with an internal error. A
reference to the alias of a dimension or a time dimension, and to a column of an earlier stage, SHALL keep the reading
it has.

#### Scenario: A bare dimension naming an ungrained metric's alias
- **WHEN** a query over `orders` with the metric `sum(orders.amount)` as `total`, and the same with the metric `orders.revenue` as `total`, declares the dimension `total`
- **THEN** each fails with `ComputedDimensionError` naming `total`

#### Scenario: A bare dimension naming a partitioned metric's alias
- **WHEN** a query over `orders` with the metric `sum(orders.amount, partition_by=orders.status)` as `total` declares the dimension `total`
- **THEN** it fails with `NameCollisionError`, and the same dimension written as `t` runs with the columns `t` and `total`

#### Scenario: Other aliases keep their reading
- **WHEN** a query over `orders` declares the dimension `upper(orders.status)` as `us` and the dimension `us || '-x'`, and a two-stage query's second stage groups by a first-stage column that was a metric there
- **THEN** each runs with the rows it returns today

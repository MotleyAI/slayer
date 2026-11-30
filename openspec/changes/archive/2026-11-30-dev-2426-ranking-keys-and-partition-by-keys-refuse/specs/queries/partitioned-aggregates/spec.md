## RENAMED Requirements

- FROM: `### Requirement: Combined-consumer partition keys are query dimensions`
- TO: `### Requirement: Combined-consumer partition keys are determined by the query grain`

## MODIFIED Requirements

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

## ADDED Requirements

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

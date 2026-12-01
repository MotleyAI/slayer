## MODIFIED Requirements

### Requirement: Second-order aggregation over attached values
An aggregation whose source operand resolves entirely to attached values —
partitioned aggregates, or explicitly grained transforms over them, directly or
combined through arithmetic and scalar functions — SHALL aggregate over the
operand dataset's cells, never over the query's population rows; a degenerate one
reads one row per cell instead (› A degenerate re-aggregation reads its operand's value
in every cell), its operand dataset and the rows it supplies unchanged. The operand
dataset is typed by the union of its constituents' grains: an aggregate
constituent at its declared `partition_by=` grain; a transform constituent at the
union of its inner aggregates' grains — each inner's explicit `partition_by=`, else
the query's dimensions and time buckets — where a windowed inner's grain always
includes the query's time bucket whether or not its `partition_by=` names it; a
`first` / `last` over an aggregate at its own grain (› A ranked aggregation's grain
drops its ranking key); a constituent with no declared grain is typed at the query's
dimensions. Its rows are the
row supply of its constituents at the union grain (`queries/population` › Rows of an
inferred query are the row supply), whatever the query's population: the NULL-safe union of
the cells of every constituent at the full union grain — the tuples its row-filtered home
rows reach, a measure-local `FILTER (WHERE …)` narrowing only its value — and, when no
constituent is at the full union grain, the union, over its constituents, of the cells of the
union grain's dimension anchor agreeing with that constituent's cells — never only the cells
agreeing with every constituent. A transform or second-order constituent's cells are its own
operand's rows by this same rule, read on the union grain, no cell kept that its own operand
lacks. The union grain's dimension anchor is the dimension anchor of a query grouped by that
grain (`queries/population` › Dimension-determined default) — the query's own anchor when the
union grain is the query's dimensions — and a query needing an undefined anchor fails
closed with the population-inference error. The population's rows never add or remove an
operand cell. A `first` / `last` whose source resolves entirely to attached values is
such an aggregation, its operand dataset per › first and last over an aggregate rank
their operand's cells. Each constituent's value attaches null-safely at its own grain, coarser
constituents broadcast onto the finer cells, and a cell a constituent lacks contributes
its empty value (NULL for a transform). The
outer aggregation partitions those cells by the query dimensions attributable to
the operand dataset per Axiom 1 (Determination): a dimension is attributable iff
the grain determines it — a grain member, or a field reached from a grain member
over provably to-one join hops (a foreign-key grain field thus determines its
referenced model's fields and any column further along a to-one chain; an
entity-key grain field additionally determines all of its own model's columns).
A grain field does not determine its own model's other columns when the grain
does not fix that model's key — a foreign key does not identify the many-side
row — and an expression grain field (time bucket, computed dimension) determines
only itself — as a grain member it pins nothing further. Determination is closed
under row-level combination (Axiom 2.2): a dimension combining determined operands
through arithmetic, comparison, scalar functions or conditionals — a literal being
determined by every grain, a time bucket when the grain determines its column, and an
embedded aggregate when the grain determines its `partition_by=` members — is itself
attributable, whatever its spelling.
A derived column is determined when the grain determines every column its definition
reads (value and filter), recursively — exactly as its inline expression would be.
Unattributable dimensions resolve per `to_many_handling` exactly as for
model-rooted aggregates: per-cell association when the mode is omitted or
`"associate"`, broadcast with a self-announcing warning naming the dimension and the
remedy under `"broadcast"`, or a clear error under `"error"`. Adding a
re-aggregated measure MUST NOT change any other column's values, nor the result
row count under a stated population; an inferred query's rows are its measures'
row supply (`queries/population` › Rows of an inferred query are the row supply).

#### Scenario: Average of city totals per region
- **WHEN** a query over dimensions `[region]` selects the measure
  `avg(sum(amount, partition_by=[city, region]))`
- **THEN** each region row carries the unweighted average of that region's city
  totals, by executed values, distinguishable from the row-count-weighted value

#### Scenario: Grained transform constituent aggregates the transform's cells
- **WHEN** a query over a month time dimension selects
  `sum(cumsum(sum(amount, partition_by=[region, ordered_at])) - 1)`
- **THEN** each month carries the sum over regions of that region's running total
  minus one per cell, by hand-computed executed values on SQLite and DuckDB

#### Scenario: Ungrained transform constituent is identity plus a warning
- **WHEN** a query selects `sum(cumsum(sum(amount)))` over a month time dimension
- **THEN** the value equals `cumsum(sum(amount))` per cell and the response carries
  the degenerate-re-aggregation warning, exactly as `sum(sum(amount))` does

#### Scenario: Ungrained inner of a mixed operand types at the query grain
- **WHEN** a query over a month time dimension selects
  `sum(rank(sum(amount, partition_by=[region, ordered_at]) - sum(amount), direction='desc'))`
- **THEN** the ungrained inner is the month total, computed at the query grain and
  broadcast onto the `(region, month)` cells before ranking — never re-evaluated per
  region — by hand-computed executed values distinguishable from the per-cell
  evaluation

#### Scenario: Ranked second-order constituent drops the time axis
- **WHEN** a query over a month time dimension under `to_many_handling: "broadcast"`
  selects `sum(last(sum(amount, partition_by=[region, ordered_at])))`
- **THEN** the constituent is typed at `(region)`, its ranking key — the month bucket —
  dropped: every month carries the sum over
  regions of each region's most recent monthly total, the response warns that the
  month dimension is broadcast, and a region absent from a month still counts —
  distinguishable from summing the `(region, month)` cells present in that month

#### Scenario: Collapsing and preserving constituents share one operand dataset
- **WHEN** the same query selects
  `sum(cumsum(sum(amount, partition_by=[region, ordered_at])) - last(sum(amount, partition_by=[region, ordered_at])))`
- **THEN** the operand dataset is the `(region, month)` cells, the `last` value at
  `(region)` broadcasts onto them, each month is attributable through the preserving
  constituent, and the value is correct with no warning

#### Scenario: Composite operand keeps the population's cells
- **WHEN** the operand combines aggregates at `[city, region]` and `[region]`
  grains and some union-grain cell has no value for one constituent (e.g. a
  measure-local filter eliminates its rows)
- **THEN** the operand dataset has exactly the `(city, region)` cells the finer
  constituent's home rows reach, the measure-local filter narrowing only its value,
  the region-grain value broadcast onto them, and the missing value contributes its
  empty value to that cell without removing it

#### Scenario: Outer dimension attributed through a to-one chain
- **WHEN** the inner grain is an entity key (e.g. `customer_id`) and a query
  dimension is reached from it over a provably to-one join chain
- **THEN** the outer aggregation partitions the inner cells exactly by that
  dimension, with no broadcast warning

#### Scenario: Outer dimension seeded by a nested-path entity key
- **WHEN** the inner grain contains a joined model's unique key
  (e.g. `sum(amount, partition_by=customers.id)` rooted at `orders`) and a query
  dimension is a column of that model or reached from it over a to-one hop
  (`customers.region_id`, `customers.regions.name`)
- **THEN** the outer aggregation partitions the cells exactly by that dimension with
  no broadcast warning, by executed values

#### Scenario: A foreign-key grain field determines its to-one target
- **WHEN** the inner grain contains a foreign-key column
  (e.g. `sum(amount, partition_by=customers.region_id)` rooted at `orders`) and a
  query dimension is a field of the model that key points at over the provably
  to-one hop (`customers.regions.name`)
- **THEN** the outer aggregation partitions the cells exactly by that dimension with
  no broadcast warning, by executed values (Axiom 1: the fixed key value pins the
  to-one target row)

#### Scenario: A non-key grain field does not determine its own model's siblings
- **WHEN** the inner grain contains a joined model's foreign-key column
  (e.g. `partition_by=customers.region_id`, which does not identify a customer) and
  a query dimension is another column of that same model reached only by
  identifying its row (`customers.id`)
- **THEN** the dimension is not attributable and resolves per `to_many_handling`

#### Scenario: Unattributable outer dimension broadcasts with a warning
- **WHEN** a query over dimensions `[region]` selects
  `avg(sum(amount, partition_by=city))` under `to_many_handling: "broadcast"`
- **THEN** every region row carries the global average of city totals and the
  response warns, naming `region`, the reason it is not attributable, and the
  remedy (add it to the inner `partition_by=`)

#### Scenario: Unattributable outer dimension associates on request
- **WHEN** the same query runs omitting the mode, and again under
  `to_many_handling: "associate"`
- **THEN** in both runs each region cell aggregates the distinct city cells associated with
  it through its constituent's home rows — a city value co-occurring with two
  regions there counts in both — by executed values

#### Scenario: Unattributable outer dimension refuses under error mode
- **WHEN** the same query runs under `to_many_handling: "error"`
- **THEN** it fails with a clear error naming the measure, the dimension, and
  the remedy — never wrong numbers

#### Scenario: Degenerate re-aggregation is identity plus a warning
- **WHEN** a query selects `avg(sum(amount))` (operand grain equals the outer
  grain)
- **THEN** the value equals `sum(amount)` per cell and the response carries a
  degenerate-re-aggregation warning naming both grains and the
  `partition_by=` remedy

#### Scenario: Row-level expression over grain members partitions exactly
- **WHEN** a query over dimensions `[region, city = 'Alpha']` selects
  `avg(sum(amount, partition_by=[city, region]))` under each `to_many_handling` mode
- **THEN** each `(region, city = 'Alpha')` row carries the average of exactly its own
  city cells — `(North, true)` 30, `(North, false)` 60, `(South, true)` 40,
  `(South, false)` 100, `(East, false)` 60, Gap's NULL-city cell 12, `(Gap, false)` 8,
  `(Void, false)` NULL — by executed values on SQLite and DuckDB, with no broadcast or
  association warning and no error

#### Scenario: Expression over a to-one-determined dimension matches its plain spelling
- **WHEN** the operand is `sum(amount, partition_by=customer_id)` rooted at `corders` and
  the query dimension is `customers.regions.name = 'North'`
- **THEN** the `true` cell carries 35 and the `false` cell 100 — the values the plain
  `customers.regions.name` dimension gives North and South — by executed values, with no
  warning

#### Scenario: Aggregate-carrying expression dimension grained by a determined key
- **WHEN** the same operand is grouped by the dimension
  `sum(amount, partition_by=customers.regions.name) > 80`
- **THEN** the `false` cell carries 35 and the `true` cell 100, by executed values, with no
  warning — identical to grouping by the bare aggregate dimension

#### Scenario: Expression over an undetermined column still resolves per mode
- **WHEN** a query over dimensions `[region, is_p]`, with `is_p` defined as
  `product = 'P'`, selects `avg(sum(amount, partition_by=[city, region]))`
- **THEN** under `to_many_handling: "broadcast"` each region's value repeats across
  `is_p` and the broadcast warning names `is_p`, the reason that the operand grain does
  not determine it, and the `partition_by=` remedy; omitting the mode, each cell
  aggregates the city cells associated with it and the associated-cells warning names
  `is_p`; under `to_many_handling: "error"` the query fails naming `is_p`

#### Scenario: Derived column over grain members partitions like its inline spelling
- **WHEN** the model declares a derived column `city_upper` defined as `UPPER(city)` and a
  query over dimensions `[region, city_upper]` selects
  `avg(sum(amount, partition_by=[city, region]))`
- **THEN** each row carries the average of exactly its own city cells, identical to the
  query over `[region, upper(city)]`, by executed values on SQLite and DuckDB, with no warning

#### Scenario: The operand's cells never depend on the population
- **WHEN** over the seed of `queries/population` › Rows of an inferred query are the row supply, a query
  grouped by `customers.region` measures
  `count(count(returns.*, partition_by=[customers.region, customers.segment]))`, with
  `population: "orders"`, with `population: "customers"`, without a population, and without a
  population beside `orders.total_revenue`
- **THEN** each region counts the `(region, segment)` cells some return reaches: EAST 1 and WEST 0
  under `orders`; EAST 1, NORTH 1 and WEST 0 under `customers`; EAST 1 and NORTH 1 inferred alone;
  EAST 1, NORTH 1 and WEST 0 beside `orders.total_revenue` — never a population cell the
  constituent's home rows do not reach

#### Scenario: Constituents with no full-grain member take the union grain's anchor
- **WHEN** a query grouped by `region` measures
  `count(sum(a, partition_by=[city]) * sum(b, partition_by=[region]))`, where Paris and Lyon lie in
  EU and Tokyo in Asia
- **THEN** the operand cells are the `(city, region)` cells of the dimension anchor of `city` and
  `region`, EU counting 2 and Asia 1 — never every city paired with every region

#### Scenario: Each coarser constituent extends the operand's cells
- **WHEN** over the seed of `queries/population` › Rows of an inferred query are the row supply, with
  `A` = `sum(returns.amount, partition_by=[customers.region])` and `B` =
  `count(orders.order_id, partition_by=[customers.segment])`, a query grouped by `customers.region`
  measures only `sum(coalesce(A, 0) + coalesce(B, 0))`, and again with the two operands swapped
- **THEN** the operand cells are the four `(region, segment)` cells of `customers`, and both return
  EAST 54, NORTH 13 and WEST 3, on SQLite and DuckDB — the (WEST, retail) cell, which no return
  reaches, an operand cell through `B` alone

#### Scenario: The operand's anchor is the dimension anchor of its grain
- **WHEN** over the same seed, with `X` = `coalesce(sum(orders.amount, partition_by=[orders.status]), 0)
  + coalesce(sum(returns.amount, partition_by=[customers.region]), 0)`, a query groups by
  `orders.status` and `customers.region` and measures only `X`, another only `sum(X)`, and a third
  groups by `orders.status` and measures only `sum(X)` — each once with `orders` joined many-to-one
  to `customers`, and once with that relationship carrying no declared cardinality and `customers`
  no covering unique key
- **THEN** in both variants the first two return (completed, EAST) 175, (open, EAST) 525 and
  (open, WEST) 500, and the third completed 175 and open 1025, on SQLite and DuckDB — the operand
  cells being those of `orders`, the anchor `queries/population` gives a query grouped by those two
  dimensions, and NORTH, which no order reaches, in none

## ADDED Requirements

### Requirement: A degenerate re-aggregation reads its operand's value in every cell
A second-order aggregation (› Second-order aggregation over attached values) with no `window=`
whose grain equals its operand's union grain — the shape the degenerate-re-aggregation warning
names — is **degenerate**. In every cell it is read in, it SHALL be computed over exactly one row:
its operand's value in that cell, each constituent read there, a constituent with no cell there
contributing its empty value and a coarser constituent its broadcast value (› Grain-union
broadcasting). It SHALL NOT take its empty value for want of an operand cell: a value aggregation
(`sum`, `avg`, `min`, `max`, `median`) reads the operand's value, `count` and `count_distinct` read
1 where that value is non-null and 0 where it is NULL, a `first` / `last` whose grain is its
operand's reads the operand's value, and a parametric or custom aggregation reads its formula over
that one row, its parameters read in the same cell. A `FILTER (WHERE c)` whose condition is false
in the cell SHALL give the aggregation's empty value.

This SHALL hold in every position the value is read in — a metric, an operand of arithmetic or a
scalar function, a measure-typed filter, an order key, a row-mixed aggregation source, an
aggregation parameter, a constituent of another aggregation's operand, a computed dimension, a
saved metric and a later stage — whether or not the query names a `population`, whatever its
other measures, and under every field filter, the cell's one row existing wherever the cell does.
The same degenerate re-aggregation read in several positions of one query SHALL read one value per
cell in all of them.

The one row per cell SHALL NOT become an operand cell or a supplied row. The re-aggregation's
operand dataset, the rows and `row_sources` it supplies to a query omitting `population`, its
cells as a constituent of a coarser aggregation or as a transform's domain, and its
degenerate-re-aggregation warning SHALL be what they are without this requirement. A second-order
aggregation with a `window=`, one whose grain differs from its operand's union grain — a ranked
aggregation whose grain drops its ranking key included — and one with a dimension resolved by
`to_many_handling` SHALL NOT be degenerate and keep their values, warnings and errors.

Scenarios use the three-dataset seed of `queries/transforms` › An ungrained inner aggregate types
at the query grain: its cells, in order, North January, February, March and April, South January
and March; order 4, alone in North April, has no `items` rows. `CZ` abbreviates
`coalesce(sum(items.qty), 0)`, which reads 5, 1, 4, 0, 5, 6 as a metric, and `G`
`partition_by=[orders.region, orders.ordered_at]`. Every scenario holds by executed values on
SQLite and DuckDB.

#### Scenario: A value aggregation reads the operand's value where the operand has no cell
- **WHEN** a query on the seed selects each of `max(CZ)`, `sum(CZ)`, `avg(CZ)`, `median(CZ)` and
  `max(coalesce(sum(items.qty, G), 0), G)`
- **THEN** each reads 5, 1, 4, 0, 5, 6 — North April 0, never NULL — and carries the
  degenerate-re-aggregation warning

#### Scenario: The count family counts the cell's one row
- **WHEN** a query on the seed selects `count(CZ)`, `count_distinct(CZ)`, `count(sum(items.qty))`
  and `max(count(items.*))`
- **THEN** the first two read 1 in every cell, `count(sum(items.qty))` reads 1, 1, 1, 0, 1, 1, and
  `max(count(items.*))` reads 2, 1, 1, 0, 1, 1

#### Scenario: A NULL operand value stays NULL
- **WHEN** a query on the seed selects `max(sum(items.qty))` and `max(sum(items.qty) + sum(customers.spend))`
- **THEN** both read NULL for North April, as before

#### Scenario: A custom aggregation reads its formula over the one row
- **WHEN** `orders` defines the aggregation `wsum` as `SUM({value} * {weight})` and a query on the
  seed selects `wsum(CZ, weight=count(orders.*))`
- **THEN** it reads 5, 1, 4, 0, 5, 6

#### Scenario: A ranked aggregation at its operand's grain is degenerate
- **WHEN** a query on the seed selects `last(CZ, sum(orders.amount))` and, separately, `last(CZ)`
- **THEN** the first, whose grain is its operand's, reads 5, 1, 4, 0, 5, 6; the second, whose grain
  drops the month, reads 4 in every North row and 6 in every South row, as before

#### Scenario: A coarser constituent is read in the cell
- **WHEN** a query on the seed selects `max(CZ + sum(orders.amount, partition_by=orders.region))`
- **THEN** North April reads 205, the value of the operand written as a metric

#### Scenario: Every reading position reads the operand's value
- **WHEN** a query on the seed selects each of `max(CZ) + 1`, `sum(orders.amount + max(CZ))`,
  `weighted_avg(orders.amount, weight=max(CZ) + 1)`, `sum(max(CZ))` and
  `avg(max(coalesce(sum(items.qty, G), 0), G) + sum(orders.amount, G), partition_by=orders.region)`;
  measures `sum(orders.amount)` filtered by `max(CZ) = 0`; and measures `sum(orders.amount)`
  ordered by `max(CZ)`
- **THEN** each metric reads, in every cell, what the same metric reads with `max(…)` replaced by
  its operand — North April 1, 35, 35 and 0, and North 53.75 for the last — the filtered query
  returns only North April with 35, and the ordered query returns all six rows

#### Scenario: One value in every position of one query
- **WHEN** one query on the seed selects `max(CZ)`, `max(CZ) + 1` and `sum(orders.amount + max(CZ))`
  together
- **THEN** North April reads 0, 1 and 35

#### Scenario: A computed dimension reads the same value
- **WHEN** with `Z` = `coalesce(sum(items.qty, partition_by=orders.region) FILTER (WHERE items.qty > 5), 0)`,
  a query with `population: orders` groups by the dimension `max(Z, partition_by=orders.region)`
  and measures `sum(orders.amount)`, and again grouping by `Z`
- **THEN** both return the rows 0 with 205 and 6 with 110

#### Scenario: A saved metric and a later stage read the same value
- **WHEN** `orders` defines the metric `qty_peak` as `max(coalesce(sum(items.qty), 0))`, a query on
  the seed selects `orders.qty_peak`, and a two-stage query selects `max(CZ)` in a first stage on
  the seed and `sum` of that column by region in a second
- **THEN** `orders.qty_peak` reads 5, 1, 4, 0, 5, 6, and the second stage reads North 10 and South 11
  over four North rows and two South rows

#### Scenario: Without a population the cell reads the same value and no row is added
- **WHEN** a query grouped as the seed's, omitting `population`, measures only `max(CZ)`; again
  beside `sum(orders.amount)`; and again measuring only `sum(items.qty)` ordered by `max(CZ)`
- **THEN** the first returns five rows, North April absent, with `row_sources` `items`; the second
  returns six rows, `max(CZ)` reading 0 in North April; the third returns the first's five rows
  with `row_sources` `items`

#### Scenario: Another named population
- **WHEN** the first scenario's `max(CZ)` runs with `population: customers` and with
  `population: items`
- **THEN** under `customers` North April reads 0; under `items` no North April row is returned

#### Scenario: A field filter keeps the cell's one row
- **WHEN** a query on the seed selects `max(CZ)` with the filter `orders.amount < 50`
- **THEN** it returns North January reading 5 and North April reading 0

#### Scenario: An outer FILTER rejecting the cell gives the empty value
- **WHEN** a query on the seed selects `max(CZ) FILTER (WHERE orders.region = 'South')`,
  `max(CZ) FILTER (WHERE orders.region = 'none')` and `count(CZ) FILTER (WHERE orders.region = 'none')`
- **THEN** the first reads NULL in every North cell and 5 and 6 in the South cells, the second NULL
  in every cell and the third 0 in every cell

#### Scenario: A dimensionless query
- **WHEN** a query with `population: orders` and no dimensions selects
  `max(coalesce(sum(items.qty) FILTER (WHERE items.qty > 100), 0))`, and again with the inner
  written `sum(items.qty, partition_by=[])`
- **THEN** each returns one row reading 0

#### Scenario: The operand's cells are unchanged
- **WHEN** a query with `population: orders` grouped by `orders.region` selects
  `avg(coalesce(sum(items.qty, G), 0))` and `count(max(coalesce(sum(items.qty, G), 0), G))`, and a
  query on the seed selects `cumsum(max(CZ))` and `sum(CZ, window='2m')`
- **THEN** the average reads North 3.33 and South 5.5 and the count North 3 and South 2 — North
  April no operand cell —, `cumsum(max(CZ))` reads 5, 6, 10, NULL, 5, 11, and the windowed sum reads
  5, 6, 5, 4, 5, 6, all as before

#### Scenario: A dimension resolved by the mode is not degenerate
- **WHEN** a query with `population: orders` grouped by `orders.region` and `customers.id` selects
  `max(coalesce(sum(items.qty, partition_by=orders.region), 0))` with the mode omitted, and under
  `to_many_handling: "error"`
- **THEN** the first reads NULL for (North, 3), 10 for the other North rows and 11 for the South
  rows, with its `associated` warning, and the second is refused, both as before

#### Scenario: A spine bucket the operand's home does not reach
- **WHEN** a query grouped by `customers.region` and the spine month over a range holding months
  with no order selects `max(coalesce(sum(orders.amount), 0))`, and separately
  `coalesce(sum(orders.amount), 0)`
- **THEN** both return the same rows and the same value in every row, 0 in each month with no
  order

#### Scenario: A product of unrelated dimension groups
- **WHEN** a query omitting `population` groups by dimensions of two unrelated datasets and
  selects `max(coalesce(sum(x), 0))` over a field `x` of one of them beside a measure supplying
  every cell of the product, and separately the same query with `coalesce(sum(x), 0)`
- **THEN** both return the same rows and the same value in every row

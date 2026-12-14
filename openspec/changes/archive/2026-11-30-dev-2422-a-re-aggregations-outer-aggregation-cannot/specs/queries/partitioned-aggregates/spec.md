## MODIFIED Requirements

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

#### Scenario: Outer window and outer filter fail closed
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

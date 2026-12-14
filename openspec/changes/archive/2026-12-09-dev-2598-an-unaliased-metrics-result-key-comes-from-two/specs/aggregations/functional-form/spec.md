## MODIFIED Requirements

### Requirement: SLayer emits only the functional spelling
Every aggregation SLayer writes or shows to an agent, or passes to its own engine,
SHALL use the functional spelling `agg(col, args)`, whatever spelling its input
used: model measure formulas written by the dbt, Cube (including view facades) and
OSI importers, the SQL facade's catalog and translated queries, schema-probe queries,
memory entity resolution, root-model recommendation paths, error and warning
remedies, and tool descriptions and help. Result keys SHALL be independent of the
spelling: an unnamed measure is keyed by the one naming rule (`queries/measure-naming`
› One namer derives every name, at every depth), whichever spelling it was written in.

#### Scenario: Importer-written formulas are functional
- **WHEN** a dbt, Cube or OSI project is imported
- **THEN** every saved measure formula uses the functional spelling (for example
  `sum(amount, window='30d')`, `count(orders.*)`, `percentile(price, p=0.9)`,
  `sum(a) / count(*)`) and parses

#### Scenario: Recommendation paths are functional
- **WHEN** `recommend_population` is given `sum(orders.amount)` or
  `percentile(orders.amount, p=0.9)`, and recommends `orders`
- **THEN** the item paths are `sum(amount)` and `percentile(amount, p=0.9)`; a
  cross-model item keeps its join path inside the call (`sum(customers.regions.population)`)

#### Scenario: Error remedies are functional
- **WHEN** a model defines a derived column across a fanning hop
- **THEN** the save error's remedy reads `<aggregation>(orders.line_items.qty)`

#### Scenario: Tool descriptions teach the functional spelling
- **WHEN** the MCP tool descriptions and help are listed
- **THEN** none shows the colon spelling; a custom aggregation is shown used as
  `sum_sq(field)`

#### Scenario: The SQL facade translates to functional queries
- **WHEN** a SQL client runs `SELECT COUNT(*), SUM(revenue) FROM orders GROUP BY status HAVING SUM(revenue) > 1000`, and another selects a joined model's row count and `customers.region` count
- **THEN** the translated SLayer queries measure `count(*)`, `sum(revenue)`, `count(customers.*)` and `count(customers.region)` and filter `sum(revenue) > 1000`, and the result column names are unchanged

#### Scenario: Result keys are unchanged
- **WHEN** a query on `orders` has the unnamed measures `sum(amount)`, `count(*)`, `sum(amount) / count(*)`, `cumsum(sum(amount))` and `sum(amount) FILTER (WHERE status = 'paid')`, and an unnamed computed dimension `sum(amount, partition_by=region)`
- **THEN** their result keys are `orders.amount_sum`, `orders._count`, `orders.amount_sum_count`, `orders.cumsum_amount_sum`, `orders.amount_sum_filter_status_paid` and `orders.amount_sum_partition_by_region`, a name over 48 characters folded once at the end

### Requirement: An aggregation accepts a FILTER clause
`agg(…) FILTER (WHERE c)` SHALL be accepted on every aggregation — built-in, aliased and model-defined custom — in every aggregation position, and SHALL mean the aggregation computed over only the rows where `c` is true. The rows are the aggregation's home rows: a dataset's rows, or for a second-order aggregation the cells of its operand dataset, where `c` SHALL be determined by the operand grain and SHALL never re-home the aggregation (`queries/partitioned-aggregates` › Re-aggregation consumes attached operands as datasets). `c` SHALL be a row-level predicate over the aggregation's dataset; an aggregate, a transform or an attached value inside `c` SHALL be rejected with a typed query error naming the clause. Every row the aggregation reads SHALL be restricted by `c` — the source value, every column-valued parameter (`weight=`, `other=`), the ranking key of `first` / `last`, and every row a custom aggregation's formula reads directly (`COUNT(*)`, a bare column); literal parameters are unaffected. The restriction SHALL apply to the aggregation's own rows only, never to the query's result rows, a windowed aggregation's time buckets or any other measure. A grouped cell with rows but none passing `c` SHALL take the aggregation's empty value — NULL for a custom aggregation; with no grain, a custom aggregation SHALL read its formula's value over no rows. The clause SHALL compose with `partition_by=` and `window=` on every aggregation — a ranked `first` / `last` and a count whose condition reads a joined dataset included — a windowed aggregation reading only the interval rows passing `c`. An unnamed formula containing a filtered aggregation SHALL take its result key by the one naming rule (`queries/measure-naming` › One namer derives every name, at every depth), the clause spelled `_filter_<condition>` after the aggregation's parameters — the same rule whether or not the condition holds a `{variable}`, a variable naming itself by its placeholder — and spellings of one formula that differ only in case or whitespace SHALL share that key. A filtered aggregation and the same aggregation unfiltered, or filtered by a different condition, SHALL never share a result key or a value, whether they are named or unnamed, in one formula or in separate measures.

#### Scenario: Filtered count
- **WHEN** a query on `orders` by `region` has measure `count(*) FILTER (WHERE status = 'paid')`
- **THEN** each region's value is its number of paid orders, 0 where it has none

#### Scenario: Filtered sum equals a masked sum
- **WHEN** one measure is `sum(amount) FILTER (WHERE status = 'paid')` and another `sum(iif(status = 'paid', amount, NULL))`
- **THEN** both return the same values

#### Scenario: Filtered weighted average uses only passing rows
- **WHEN** a measure is `weighted_avg(price, weight=quantity) FILTER (WHERE status = 'paid')`
- **THEN** it equals the weighted average computed over the paid rows alone, numerator and denominator both

#### Scenario: Filtered last picks the newest passing row
- **WHEN** a query by `customer_id` has measure `last(balance, updated_at) FILTER (WHERE status = 'active')` and a customer's newest row is inactive
- **THEN** the value is the balance of that customer's newest active row

#### Scenario: Aggregate inside the condition rejected
- **WHEN** a measure is `sum(amount) FILTER (WHERE amount > avg(amount))`
- **THEN** it is rejected with the typed error naming the FILTER clause

#### Scenario: With partition_by
- **WHEN** a query by `region, city` has measure `sum(amount, partition_by=region) FILTER (WHERE status = 'paid')`
- **THEN** each row carries its region's paid total

#### Scenario: Constant condition named from its text
- **WHEN** a query on `orders` has the unnamed measures `count(*) FILTER (WHERE status = 'paid')` and `sum(amount) FILTER (WHERE amount > 10)`
- **THEN** their result keys are `orders._count_filter_status_paid` and `orders.amount_sum_filter_amount_10`, never a name built from an internal masked form

#### Scenario: Variable and constant conditions follow one rule
- **WHEN** one query has the unnamed measure `sum(amount) FILTER (WHERE amount > {n})` with `n = 10` and another has `sum(amount) FILTER (WHERE amount > 10)`
- **THEN** their result keys are `orders.amount_sum_filter_amount_n` and `orders.amount_sum_filter_amount_10`, both derived from the formula as written

#### Scenario: Spellings of one formula share a key
- **WHEN** the unnamed measure is written `count(*) filter (where status = 'paid')` instead
- **THEN** its result key is `orders._count_filter_status_paid`

#### Scenario: Filtered first beside the unfiltered first
- **WHEN** a query on `orders` has the unnamed measures `first(amount) FILTER (WHERE status = 'open')` and `first(amount)`, and a second query has the same two measures named `fo` and `f`
- **THEN** both queries execute, each measure under its own result key, with `fo` the amount of the earliest open order and `f` the amount of the earliest order

#### Scenario: Filtered and unfiltered first inside one formula
- **WHEN** a measure is `first(amount) FILTER (WHERE status = 'open') - first(amount)` and the same with `last`
- **THEN** each returns the difference of the two distinct picks, never 0 from one pick read twice

#### Scenario: Conditions whose names coincide stay distinct
- **WHEN** a query has the measures `first(amount) FILTER (WHERE status = 'open')` and `first(amount) FILTER (WHERE status <> 'open')`, named `a` and `b`
- **THEN** `a` is the amount of the earliest open order and `b` the amount of the earliest order that is not open

#### Scenario: Filtered star count over a joined condition beside the plain count
- **WHEN** a query on `orders` has the unnamed measures `count(*) FILTER (WHERE customers.name = 'Alice')` and `count(*)`
- **THEN** both execute under distinct result keys, with Alice's order count and the total order count

#### Scenario: Ordering by the filtered formula
- **WHEN** a query on `orders` by `status` has the measure `count(*) FILTER (WHERE status = 'paid')` and orders by the same formula text descending
- **THEN** the order applies to that measure's column

#### Scenario: Filtered custom row count
- **WHEN** `orders` defines the custom aggregation `rows` with formula `COUNT(*)` and a query on `orders` by `region` has measure `rows(amount) FILTER (WHERE status = 'paid')`
- **THEN** each region's value is its number of paid orders, and NULL for a region whose orders include none that are paid

#### Scenario: Filtered custom formula reading a raw column
- **WHEN** `orders` defines the custom aggregation `per_order` with formula `SUM({value}) / COUNT(DISTINCT id)` and a measure is `per_order(amount) FILTER (WHERE status = 'paid')`
- **THEN** it equals the paid amount divided by the number of distinct paid orders, grouped or ungrouped

#### Scenario: Filtered custom formula reading only placeholders
- **WHEN** `orders` defines `wsum` with formula `SUM({value} * {weight})` (`weight` defaulting to `quantity`) and a measure is `wsum(price) FILTER (WHERE status = 'paid')`
- **THEN** it equals `wsum(price)` over a query restricted to the paid rows

#### Scenario: Ungrouped filtered custom aggregation with no passing rows
- **WHEN** a query on `orders` with no dimensions has measure `rows(amount) FILTER (WHERE status = 'none')`
- **THEN** the value is 0, the formula's value over no rows

#### Scenario: Filtered custom aggregation in a trailing window
- **WHEN** a query on `orders` by month has measure `rows(amount, window='2m') FILTER (WHERE status = 'paid')` and one month has orders but none paid while the month before has a paid order
- **THEN** that month is in the result and its value counts the paid orders of its trailing interval

#### Scenario: Filtered custom aggregation beside unfiltered measures
- **WHEN** a query on `orders` by `region` has the measures `rows(amount) FILTER (WHERE status = 'paid')`, `rows(amount)` and `count(*)`
- **THEN** the result has one row per region and the unfiltered measures equal their values in the query without the filtered one

#### Scenario: Filtered custom aggregation over a joined model
- **WHEN** a query on `customers` by `name` has measure `rows(orders.amount) FILTER (WHERE orders.status = 'paid')`
- **THEN** each customer's value is their number of paid orders, NULL for a customer with no paid order

#### Scenario: Filtered first or last in a trailing window
- **WHEN** on the dated fixture of `queries/partitioned-aggregates` › Re-aggregation consumes attached operands as datasets a query by `region` and month selects `last(amount, window='3m') FILTER (WHERE city = 'Alpha')` beside `last(amount, window='3m')`
- **THEN** the filtered pick reads North Jan 10 · Feb 30 · Mar 30 and South Jan 40 · Mar 40 · Apr 1 — the latest interval row passing the condition — while the unfiltered pick reads North March 7 and South March 100, by executed values on SQLite and DuckDB

#### Scenario: Windowed star count over a joined condition
- **WHEN** on the same fixture a query by `region` and month selects `count(*, window='3m') FILTER (WHERE cities.country = 'UK')`
- **THEN** it reads North Jan 1 · Feb 3 · Mar 3 and South Jan 1 · Mar 2 · Apr 2, the interval rows whose city is in the UK


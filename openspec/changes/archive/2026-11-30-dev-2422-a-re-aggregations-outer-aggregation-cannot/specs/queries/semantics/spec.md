## MODIFIED Requirements

### Requirement: first and last over an aggregate rank their operand's cells
`first` / `last(value, [key], partition_by=, window=, FILTER)` SHALL always be an
aggregation. Over a source with a row-level leaf — a mixed source included, its attached
values broadcast onto the rows — it SHALL rank its home's rows. Over a source with no
row-level leaf — an aggregate (`last(sum(x))`), a saved aggregate metric, a grained
transform, or arithmetic and scalar calls over them — it SHALL be a second-order
aggregation homed on its operand dataset (› Second-order aggregation over attached
values), `first` picking the value of the operand cell with the least ranking key and
`last` the greatest. Its operand dataset SHALL be exactly the domain of
`queries/transforms` › Transforms evaluate over their operand's domain: its constituents'
own cells at the recursive union of their grains, coarser constituents broadcast onto
them, extended over the spine only as that requirement states, and never a cell that only
a sibling term of the query supplies. A cell with no operand cells SHALL be NULL; ties on
a non-unique key are nondeterministic. NULL ranking keys follow
`aggregations/functional-form` › first and last never pick a NULL ranking key. The result
SHALL keep its operand's value type, a boolean operand giving a boolean result in every
position. `window=` and `FILTER (WHERE …)` on it SHALL be accepted as on any
re-aggregation (`queries/partitioned-aggregates` › Re-aggregation consumes attached
operands as datasets): `FILTER` restricts the cells it picks among, its condition
determined by the operand grain, and `window=` picks within each output cell's trailing
interval of cells, the ranking key defaulting to the active time bucket and the windowed
pick keeping that bucket in its grain. Its default grain is its operand's (› A ranked
aggregation's grain drops its ranking key), so it is grain-self-contained without
`partition_by=`. Every shape the
former `first` / `last` transform reading accepted SHALL keep its values in every
position — measure, filter, order key, aggregation source, aggregation parameter, mixed
source, transform input, computed dimension and downstream stage — stored metrics
included. An unwindowed `first` / `last` SHALL supply the same rows as `sum` over the same
home and dimensions (`queries/population` › Rows of an inferred query are the row supply).

Scenarios marked "the snapshot fixture" use the fixture of `queries/partitioned-aggregates` ›
Re-aggregation over ranked and windowed operands, grouped by `customer_id` with a month time
dimension on `snapshot_date`; there `sum(balance)` is (100, Jan) 370, (100, Feb) 160,
(200, Jan) 70 and (200, Feb) NULL.

#### Scenario: Last over an aggregate reads the latest cell in every position
- **WHEN** on the snapshot fixture `last(sum(balance))` is selected as a measure, as the
  filter `last(sum(balance)) > 100`, as a descending order key, inside
  `rank(last(sum(balance)), direction='desc')`, as the source of `max(…)`, as the
  `weight=` of `weighted_avg(balance, weight=…)`, inside the mixed source
  `sum(balance * last(sum(balance)))`, and in a downstream stage over a monthly stage
- **THEN** every position reads the per-customer value — 160 for customer 100, NULL for
  customer 200 — directly or as the input of its enclosing expression, equal to the former
  transform reading by independent hand-computed oracles on SQLite and DuckDB: the filter
  keeps exactly customer 100's rows and the rank is 1 for customer 100 and NULL for
  customer 200

#### Scenario: A stored first or last metric keeps its meaning
- **WHEN** on-disk YAML storage holds the saved metrics `bal = sum(balance)`,
  `close = last(bal)`, `close_raw = last(balance)` and the nested
  `close_rank = rank(last(bal), direction='desc')`, and a
  query on the snapshot fixture uses each as a measure, a filter and an order key
- **THEN** each returns the values it returned before `first` / `last` stopped being
  transforms — `close` 160 / NULL, `close_raw` the per-month closing balance — by executed
  values

#### Scenario: A spine-backed operand picks its empty last bucket
- **WHEN** a spine query by month of `time_spine.timestamp` over January to April 2025 on
  the daily-sales data selects `last(count(sales.*))`
- **THEN** every row reads 0 — April, a bucket in range with no sales — while the same
  measure without the spine reads 1, the March count

#### Scenario: A mixed-grain operand ranks its union-grain cells
- **WHEN** on the snapshot fixture a query selects
  `last(sum(balance, partition_by=[customer_id, snapshot_date]) - sum(balance, partition_by=snapshot_date))`
- **THEN** the operand dataset is the `(customer_id, month)` cells with the month totals
  (January 440, February 160) broadcast onto them, and customer 100 reads 0 and customer
  200 NULL, by executed values

#### Scenario: Boolean typing is preserved
- **WHEN** a query over a month time dimension selects `last(max(flag))` for a boolean
  `flag`, in the filter `last(max(flag)) = true`, in the comparison
  `last(max(flag)) = max(flag)`, and as the source of `count(…)`
- **THEN** the value is a BOOLEAN in every position and each reads the values of the
  former transform reading on SQLite, DuckDB and Postgres

#### Scenario: window and FILTER over an aggregate operand are refused
- **WHEN** on the snapshot fixture a query selects `last(sum(balance), window='60d')` and
  `first(sum(balance), window='60d')`, another `last(sum(balance)) FILTER (WHERE balance > 0)`,
  and another `last(sum(balance)) FILTER (WHERE customer_id = 100)`
- **THEN** neither clause is refused as such any longer — the former pin is retired: the
  windowed `last` reads (100, Jan) 370, (100, Feb) 160, (200, Jan) 70 and (200, Feb) NULL
  and the windowed `first` 370, 370, 70 and 70, each month keeping its bucket; the first
  filter fails at plan time with an `AggregationFilterError` naming `balance`, a column the
  `(customer_id, month)` grain does not determine; and the second filter reads 160 for
  customer 100 and NULL for customer 200, which has no passing cell, by executed values on
  SQLite and DuckDB

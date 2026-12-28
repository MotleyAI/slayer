## MODIFIED Requirements

### Requirement: Transforms evaluate over their operand's domain
Every transform — the rank family (`rank`, `dense_rank`, `percent_rank`, `ntile`), `cumsum`, `lag`, `lead`, `time_shift`, `change`, `change_pct` and `consecutive_periods` — SHALL evaluate over its operand's domain in every position — dimension, measure, filter, order key, aggregation source and aggregation parameter, at any depth — and whether or not the query names `population`. In the first four its result attaches to the query's cells on its result grain; inside an aggregation, the aggregation reads the transform's cells at its result grain, never the rows of the aggregation's own operand, so the transform reads the same value in every position. The domain SHALL be the cells of the operand's constituents at the operand grain: an aggregate constituent's cells are the grain tuples its filtered home rows reach (rows hidden by a model filter or a row-level-security policy do not exist); a windowed aggregate constituent's cells are those of the same aggregate without `window=`; a nested transform constituent's cells are its own result cells; constituents at the full operand grain supply their cells, and a coarser constituent's cells extend to the agreeing cells of the finer constituents, else of the query's dimension anchor; an operand with no aggregate constituent takes the dimension anchor's cells. In a spine query the domain SHALL be the operand's non-time tuples that have a cell in a visible bucket of the frame the operand is evaluated in — for a shifted operand, the moved frame —, judged as the row supply judges them (`queries/time-spine` › A spine query's population is the spine times P): a windowed constituent's tuple, plain or a windowed aggregation over an aggregate, has a cell in a bucket iff its window for that bucket holds a home row, also one before the frame. Each such tuple SHALL be crossed with every bucket in range, and no other tuple SHALL be in the domain but those a filled dimension adds. With filled dimensions (`queries/population` › A filled dimension lists every value of its fill set as a row) the domain SHALL be its **fill**: the domain above together with every value of each filled dimension's fill set crossed with the domain's distinct tuples of the other operand grain members, read from the domain, never from the query's rows or a sibling measure. A query cell outside the domain SHALL read NULL for the transform. The query's rows, its other measures, its measure-typed filters, its order, and the dimensions, sibling constituents and parameters of an aggregation enclosing the transform SHALL NOT change a transform's value in any cell, and a transform used only in a filter or the order SHALL supply no rows. Ranking, row offsets (`lag`, `lead`) and running totals SHALL step over the domain's cells only; calendar-step transforms keep stepping by calendar buckets. A NULL time bucket SHALL have no position on the time axis on every dialect: it is adjacent to no bucket, so a preserving time-ordered transform evaluates it as a series of its own (`cumsum` reads its own value; `lag`, `lead`, `time_shift`, `change` and `change_pct` read NULL there), and it never contributes to or reads from another bucket's value; the rank family treats it as an ordinary cell. A `first` / `last` over an aggregate is an aggregation, not a transform, and ranks exactly this domain's cells (`queries/semantics` › first and last over an aggregate rank their operand's cells).

Scenarios marked "the Appendix B seed" use customers C1 EAST retail, C2 EAST corporate, C3 WEST retail, C4 NORTH retail; orders C1 100 (2025-01-10), C1 200 (2025-02-10), C2 50 (2025-01-20), C3 300 (2025-02-20); returns C1 25, C4 10. "Daily sales" uses `sales` 10 on 2025-01-05 and 30 on 2025-03-05, and `refunds` 5 on 2025-02-05, both joining a `days` dataset. "The city seed" uses one dataset `orders` with North/A 10 (2025-01-10) and 25 (2025-02-10), North/B 30 (2025-01-11) and 40 (2025-02-11), South/C 50 (2025-01-12), South/D 20 (2025-01-13) and 40 (2025-02-13): city totals A 35, B 70, C 50, D 60; region totals North 105, South 110; region-month totals North 40 and 65, South 70 and 40. "The shifted-window seed" uses customers 1 (region N), 2 (S) and 3 (E) and orders 1 (customer 1, 2025-01-10, 100), 2 (customer 2, 2025-01-20, 50) and 3 (customer 1, 2025-02-05, 70), queried by `customers.region` and the month of `time_spine.timestamp` with `date_range` [start, 2025-06-30]; a `window='60d'` frame of a month bucket holds the rows whose time lies in `[bucket_end − 60 days, bucket_end)`; values are executed on SQLite and DuckDB.

#### Scenario: A sibling that adds rows leaves rank-family values unchanged
- **WHEN** a query without `population` on the Appendix B seed groups by `customers.region` and selects `percent_rank(count(orders.*))` and `ntile(count(orders.*), n=2)`, once alone and once with `returns.total_returns` added
- **THEN** both runs read EAST (1, 2) and WEST (0, 1), and the NORTH row the sibling adds reads NULL for both transforms

#### Scenario: lag skips gaps without the spine
- **WHEN** a daily-sales query by month of `days.day` selects `lag(sum(sales.amount))`, once alone and once with `sum(refunds.amount)` added
- **THEN** January reads NULL and March reads 10 in both runs, and the February row the sibling adds reads NULL

#### Scenario: A nested transform is a constituent at its result grain
- **WHEN** the daily-sales query selects `lag(cumsum(sum(sales.amount)))`, once alone and once with `sum(refunds.amount)` added
- **THEN** January reads NULL and March reads 10 in both runs: `lag` steps over the running total's own cells

#### Scenario: A collapsing pick reads the operand's cells
- **WHEN** the daily-sales query selects `last(sum(sales.amount))`, once alone and once beside `sum(refunds.amount)` with a refund dated in April
- **THEN** every row of both runs reads 30, the latest month with sales — the second-order `last` ranks this domain's cells — never the April row the sibling adds

#### Scenario: A coarser operand ranks its own cells
- **WHEN** a query without `population` on the Appendix B seed groups by `customers.region` and `customers.segment` and selects only `rank(sum(orders.amount, partition_by=customers.region), direction='desc')`
- **THEN** the rows are (EAST, retail) 1, (EAST, corporate) 1 and (WEST, retail) 2: the two regions with orders are ranked and broadcast, and NORTH supplies no row

#### Scenario: A mixed-grain operand ranks the union-grain cells
- **WHEN** a query on the Appendix B seed groups by `customers.region` and `customers.segment` and selects `rank(sum(orders.amount, partition_by=customers.region) - sum(orders.amount, partition_by=[customers.region, customers.segment]), direction='desc')`
- **THEN** exactly the cells (EAST, retail), (EAST, corporate) and (WEST, retail) are ranked, the region totals broadcast onto them, and the values are correct by executed values

#### Scenario: A named population does not widen the domain
- **WHEN** a query on the Appendix B seed names `population: customers`, groups by `customers.region` and selects `percent_rank(count(orders.*))`
- **THEN** EAST reads 1, WEST 0 and NORTH NULL

#### Scenario: A hand-made calendar population is not a dense series
- **WHEN** a query on the spine scenario datasource names `population: calendar` (one row per day, Jan–Jun 2025, joined from `return_date`), groups by month of `calendar.date` and selects `lag(sum(returns.amount))`
- **THEN** the months read NULL, NULL, 20, NULL, 10, NULL — `lag` steps over the months with returns only — while the same measure over the spine reads NULL, NULL, 20, 10, NULL, 5

#### Scenario: Filter and order positions read the same values
- **WHEN** the Appendix B query by `customers.region` with `orders.total_revenue` and `returns.total_returns` filters `percent_rank(count(orders.*)) = 1`, and another orders by `percent_rank(count(orders.*))` descending
- **THEN** the filter keeps exactly the EAST row, the order puts EAST before WEST, and neither changes any surviving value

#### Scenario: A filter-only transform supplies no rows
- **WHEN** a query without `population` on the Appendix B seed groups by `customers.region`, selects only `returns.total_returns` and filters `percent_rank(count(orders.*)) = 1`
- **THEN** the only row is EAST 25: WEST, which only the transform's domain holds, never becomes a row

#### Scenario: A NULL time bucket is adjacent to no bucket
- **WHEN** a query rooted at `customers` selects `cumsum(sum(customers.spend))` and `lag(sum(customers.spend))` by month of `orders.ordered_at`, a customer without orders (spend 55) falling in the NULL bucket beside monthly sums 100, 150, 100, 110 for 2024-01 to 2024-04
- **THEN** on SQLite and DuckDB alike the running total reads 100, 250, 350, 460 and 55 in the NULL bucket, and `lag` reads NULL, 100, 150, 100 and NULL in the NULL bucket

#### Scenario: A transform over a windowed aggregate reads the aggregate's own cells
- **WHEN** over the association seed of `queries/population` a query without `population` groups by `orders.status` and the month of `customers.signup_at` and selects `count(customers.*, window='60d')` as `w` with, in turn, `lag(w)`, `cumsum(w)`, `time_shift(w, -1)` and `change(w)` spelled over the same aggregate
- **THEN** on SQLite and DuckDB the cells (open, January), (open, March), (paid, January), (paid, February), (NULL, April) and (NULL, May) read `w` 1, 1, 1, 2, 1, 1; `lag` NULL, 1, NULL, 1, NULL, 1; `cumsum` 1, 2, 1, 3, 1, 2; `time_shift` NULL, NULL, NULL, 1, NULL, 1 — (open, February) is no cell of the aggregate, so (open, March) reads NULL —; and `change` NULL, NULL, NULL, 1, NULL, 0

#### Scenario: A sibling or a named population leaves a transform over a windowed aggregate unchanged
- **WHEN** each query of the previous scenario runs again beside `sum(orders.amount)`, and again naming `population: customers`; and a query by `products.category` and the month of `orders.ordered_at` selects `cumsum(count(customers.*, window='60d'))` alone, beside `sum(orders.amount)` and naming `population: customers`
- **THEN** every transform reads, cell by cell, its value in the query where it is the only metric; the second query's running total reads (food, March) 1, (toys, January) 1, (toys, February) 3, (NULL, April) 1 and (NULL, NULL) 0 in all three runs

#### Scenario: Over the spine, a transform over a windowed aggregate steps over its home's tuples
- **WHEN** over the association seed a query without `population` groups by `orders.status` and the month of `time_spine.timestamp` with `date_range` 2024-01-01 to 2024-06-30 and selects `time_shift(count(customers.*, window='60d'), -1)`, once alone, once beside `sum(orders.amount)` and once naming `population: customers`
- **THEN** on SQLite and DuckDB all three runs read, January to June, `open` 0, 1, 1, 1, 0, 0; `paid` 0, 1, 2, 1, 0, 0; and NULL 0, 0, 0, 0, 1, 1: the NULL tuple, which only `customers` reaches, is in the series, and every bucket the frame reaches carries its value

#### Scenario: Inside an aggregation, a coarser operand ranks its own cells
- **WHEN** a query on the city seed groups by `orders.region` and `orders.city` and selects `rank(sum(orders.amount, partition_by=orders.region), direction='desc')` as `r` and `max(rank(sum(orders.amount, partition_by=orders.region), direction='desc'))` as `m`
- **THEN** on SQLite and DuckDB every row reads `r` = `m`, North 2 and South 1, and `m` carries the `associated` warning naming `city`

#### Scenario: Inside an aggregation, a re-aggregated operand ranks its own cells
- **WHEN** a query on the city seed groups by `orders.region` and `orders.city` and selects `max(rank(max(sum(orders.amount, partition_by=[orders.region, orders.city]), partition_by=orders.region), direction='desc'))`
- **THEN** every North row reads 1 and every South row 2

#### Scenario: Inside an aggregation, a windowed operand collapsed by last ranks its own cells
- **WHEN** a query on the city seed groups by `orders.region` and the month of `orders.ordered_at` and selects `max(rank(last(sum(orders.amount, window='2m', partition_by=[orders.region, orders.ordered_at])), direction='desc'))`
- **THEN** both North months read 2 and both South months 1

#### Scenario: A finer sibling constituent does not widen a transform's domain
- **WHEN** a query on the city seed groups by `orders.region` and selects `max(rank(sum(orders.amount, partition_by=orders.region), direction='desc') + sum(orders.amount, partition_by=[orders.region, orders.city]))`
- **THEN** North reads 72 and South 61

#### Scenario: Every aggregation and rank-family member reads the transform's cells
- **WHEN** a query on the city seed groups by `orders.region` and `orders.city` and selects `sum(rank(sum(orders.amount, partition_by=orders.region), direction='desc'))` and `max(percent_rank(sum(orders.amount, partition_by=orders.region)))`
- **THEN** the North rows read 2 and 0 and the South rows 1 and 1

#### Scenario: As an aggregation parameter a transform reads its own cells
- **WHEN** a query on the city seed with no dimensions selects `weighted_avg(sum(orders.amount, partition_by=[orders.region, orders.city]), weight=T)` for `T` in turn `rank(sum(orders.amount, partition_by=orders.region), direction='desc')`, `rank(max(sum(orders.amount, partition_by=[orders.region, orders.city]), partition_by=orders.region), direction='desc')` and `percent_rank(sum(orders.amount, partition_by=orders.region))`; and a query grouped by the month of `orders.ordered_at` selects `weighted_avg(sum(orders.amount, partition_by=[orders.region, orders.city, orders.ordered_at]), weight=rank(last(sum(orders.amount, window='2m', partition_by=[orders.region, orders.ordered_at])), direction='desc'))`
- **THEN** the first reads 320/6, the second 325/6 and the third 55; the monthly query reads January 25 and February 34

#### Scenario: Filter and order read a transform inside an aggregation at its metric-position value
- **WHEN** a query on the city seed groups by `orders.region` and `orders.city`, selects `sum(orders.amount)` and filters `max(rank(sum(orders.amount, partition_by=orders.region), direction='desc')) = 2`; and the same query without the filter orders by `max(rank(sum(orders.amount, partition_by=orders.region), direction='desc'))` ascending
- **THEN** the filter keeps exactly the rows North/A and North/B, and the order puts both South rows before both North rows

#### Scenario: Transforms already evaluated over their own cells keep their values
- **WHEN** a query on the city seed groups by `orders.region` and `orders.city` and selects `sum(orders.amount * rank(sum(orders.amount, partition_by=orders.region), direction='desc'))`; a query grouped by `orders.region` and the month of `orders.ordered_at` selects `max(cumsum(sum(orders.amount, partition_by=[orders.region, orders.ordered_at])) + 0 * sum(orders.amount, partition_by=[orders.region, orders.city, orders.ordered_at]))`; a query grouped by `orders.region`, `orders.city` and the month of `orders.ordered_at` selects `max(time_shift(cumsum(sum(orders.amount, partition_by=[orders.region, orders.ordered_at])), -1))` and `max(time_shift(rank(sum(orders.amount, partition_by=[orders.region, orders.ordered_at]), direction='desc'), -1))`; and a query without `population` on the Appendix B seed groups by `customers.region` and selects `sum(rank(sum(returns.amount), direction='desc'))`
- **THEN** the first reads A 70, B 140, C 50, D 60; the second North 40 and 105, South 70 and 110; the third reads NULL in January and, in February, 40 and 3 on the North rows and 70 and 1 on the South row; and the fourth reads EAST 1 and NORTH 2, the NORTH cell, which only `returns` reaches, present

#### Scenario: Inside an aggregation, a sibling from another dataset leaves the transform's cells unchanged
- **WHEN** a query without `population` on the Appendix B seed groups by `customers.region` and selects, in turn, `sum(T + 0 * count(orders.order_id))` and the metric `T + 0 * count(orders.order_id)` for `T` each of `rank(sum(returns.amount), direction='asc')`, `percent_rank(sum(returns.amount))` and `rank(count(returns.return_id), direction='asc')`
- **THEN** on SQLite and DuckDB both forms read EAST 2, 1.0 and 1 and NORTH 1, 0.0 and 1 — the NORTH cell, which only `returns` reaches, present — and WEST, which only `orders` supplies, is a row of both forms reading NULL (`queries/population` › Rows of an inferred query are the row supply)

#### Scenario: Inside an aggregation, a coarser transform constituent restricts the anchor's cells
- **WHEN** a query without `population` on the Appendix B seed groups by `customers.region` and selects `sum(coalesce(rank(sum(returns.amount), direction='asc'), 0) + count(orders.order_id, partition_by=customers.segment))` beside `count(orders.order_id)` and `sum(returns.amount)`
- **THEN** EAST reads 8, NORTH 4 and WEST NULL: WEST is no cell of the rank, so no operand cell agrees with it

#### Scenario: Inside an aggregation, a re-aggregation constituent supplies its own cells
- **WHEN** a query without `population` on the Appendix B seed groups by `customers.region` and selects, beside `count(orders.order_id)` and `sum(returns.amount)`, `sum(rank(max(sum(returns.amount, partition_by=[customers.region, customers.segment]), partition_by=customers.region), direction='asc') + 0 * count(orders.order_id))`, and separately `sum(coalesce(max(sum(returns.amount, partition_by=[customers.region, customers.segment]), partition_by=customers.region), -1) + 0 * count(orders.order_id))`
- **THEN** on SQLite and DuckDB the first reads EAST 2, NORTH 1 and WEST NULL — its metric-position values — and the second EAST 25, NORTH 10 and WEST -1

#### Scenario: Inside an aggregation, an aggregate-free transform ranks the anchor's cells
- **WHEN** a query without `population` on the Appendix B seed groups by `customers.region` and selects `sum(coalesce(rank(customers.region, direction='asc'), -1) + 0 * count(orders.order_id))` beside `count(orders.order_id)` and `sum(returns.amount)`
- **THEN** EAST reads 1, NORTH 2 and WEST 3, the values of the metric `rank(customers.region, direction='asc')`

#### Scenario: Inside an aggregation, a time-ordered transform beside another dataset's aggregate steps over its own cells
- **WHEN** a daily-sales query by month of `days.day` selects `sum(refunds.amount)` and, in turn, `sum(X + 0 * coalesce(sum(refunds.amount), 0))` for `X` each of `lag(sum(sales.amount))`, `cumsum(sum(sales.amount))` and `time_shift(sum(sales.amount), -2)`
- **THEN** on SQLite and DuckDB `lag` reads January NULL, February NULL, March 10; `cumsum` January 10, February NULL, March 40; and `time_shift` January NULL, February NULL, March 10 — each the metric-position value of `X`

#### Scenario: Inside an aggregation, a FILTERed inner aggregate supplies its home's cells
- **WHEN** a query without `population` on the Appendix B seed groups by `customers.region` and selects `sum(coalesce(rank(sum(returns.amount) FILTER (WHERE returns.amount > 20), direction='asc'), -1) + 0 * count(orders.order_id))` beside `count(orders.order_id)` and `sum(returns.amount)`
- **THEN** EAST reads 1, NORTH -1 and WEST -1: the `FILTER` narrows only the inner aggregate's value, so NORTH is a cell of the rank with no value

#### Scenario: As an aggregation parameter inside a transform, the NULL cell reads the metric-position value
- **WHEN** a query on the Appendix B seed, with `visits` C4, C4 and C3 joining `customers`, names `population: customers`, groups by `orders.status` and selects `max(rank(weighted_avg(returns.amount, weight=W), direction='desc'))` and the metric `rank(weighted_avg(returns.amount, weight=W), direction='desc')` for `W` each of `count(visits.*)`, `count(customers.*)` and `sum(orders.amount)`
- **THEN** both forms read, for `completed`, `open` and the NULL status in turn: NULL, 1, 2 for `count(visits.*)`; 1, 1, 3 for `count(customers.*)`; and 1, 1, NULL for `sum(orders.amount)`

#### Scenario: Over the spine, a shifted windowed aggregate keeps a group whose window reaches before the moved frame
- **WHEN** the shifted-window seed query names `population: customers` and selects `time_shift(sum(orders.amount, window='60d'), -1)`, once with start 2025-02-01 and once with start 2025-03-01, and again with the orders' time a TIMESTAMP column
- **THEN** (N, Mar) reads 170 and (S, Mar) reads 50 in every run — February's window holds S's January order —, and every cell both starts return, E's included, reads the same value with the same `row_sources`

#### Scenario: Over the spine, a shifted windowed count and its change are independent of the frame start
- **WHEN** the shifted-window seed query names `population: customers` and selects `time_shift(count(orders.id, window='60d'), -1)`, `change(count(orders.id, window='60d'))` and `change_pct(count(orders.id, window='60d'))`, once with start 2025-02-01 and once with start 2025-03-01
- **THEN** (S, Mar) reads 1 for the shift and -1 for `change` in both runs, `change_pct` reads the same non-NULL value in both runs, and every cell both starts return reads the same

#### Scenario: Over the spine, an inferred query keeps the groups a shifted window supplies
- **WHEN** the shifted-window seed query omits `population` and selects `time_shift(sum(orders.amount, window='60d'), -1)`, and again `sum(time_shift(sum(orders.amount, window='60d'), -1))`, once with start 2025-02-01 and once with start 2025-03-01
- **THEN** with start 2025-03-01 both forms return N 170, 70, NULL, NULL and S 50, NULL, NULL, NULL for March to June, and every cell both starts return reads the same

#### Scenario: Over the spine, a dimensionless shifted window reads every group's rows
- **WHEN** the shifted-window seed query names no dimension but the spine month and selects `time_shift(sum(orders.amount, window='60d'), -1)`, once with start 2025-02-01 and once with start 2025-03-01
- **THEN** March reads 220 in both runs

#### Scenario: Over the spine, a forward or nested shift of a windowed aggregate is independent of the frame start
- **WHEN** the shifted-window seed query names `population: customers` and selects `time_shift(sum(orders.amount, window='60d'), 1)` with starts 2024-12-01 and 2025-01-01, and `time_shift(time_shift(sum(orders.amount, window='60d'), -1), -1)` with starts 2025-02-01 and 2025-04-01
- **THEN** the forward shift reads (N, Jan) 170 and (S, Jan) 50 with both starts, the nested shift reads (N, Apr) 170 and (S, Apr) 50 with both starts, and every cell both starts of a form return reads the same

#### Scenario: Under a shift, a rank over a windowed aggregate ranks the groups its windows reach
- **WHEN** the shifted-window seed query names `population: customers`, starts 2025-04-01 and selects `time_shift(rank(count(orders.id, window='60d'), direction='asc'), -1)`
- **THEN** N reads 3, 1 and 1 for April to June — its moved frame's cells March, April and May count 1, 0 and 0, N's February order lying in March's window —, and S and E read NULL: no window of March to May holds their rows

#### Scenario: Under a shift, a rank over a windowed outer aggregation ranks no group whose windows are all empty
- **WHEN** the shifted-window seed query names `population: customers`, starts 2025-05-01 and selects `time_shift(rank(sum(count(orders.id), window='60d'), direction='asc'), -1)`
- **THEN** every cell reads NULL: no window of the moved frame's April and May holds a row of any group

#### Scenario: A rank over filled dimensions ranks the empty cells
- **WHEN** the grid seed query (`queries/population` › A filled dimension lists every value of its fill set as a row) lists `fill(transitions.tier_last_year)` and `fill(transitions.tier_this_year)` and selects `dense_rank(count(transitions.*))`
- **THEN** (bronze, silver) ranks 1, the five other observed moves rank 2, and the ten empty cells rank 3

#### Scenario: A sibling measure never changes a transform over filled dimensions
- **WHEN** the per-group spine query of `queries/time-spine` over Feb–Mar also lists `fill(orders.customer_id, customers.id)` and selects `cumsum(count(orders.*))`, once alone and once with `sum(returns.amount)` added
- **THEN** every row of the first run reads the same `cumsum` value in the second run

## MODIFIED Requirements

### Requirement: A spine query's population is the spine times P

A query with one or more time dimensions on `time_spine.timestamp` SHALL have population `time_spine × P`, with one row per combination of a spine bucket in range and a tuple of P. When the query names `population` without `population_inferred: true`, P SHALL be that model's distinct value combinations of the other dimensions among its filtered rows, and adding or removing a measure SHALL never change the row set. Otherwise P SHALL be the row supply of the other dimensions and time dimensions (`queries/population`): the union of each top-level measure's non-time tuples that have a cell in a visible bucket, a second-order measure's being its operand's, judged with every `window=` and `time_shift` its source carries — so a group whose facts all lie outside the spine bounds is no row, and a home row whose dimension path is broken lands in the NULL tuple — the dimension anchor's tuples restricted by the spine bounds when there are no measures, and the one-row unit when there are no other dimensions; adding a measure SHALL never remove a row or change a value in an existing row. `population: time_spine` denotes the unit. The population SHALL be reported as `time_spine × P` for a named P and `time_spine × A` otherwise, A the dimension anchor of the other dimensions, and `row_sources` SHALL list the supplying homes and every anchor component used to extend coarser cells. This SHALL hold for every query of a query list alike: the main query and each named stage.

#### Scenario: Every month in range, both facts on one axis

- **WHEN** a query groups by months Jan–Jun and selects `sum(orders.amount)`, `sum(returns.amount)` and `count(orders.id)`
- **THEN** the rows are Jan (150, NULL, 2), Feb (70, 20, 1), Mar (NULL, 10, 0), Apr (NULL, NULL, 0), May (NULL, 5, 0), Jun (NULL, NULL, 0), with no warnings

#### Scenario: Per-group grid

- **WHEN** the query groups by `customers.region` and the spine month with `date_range: ["2025-01-01", "2025-03-31"]` and selects `sum(orders.amount)` and `sum(returns.amount)`
- **THEN** there are 6 rows (regions N, S × Jan–Mar): N Jan (100, NULL), N Feb (70, 20), N Mar (NULL, NULL), S Jan (50, NULL), S Feb (NULL, NULL), S Mar (NULL, 10); region E, with no fact in range, is no row, the population is reported `time_spine × customers` and `row_sources` is `["orders", "returns"]`

#### Scenario: Explicit P and explicit spine

- **WHEN** the per-group query names `population: customers`, and the two-fact query names `population: time_spine`
- **THEN** the first returns 9 rows (regions N, S, E × Jan–Mar): the inferred twin's rows plus E with NULL in every month; the second returns exactly the rows of its inferred twin

#### Scenario: Two spine time dimensions

- **WHEN** a query groups by the spine at `year` and at `month` over Jan–Jun
- **THEN** there are 6 rows, each month paired with year 2025

#### Scenario: Measures never change the rows

- **WHEN** `avg(orders.amount)` is added to any spine query above, `sum(returns.amount)` is removed from the per-group query naming `population: customers`, and `sum(returns.amount)` is added to a per-group query over Mar–Jun selecting only `sum(orders.amount)`
- **THEN** no row is removed and no existing value changes, the named-population query keeps its rows, and the Mar–Jun query grows from no rows to regions N and S × Mar–Jun, its `sum(orders.amount)` NULL throughout

#### Scenario: A spine stage keeps every bucket

- **WHEN** a query list's stage `monthly` groups by the spine month with `date_range: ["2025-01-01", "2025-03-31"]` and selects `sum(orders.amount)` named `o`, once without `population` and once with `population: time_spine`, and the main query over `monthly` selects `sum(o)` and `count(*)`
- **THEN** both variants read 220 and 3: the stage has one row per month Jan–Mar, March included

#### Scenario: A per-group spine stage

- **WHEN** the stage `monthly` also groups by `customers.region`, and the main query over it groups by `region` and selects `sum(o)` and `count(*)`
- **THEN** the rows are N (170, 3) and S (50, 3)

#### Scenario: A spine stage feeding a spine query

- **WHEN** the main query over the stage `monthly` groups by months Jan–Jun and selects `sum(monthly.o)`
- **THEN** the stage's axis is its month column and the rows are Jan 150, Feb 70, then NULL for Mar–Jun

#### Scenario: A filter on a finer dataset keeps P
- **WHEN** the per-group query omits `population` and adds the filter `orders.amount > 60`
- **THEN** the rows are N Jan (100, NULL), N Feb (70, 20) and N Mar (NULL, NULL) — the returns restricted by association to customers with such an order — and the population is reported `time_spine × customers`

#### Scenario: An orphan beside the spine is not yet a row
- **WHEN** the per-group query omits `population` and an order references no customer
- **THEN** a NULL-region row appears for each month, carrying that order's amount in its month, and the population is reported `time_spine × customers`

#### Scenario: Tuples come from rows inside the frame
- **WHEN** the per-group query uses `date_range: ["2025-02-01", "2025-03-31"]` and selects only `sum(orders.amount)`, once without `population` and once with `population: customers`
- **THEN** the first returns N Feb 70 and N Mar NULL — S's only order lies before the frame — and the second returns regions N, S and E × Feb–Mar

#### Scenario: A windowed measure supplies the groups its window reaches
- **WHEN** the per-group query over Feb–Mar selects only `sum(orders.amount, window='2m')`
- **THEN** the rows are N Feb 170, N Mar 70, S Feb 50 and S Mar NULL: S's January order lands in February's window

#### Scenario: A dimension-only spine query over an axis-bearing anchor
- **WHEN** a spine query over Feb–Mar groups by `orders.id` with no measures, once without `population` and once with `population: orders`
- **THEN** the first returns order 3 in February and March only, and the second returns orders 1, 2 and 3 in both months

#### Scenario: A pinned inferred spine stage keeps inferred rows
- **WHEN** the per-group spine stage is saved and loaded, carrying `population: customers` with `population_inferred: true`, and a legacy saved stage carries `population: customers` without the marker
- **THEN** the first returns the inferred per-group rows (N and S) and the second the 9-row grid

#### Scenario: A second-order measure supplies every constituent's tuples
- **WHEN** the per-group query over Feb–Mar omits `population` and selects only, in turn, `sum(coalesce(sum(orders.amount), 0) + coalesce(sum(returns.amount), 0))`, the same with its two operands swapped, and the operand `coalesce(sum(orders.amount), 0) + coalesce(sum(returns.amount), 0)`
- **THEN** all three return N Feb 90, N Mar 0, S Feb 0 and S Mar 10 and report `row_sources` `["orders", "returns"]` — region S, which only a return reaches inside the frame, present whichever constituent is written first

#### Scenario: A window or shift inside a second-order measure supplies its operand's tuples
- **WHEN** the per-group query over Mar–Jun omits `population` and selects only, in turn, `time_shift(sum(orders.amount), -1)`, `sum(time_shift(sum(orders.amount), -1))`, `sum(orders.amount, window='60d')` and `sum(sum(orders.amount, window='60d'))`
- **THEN** all four return N Mar 70 and N Apr, May and Jun NULL, on SQLite and DuckDB — region N, whose February order the shift and the window bring into March, a row in each form, and each second-order form the rows of its operand as a metric

#### Scenario: A spine month beside its axis column at the same grain
- **WHEN** a query groups by `customers.region`, `tickets.priority`, a month time dimension on `time_spine.timestamp` and a month time dimension on `orders.ordered_at`
- **THEN** a row whose spine month differs from its order month reads `sum(orders.amount)` as NULL, never the order month's total; a degenerate re-aggregation reads its aggregation over its one operand cell with every inner aggregate at its empty value where that folds to a constant — `max(coalesce(sum(orders.amount), 0))` 0, `count(coalesce(sum(orders.amount), 0))` 1 — and its own empty value otherwise: with a `FILTER`, or over an aggregation a dataset declares

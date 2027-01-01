## MODIFIED Requirements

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

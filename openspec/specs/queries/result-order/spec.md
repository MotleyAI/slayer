# queries/result-order Specification

## Purpose
Defines the order of result rows when a query declares no `order`, so the same query returns its rows
in the same order on every run and every supported database.

## Requirements

### Requirement: A query without an order is ordered by its dimensions
When the outermost query of a request — a single query, the final query of a query list, or a saved
query run by name (refined or not) — declares no `order` (absent or empty), keeps
`distinct_dimension_values` true, and projects at least one dimension or time dimension, its result
SHALL be ordered exactly as if its `order` listed each projected dimension and time-dimension column,
ascending, in result-column order: same rows, same row order, and NULLs placed as an explicit
ascending order places them (last on every database except SQL Server, which keeps its native
order). The order SHALL apply before `limit` and `offset`. A
query that declares a non-empty `order` SHALL be ordered by it alone, with no columns appended. A query with a
dataset dimension (`queries/dataset-dimensions`) SHALL count as projecting a dimension, and its default order
SHALL list, after the projected columns, each dataset dimension's row-identity fields in dimension order,
ascending with the same NULL placement, so rows alike in every shown column keep one order on every run.

#### Scenario: Monthly revenue by store comes back sorted
- **WHEN** `{"population": "orders", "metrics": ["sum(order_total)"], "dimensions": ["stores.name", "date_trunc('month', ordered_at)"]}`
  runs
- **THEN** rows are sorted by store name, then by month, both ascending

#### Scenario: Identical to the explicit spelling
- **WHEN** a query with dimensions `status` and `date_trunc('month', created_at)` and no `order` runs, and the same
  query with `order: [{"field": "status", "direction": "asc"}, {"field": "date_trunc('month', created_at)", "direction": "asc"}]`
  runs
- **THEN** both return the same rows in the same order, and a row whose `status` is NULL comes after
  every non-NULL status

#### Scenario: The default order picks the first page
- **WHEN** a query with dimension `status`, no `order`, `limit: 2` and `offset: 1` runs over statuses
  `a`, `b`, `c`, `d`
- **THEN** it returns `b` and `c`

#### Scenario: An explicit order wins
- **WHEN** a query with dimensions `status` and `region` declares `order: [{"field": "count(*)", "direction": "desc"}]`
- **THEN** rows are ordered by the count descending only

#### Scenario: Only the outermost query is ordered
- **WHEN** a query list's first stage groups by `customer_id` with no `order` and the final stage
  groups that stage by `region`
- **THEN** only the final result is ordered (by `region`); the first stage's rows are not sorted

#### Scenario: Raw rows and measure-only queries are not ordered
- **WHEN** a query sets `distinct_dimension_values: false`, or projects measures and no dimension
- **THEN** no default order is applied

#### Scenario: Computed and joined dimensions sort by their projected values
- **WHEN** a query projects a computed dimension and a joined dimension (`customers.name`) and
  declares no `order`
- **THEN** rows sort by the projected values of those two columns, in that order

#### Scenario: Rows alike in every shown column page deterministically
- **WHEN** on the twins fixture of `queries/dataset-dimensions` a query over `orders` with dimensions `orders.customers.*` and `orders.customers.name`, the metric `sum(orders.amount)` and no `order` runs with `limit: 1`, and again with `limit: 1, offset: 1`
- **THEN** the first returns customer 1's row `(Ann, 30)` and the second customer 2's row `(Ann, 5)`, on every run

#### Scenario: A composite row identity orders by each of its fields
- **WHEN** a query over `lineitem` has the dimension `lineitem.partsupp.*` alone, a metric and no `order`
- **THEN** its rows come in the order of the same query with dimensions `lineitem.partsupp.part_key` and `lineitem.partsupp.supp_key`

#### Scenario: A stage-grain identity holding NULL sorts as an ascending order sorts it
- **WHEN** a final stage has the dimension `s1.*` over a stage `s1` grouped by a field holding a NULL, and no `order`
- **THEN** its rows come in the order of the same stage with that field as its dimension

#### Scenario: An explicit order appends no row identity
- **WHEN** a query with the dimension `orders.customers.*` declares `order: [{"field": "sum(orders.amount)", "direction": "desc"}]`
- **THEN** the rendered statement orders by that sum alone

### Requirement: A value named more than once in an order sorts by its first entry
When a query's order — written, or the default order of its dimensions — names one sorted value more than once,
by one name twice or by a field and its alias, the result SHALL be ordered exactly as the order with only that
value's first entry (its direction and NULL placement) orders it; every later entry for the value SHALL change
nothing, and the query SHALL answer on every Tier-1 database. Two entries over one field that sort by different
values — a grouped field the query does not project, ascending (by its minimum) and descending (by its maximum) —
SHALL each order the rows as they do alone.

#### Scenario: A dimension selected bare and aliased answers everywhere
- **WHEN** upstream's wide-table case `a09_aliases` (`customers.region` bare and as `area`, and two metrics each bare
  and aliased, with no order) runs on the `retail` data and `retail_model`, under the default conformance and under
  `conformance="ossie"`
- **THEN** it returns its expected rows, sorted by region, on every Tier-1 database, SQL Server included

#### Scenario: An order naming a field and its alias
- **WHEN** a query with dimensions `customers.region` and `{"field": "customers.region", "alias": "area"}` declares
  `order: [{"field": "customers.region"}, {"field": "area", "direction": "desc"}]`
- **THEN** rows are sorted by region ascending, on every Tier-1 database

#### Scenario: One field ascending then descending
- **WHEN** a query with dimension `customers.region` declares
  `order: [{"field": "customers.region"}, {"field": "customers.region", "direction": "desc"}]`
- **THEN** rows are sorted by region ascending, on every Tier-1 database

#### Scenario: Two aliases of one metric
- **WHEN** a query projects `count(customers.*)` as `n` and as `m` and declares `order: [{"field": "n"}, {"field": "m"}]`
- **THEN** rows are sorted by the count ascending, on every Tier-1 database

#### Scenario: A repeat after a distinct key
- **WHEN** a query with dimensions `customers.region` and `area` (its alias) and metric `n` declares
  `order: [{"field": "customers.region"}, {"field": "n", "direction": "desc"}, {"field": "area", "direction": "desc"}]`
- **THEN** rows are sorted by region ascending, then by `n` descending

#### Scenario: An unprojected field ascending and descending keeps both sorts
- **WHEN** a query grouped by `customers.region` declares
  `order: [{"field": "customers.customer_id"}, {"field": "customers.customer_id", "direction": "desc"}]`
- **THEN** rows are sorted by each region's least customer id ascending (`EAST`, `WEST`, `NORTH`), then by its
  greatest customer id descending

#### Scenario: The SQL form orders by a column and its alias
- **WHEN** `SELECT customers.region, customers.region AS area FROM retail_model.customers GROUP BY customers.region
  ORDER BY customers.region, area` runs
- **THEN** it returns every region once, ascending, on every Tier-1 database

### Requirement: Presto pages without an OFFSET clause
A Presto server refuses `OFFSET` unless its operator enables it. On Presto, a query with an `offset` SHALL return the rows, in the order, it returns on Trino, and no statement SLayer renders for Presto SHALL hold an `OFFSET` clause. Athena SHALL render `offset` as Presto does.

#### Scenario: A page past the first on Presto
- **WHEN** a query with dimension `status`, no `order`, `limit: 2` and `offset: 1` runs on Presto over statuses `a`, `b`, `c`, `d`
- **THEN** it returns `b` and `c`

#### Scenario: An offset with an explicit order on Presto
- **WHEN** a query on Presto orders by `count(*)` descending, ties broken by `status`, with `limit: 1` and `offset: 2`
- **THEN** it returns the third row of the full ordered result

#### Scenario: No OFFSET reaches Presto
- **WHEN** queries with an `offset`, with and without a `limit`, in a single query and in the final stage of a multistage query, are rendered for Presto
- **THEN** no rendered statement holds an `OFFSET` clause

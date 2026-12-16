## ADDED Requirements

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
  `conformance="ossie-l3"`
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

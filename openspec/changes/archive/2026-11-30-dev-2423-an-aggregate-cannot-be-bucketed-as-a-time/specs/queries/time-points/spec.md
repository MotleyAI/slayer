## RENAMED Requirements

- FROM: `### Requirement: A granularity call is a row-level expression in every position`
- TO: `### Requirement: A granularity call is an expression in every position`

## MODIFIED Requirements

### Requirement: A granularity call is an expression in every position

A bucket `date_trunc(unit, expr)` — `unit` a granularity per `queries/date-functions` › date_trunc is the granularity call, and `expr` any expression typed DATE or TIMESTAMP (a bare or dotted column reference being the one-leaf case) — SHALL denote `expr` truncated to that granularity, with the same per-dialect bucketing as a time dimension. The bucket SHALL take its operand's phase, like every other scalar function: a row value over a row-level `expr`, an attached value over one reading explicitly grained aggregates, a measure value over an aggregate. It SHALL be legal wherever its operand is legal and wherever a date-part extraction of that operand (`year(expr)`) is: filters, aggregation sources and parameters, measures, order keys, computed-dimension sub-expressions and arithmetic. A whole `dimensions` or `time_dimensions` entry of that shape SHALL keep its time-dimension rewrite, and an order key of that shape SHALL keep its projected-time-dimension rule (`queries/time-dimensions` › Functional granularity order key). A comparison between `date_trunc(unit, expr)` and a time point SHALL return exactly the rows (or, for a measure-valued `expr`, the cells) of the equivalent bound on `expr`. A `date_trunc` call of any other shape (no or extra arguments, a non-literal unit, `*`, keyword arguments) SHALL fail with the typed error naming the required `date_trunc(unit, expr)` shape and the valid granularities; an argument that does not type DATE or TIMESTAMP SHALL fail with the date-operand type error naming the operand. What `expr` reads SHALL never make a well-shaped call a shape error.

#### Scenario: Granularity call in a filter

- **WHEN** a filter is `date_trunc('month', created_at) >= '2024-03-15'`
- **THEN** it matches exactly the rows with `created_at >= 2024-04-01`, by executed values on SQLite and DuckDB

#### Scenario: Granularity calls compared with each other

- **WHEN** a filter is `date_trunc('month', shipped_at) = date_trunc('month', ordered_at)`
- **THEN** it matches the rows shipped in the month they were ordered

#### Scenario: Granularity call inside a measure and a computed dimension

- **WHEN** a query has the measure `count_distinct(date_trunc('month', created_at))` and the computed dimension `{"field": "date_trunc('year', created_at)", "alias": "y"}`
- **THEN** the measure counts distinct months and the dimension groups by year bucket, by executed values on SQLite and DuckDB

#### Scenario: Granularity call over an expression

- **WHEN** a filter is `date_trunc('month', coalesce(shipped_at, created_at)) >= '2024-03-15'` and a computed dimension is `{"field": "date_trunc('year', CAST(created_txt AS DATE))", "alias": "y"}`
- **THEN** the filter matches exactly the rows whose coalesced timestamp is at or after 2024-04-01 and the dimension groups by the year of the cast value, by executed values on SQLite and DuckDB

#### Scenario: Wrong-shape granularity call in a filter

- **WHEN** a filter contains `date_trunc('month')`, `date_trunc('month', a, b)`, `date_trunc(unit_col, created_at)` or `date_trunc('month', *)`
- **THEN** the query fails with the typed error naming the `date_trunc(unit, expr)` shape and the valid granularities

#### Scenario: Non-temporal granularity argument

- **WHEN** a filter contains `date_trunc('month', upper(x)) >= '2024-01-01'`
- **THEN** the query fails with the date-operand type error naming `upper(x)`

#### Scenario: Granularity call against an instant

- **WHEN** filters are `date_trunc('month', created_at) = '2025-03-15 10:00:00'` and `date_trunc('month', created_at) = '2025-03-01 00:00:00'`
- **THEN** the first matches no rows and the second matches the March rows

#### Scenario: Bucket of an aggregate as a measure, a measure filter and an order key

- **WHEN** a query on `orders` has `dimensions=["orders.region"]` and, in separate queries, the measure `date_trunc('month', max(orders.ordered_at))`, the measure `sum(orders.amount)` with the filter `date_trunc('month', max(orders.ordered_at)) >= '2024-03-01'`, and the order key `date_trunc('month', max(orders.ordered_at))` descending
- **THEN** the measure is each region's latest order month (North February, South and the NULL region March), the filter keeps exactly the South and NULL-region cells, and the order key sorts those before North, by executed values on SQLite and DuckDB

#### Scenario: Bucket of a grained aggregate inside an aggregation source

- **WHEN** a query on `orders` has the measure `count_distinct(date_trunc('month', min(orders.ordered_at, partition_by=orders.customer_id)))`
- **THEN** it counts the distinct cohort months, by hand-computed executed values

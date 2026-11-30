## MODIFIED Requirements

### Requirement: date_trunc is the granularity call

`date_trunc(unit, x)` SHALL be the only Mode-B spelling of a time bucket, with the same bucket, type and behaviour in every position its operand `x` is legal in — `x` row-level, an explicitly grained aggregate's attached value, or an aggregate: a value in filters, aggregation sources, measures, order keys, computed dimensions and arithmetic, taking `x`'s phase, and a time dimension in a `dimensions` / `time_dimensions` entry or in an `order` key matching a projected time dimension (`queries/time-dimensions` › Functional granularity order key). `unit` SHALL be a string literal, matched case-insensitively, naming a built-in granularity (`second`, `minute`, `hour`, `day`, `week`, `week_sunday`, `month`, `quarter`, `year`) or a custom granularity defined on the query's datasource (`queries/custom-granularities`); anything else SHALL be rejected with the unknown-granularity error listing the built-in and the datasource's granularities. A unit SHALL never be resolved as a function or aggregation name, so a model aggregation named like a custom granularity never changes what `date_trunc` means. `date_trunc` SHALL be reserved like the other date function names.

#### Scenario: Row value

- **WHEN** a filter is `date_trunc('month', created_at) = '2025-03'`
- **THEN** it keeps exactly the rows whose `created_at` falls in March 2025

#### Scenario: Time dimension

- **WHEN** a query's `dimensions` entry is `"date_trunc('month', created_at)"`
- **THEN** it is the month time dimension on `created_at`, with result key `orders.created_at`

#### Scenario: Unknown unit

- **WHEN** a dimension is `date_trunc('fortnight', created_at)`
- **THEN** the query fails with the unknown-granularity error

#### Scenario: Sunday weeks and custom units

- **WHEN** a datasource defines `fiscal_year` and a query has dimensions `date_trunc('week_sunday', created_at)` and `date_trunc('FISCAL_YEAR', order_date)`
- **THEN** they are the `week_sunday` and `fiscal_year` time dimensions

#### Scenario: Unit never captured by an aggregation

- **WHEN** a datasource defines the granularity `fiscal_year`, the model also defines a custom aggregation `fiscal_year`, and a query has dimension `date_trunc('fiscal_year', order_date)` and measure `fiscal_year(amount)`
- **THEN** the dimension buckets by the fiscal year and the measure is the model's aggregation

#### Scenario: Same bucket over an aggregate as over a row value

- **WHEN** a query on `orders` grouped by `orders.region` has the measure `date_trunc('month', max(orders.ordered_at))`, and another has the time dimension `min(orders.ordered_at, partition_by=orders.customer_id)` at `month`
- **THEN** the measure is each region's latest order month and the time dimension each customer's first order month, bucketed exactly as `date_trunc('month', orders.ordered_at)` buckets a row, by executed values on SQLite and DuckDB

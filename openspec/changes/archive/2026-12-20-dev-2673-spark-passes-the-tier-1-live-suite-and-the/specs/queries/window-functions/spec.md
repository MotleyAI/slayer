## ADDED Requirements

### Requirement: Spark runs the required windows and the windowed median and percentile

On Spark every window function "Every database runs the required windows or refuses with a typed error" requires of a Tier-1 database SHALL return the value this capability defines, on Spark 3.5 and on Spark 4. `MEDIAN` and `PERCENTILE_CONT` under `OVER` SHALL return that value. `COUNT(DISTINCT x)` under `OVER` SHALL fail with a typed error naming the function and Spark, before any SQL is run. Databricks SHALL render the same SQL and the same refusal.

#### Scenario: The matrix on Spark
- **WHEN** the scenarios "Each ranking function", "Each offset function", "Window aggregations" and "The three listed frames" run on a live Spark 3.5 server and a live Spark 4 server
- **THEN** each returns the values those scenarios give

#### Scenario: A windowed median
- **WHEN** on Spark a raw-row query lists `orders.id` and `MEDIAN(orders.amount) OVER ()`
- **THEN** every order carries `40`

#### Scenario: A windowed distinct count is refused
- **WHEN** on Spark a raw-row query lists `COUNT(DISTINCT orders.region) OVER ()`
- **THEN** it fails with a typed error naming the function and Spark, before any SQL is run

## MODIFIED Requirements

### Requirement: DISTINCT and percentile aggregates import with their meaning
Every importer reading aggregate SQL (Cube measures, dbt measure expressions, Ossie dialect entries) SHALL import
`SUM(DISTINCT x)` as `sum_distinct(x)`, `AVG(DISTINCT x)` as `avg_distinct(x)`, `MIN(DISTINCT x)` and
`MAX(DISTINCT x)` as `min(x)` and `max(x)`, `PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY x)` as
`percentile_disc(x, p=p)`, and `APPROX_PERCENTILE(x, p)` as `percentile_approx(x, p=p)`, each with an optional
`FILTER (WHERE …)`. It SHALL import `ARRAY_AGG(x)`, `ARRAY_AGG(DISTINCT x)` and either with an `ORDER BY` of keys, each
with an optional direction and `NULLS` placement, as the SQL aggregate `ARRAY_AGG` of the same form
(`aggregations/array-agg`), with an optional `FILTER (WHERE …)`, never as `collect`. On a datasource whose database's own
`ARRAY_AGG` drops NULL inputs (Snowflake), a source `ARRAY_AGG(DISTINCT x)` that is unordered or ordered ascending by
`x` SHALL import as `collect(x)`, and every other `ARRAY_AGG` form SHALL be dropped with a report naming that
difference. An imported `ORDER BY` key without a `NULLS` clause SHALL carry the source database's own NULL placement
explicitly. An approximate percentile whose arguments are not one value and one fraction literal in [0, 1] — an
accuracy or weight argument, or a bucket count such as BigQuery's `APPROX_QUANTILES(x, n)` — SHALL be dropped with a
report, as SHALL a DISTINCT over several operands, a DISTINCT in any other aggregate, a percentile fraction that is
not a numeric literal in [0, 1], an `ARRAY_AGG` over several operands or with any other modifier (`IGNORE NULLS`, a
`LIMIT`, a DISTINCT ordered by a key other than its argument), and an `ARRAY_AGG` on a datasource where it fails at
plan time (`aggregations/array-agg` › ARRAY_AGG runs where the database can hold its value).

#### Scenario: Cube DISTINCT sum
- **WHEN** a Cube calculated measure is `SUM(DISTINCT {CUBE}.qty)`
- **THEN** it imports as `sum_distinct(qty)` and returns the same value as the source

#### Scenario: Discrete percentile
- **WHEN** a Cube calculated measure is `PERCENTILE_DISC(0.9) WITHIN GROUP (ORDER BY {CUBE}.amount)`
- **THEN** it imports as `percentile_disc(amount, p=0.9)`

#### Scenario: Approximate percentile on Trino and Snowflake
- **WHEN** a measure's SQL on a Trino and on a Snowflake datasource is `APPROX_PERCENTILE(amount, 0.5)`
- **THEN** each imports as `percentile_approx(amount, p=0.5)`

#### Scenario: Bucketed approximate quantiles are dropped
- **WHEN** a measure's SQL on a BigQuery datasource is `APPROX_QUANTILES(amount, 100)[OFFSET(50)]`
- **THEN** the measure is dropped with a report naming it

#### Scenario: Unsupported DISTINCT stays dropped
- **WHEN** a measure's SQL is `STDDEV(DISTINCT amount)` or `COUNT(DISTINCT a, b)`
- **THEN** the measure is dropped with a report naming it and the construct

#### Scenario: ARRAY_AGG imports as itself
- **WHEN** Cube calculated measures on a DuckDB datasource are `ARRAY_AGG({CUBE}.status)`, `ARRAY_AGG(DISTINCT {CUBE}.status)` and `ARRAY_AGG({CUBE}.status ORDER BY {CUBE}.placed DESC)`
- **THEN** each imports as the same `ARRAY_AGG` form over `status`, and returns the source's value, NULL elements included

#### Scenario: Snowflake's NULL-dropping ARRAY_AGG keeps its meaning
- **WHEN** Cube calculated measures on a Snowflake datasource are `ARRAY_AGG(DISTINCT {CUBE}.status)` and `ARRAY_AGG({CUBE}.status)`
- **THEN** the first imports as `collect(status)` and the second is dropped with a report naming Snowflake's dropping of NULL inputs

#### Scenario: Imported ORDER BY keeps the source's NULL placement
- **WHEN** a Cube calculated measure on a DuckDB datasource is `ARRAY_AGG({CUBE}.status ORDER BY {CUBE}.status DESC)`
- **THEN** it imports with `NULLS LAST` on that key, and returns the source's value, with its NULL element last

#### Scenario: Unsupported ARRAY_AGG is dropped
- **WHEN** a measure's SQL is `ARRAY_AGG(status IGNORE NULLS)`, or `ARRAY_AGG(DISTINCT status)` on a ClickHouse datasource
- **THEN** the measure is dropped with a report naming it and the construct

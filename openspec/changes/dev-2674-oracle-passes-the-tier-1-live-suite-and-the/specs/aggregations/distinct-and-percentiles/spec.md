## MODIFIED Requirements

### Requirement: Percentiles are exact on every Tier-1 database
`percentile`, `median` and `percentile_disc` SHALL return the exact value their definition gives on every Tier-1
database on groups of any size, and NULL over no rows or all-NULL rows; where a database has no exact translation of
one for an input type, the aggregation SHALL be refused with a typed error naming the aggregation and the database,
never answered approximately.

#### Scenario: Large group on ClickHouse
- **WHEN** `percentile(x, 0.9)` and `median(x)` run on ClickHouse over a group of 10 000 rows
- **THEN** each equals the interpolated value Postgres returns over the same rows

#### Scenario: Empty and all-NULL groups on ClickHouse
- **WHEN** `percentile(x, 0.5)`, `median(x)` and `percentile_disc(x, 0.5)` run on ClickHouse over no rows, and over a group whose `x` values are all NULL, for a nullable and a non-nullable numeric `x` and for a date `x`
- **THEN** each value is NULL

#### Scenario: Every database agrees on the discrete percentile
- **WHEN** `percentile_disc(x, p)` runs on each Tier-1 database grouped and ungrouped, with NULL values, duplicates, `p` of 0 and 1, two percentiles in one query and a `FILTER`
- **THEN** every database returns the same values

#### Scenario: Text and date on every database
- **WHEN** `percentile_disc` runs over a text and a date column on each Tier-1 database
- **THEN** every database returns the same observed values

## ADDED Requirements

### Requirement: Median and percentile on BigQuery are exact
On a `bigquery` datasource, `median` and `percentile(p=...)` SHALL run with and without dimensions. Each SHALL
return the interpolated `PERCENTILE_CONT` value of the group's non-NULL values, equal to BigQuery's own analytic
`PERCENTILE_CONT` over the same rows up to floating-point rounding, including NaN and ±infinity. A group without
non-NULL values SHALL yield NULL. The groups SHALL be exactly the query's `GROUP BY` groups, whatever the type of the
grouping keys.

#### Scenario: Scalar and grouped results are the interpolated percentiles
- **WHEN** `median(n)` and `percentile(n, p=0.9)` run on BigQuery over a NUMERIC, a BIGNUMERIC and an INT64 column,
  where team `a` holds 1.5, 2.25, 1.5 (1, 2, 1 for the INT64 column) and team `b` holds only NULLs, without dimensions
  and grouped by `team`
- **THEN** the query succeeds, and team `a` and the ungrouped row give median 1.5 and percentile 2.1 (1.0 and 1.8 for
  the INT64 column), while team `b` gives NULL for both

#### Scenario: A FLOAT64 dimension groups as GROUP BY does
- **WHEN** `median(x)` runs on BigQuery grouped by a FLOAT64 dimension whose keys are 0.5, 0.5, 1.5, 0.0, -0.0 and
  NULL
- **THEN** the query succeeds with one row per key 0.5, 1.5, zero and NULL; the 0.0 and -0.0 rows form one group, and
  each value is that group's interpolated median

#### Scenario: Results equal BigQuery's own PERCENTILE_CONT
- **WHEN** `median(x)` and `percentile(x, p=p)` for p in 0, 0.25, 0.9 and 1 run on BigQuery grouped by a STRING
  dimension, over groups holding ordinary values, NULLs, NaN, +infinity and -infinity
- **THEN** each value equals `PERCENTILE_CONT(x, p) OVER (PARTITION BY <dimension>)` computed directly by BigQuery
  over the same rows, up to floating-point rounding, and NaN where it gives NaN

#### Scenario: Trailing-window and cross-model medians run on BigQuery
- **WHEN** `median(x, window='90d')` over a monthly time dimension, and a cross-model `median` read through a join,
  are rendered for BigQuery
- **THEN** each statement is valid BigQuery SQL with no `WITHIN GROUP`, and the trailing-window median run on
  BigQuery returns each month's median over the rows in its trailing interval

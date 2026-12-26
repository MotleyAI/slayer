## ADDED Requirements

### Requirement: Percentiles are exact on BigQuery
On a BigQuery datasource, `median`, `percentile(x, p=…)` and `percentile_disc(x, p=…)` SHALL run with and without
dimensions. `median` and `percentile` SHALL equal BigQuery's own `PERCENTILE_CONT` over the group's rows up to
floating-point rounding, NaN and ±infinity included; `percentile_disc` SHALL equal BigQuery's own `PERCENTILE_DISC`.
A group without non-NULL values SHALL yield NULL. The groups SHALL be exactly the query's `GROUP BY` groups, whatever
the type of the grouping keys. A custom aggregation whose SQL formula (Mode A) is `PERCENTILE_CONT(p)` or
`PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY x)`, with `ASC` or `DESC`, SHALL be typed as on Postgres and return that
ordered-set value, a descending order reading the values largest first; such a formula under `OVER` SHALL be refused
with a typed window-function error. A group whose values exceed BigQuery's resources SHALL fail the query, never
answer approximately.

#### Scenario: Scalar and grouped results are the interpolated percentiles
- **WHEN** `median(n)` and `percentile(n, p=0.9)` run on BigQuery over a NUMERIC, a BIGNUMERIC and an INT64 column,
  where team `a` holds 1.5, 2.25, 1.5 (1, 2, 1 for the INT64 column) and team `b` holds only NULLs, without dimensions
  and grouped by `team`
- **THEN** the query succeeds, and team `a` and the ungrouped row give median 1.5 and percentile 2.1 (1.0 and 1.8 for
  the INT64 column), while team `b` gives NULL for both

#### Scenario: A FLOAT64 dimension groups as GROUP BY does
- **WHEN** `median(x)`, `percentile(x, p=0.9)` and `percentile_disc(x, p=0.5)` run on BigQuery grouped by a FLOAT64
  dimension whose keys are 0.5, 0.5, 1.5, 0.0, -0.0 and NULL
- **THEN** the query succeeds with one row per key 0.5, 1.5, zero and NULL; the 0.0 and -0.0 rows form one group, and
  each value is that group's percentile

#### Scenario: Results equal BigQuery's own percentiles
- **WHEN** `median(x)`, `percentile(x, p=p)` and `percentile_disc(x, p=p)` for p in 0, 0.25, 0.9 and 1 run on BigQuery
  grouped by a STRING dimension, over groups holding ordinary values, NULLs, NaN, +infinity and -infinity
- **THEN** each value equals `PERCENTILE_CONT(x, p)`, respectively `PERCENTILE_DISC(x, p)`,
  `OVER (PARTITION BY <dimension>)` computed directly by BigQuery over the same rows, up to floating-point rounding,
  and NaN where it gives NaN

#### Scenario: Trailing-window and cross-model medians run on BigQuery
- **WHEN** `median(x, window='90d')` over a monthly time dimension, and a cross-model `median` read through a join,
  are rendered for BigQuery
- **THEN** each statement is valid BigQuery SQL with no `WITHIN GROUP`, and the trailing-window median run on
  BigQuery returns each month's median over the rows in its trailing interval

#### Scenario: Author-written ordered-set formulas run on BigQuery
- **WHEN** custom aggregations with the formulas `PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY {value})`,
  `PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY {value} DESC)`, `PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY {value}
  DESC)` and `PERCENTILE_DISC(0) WITHIN GROUP (ORDER BY {value} DESC)` run on BigQuery, ungrouped and grouped by a
  FLOAT64 dimension
- **THEN** each query succeeds; the descending `PERCENTILE_CONT` equals `percentile(x, p=0.75)` and BigQuery's own
  `PERCENTILE_CONT(x, 0.75)` up to floating-point rounding, the descending `PERCENTILE_DISC(0.25)` is the non-NULL value
  ranked ⌈0.25·n⌉ from the largest, and the descending `PERCENTILE_DISC(0)` is the largest value

#### Scenario: Author ordered-set formulas are typed
- **WHEN** the result type of a custom aggregation formula `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY {value})` or
  `PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY {value})`, ascending or descending, is derived for BigQuery over an
  integer, a decimal, a boolean, a text and a date value
- **THEN** it is the type the same formula derives on Postgres — a float for `PERCENTILE_CONT`, the value's type for
  `PERCENTILE_DISC` — and no derivation fails with an untyped error

#### Scenario: An ordered-set formula under OVER is refused
- **WHEN** a custom aggregation with the formula `PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY {value}) OVER ()` is
  queried on BigQuery
- **THEN** the query is refused with a typed window-function error, and no SQL is sent

#### Scenario: Filtered percentiles keep their groups
- **WHEN** `median(x)` and `percentile_disc(x, p=0.5)` run on BigQuery with a `FILTER (WHERE …)` that matches some
  rows of one group and no row of another, and a query filters on the median measure
- **THEN** the first group's values are its matching rows' percentiles, the second group's are NULL, and the measure
  filter keeps exactly the groups whose median satisfies it

#### Scenario: No window form is emitted
- **WHEN** any BigQuery statement holding `median`, `percentile`, `percentile_disc` or an author ordered-set formula is
  rendered
- **THEN** it contains no `WITHIN GROUP`, and no `PARTITION BY` computing one of those aggregates

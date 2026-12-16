## MODIFIED Requirements

### Requirement: Ordered-set and DISTINCT spellings
In Mode B, `WITHIN GROUP (ORDER BY x)` (with an optional `ASC`) SHALL follow only `PERCENTILE_CONT(p)` and
`PERCENTILE_DISC(p)`; any other function before it, a `DESC`, or a fraction that is not exactly one argument SHALL be
rejected with an error naming the two accepted forms. A leading `DISTINCT` SHALL be accepted only in `count`, `sum`,
`avg`, `min`, `max` and `array_agg` over one operand other than `*`; any other `DISTINCT` SHALL be rejected with an
error listing the accepted forms. An `ORDER BY` inside a call's parentheses SHALL be accepted only in `array_agg`
(`aggregations/array-agg` › ARRAY_AGG orders as written). A DISTINCT or ordered-set aggregate written with `OVER (…)` SHALL be rejected with a
typed error, except `COUNT(DISTINCT …)`, `MIN` / `MAX(DISTINCT …)` (which are `MIN` / `MAX`) and
`PERCENTILE_CONT`, which run under `OVER` where the database windows them (`queries/window-functions`).

#### Scenario: Unsupported ordered-set function
- **WHEN** a measure is `MODE() WITHIN GROUP (ORDER BY status)` or `PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY amount DESC)`
- **THEN** each is rejected naming `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x)` and `PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY x)`

#### Scenario: Unsupported DISTINCT
- **WHEN** a measure is `stddev(DISTINCT amount)`, `sum(DISTINCT *)` or `sum(DISTINCT a, b)`
- **THEN** each is rejected with the error listing the accepted DISTINCT forms

#### Scenario: DISTINCT inside a window
- **WHEN** a measure is `SUM(DISTINCT amount) OVER (PARTITION BY region)` or `ARRAY_AGG(DISTINCT status) OVER (PARTITION BY region)`
- **THEN** each is rejected with a typed error

## MODIFIED Requirements

### Requirement: Syntax boundaries are preserved
Mode-A raw-SQL surfaces SHALL continue to treat `SUM(x)` as raw SQL. In Mode B, a leading `DISTINCT` inside a call
(`distinct` and the callee matched case-insensitively, over one operand `<expr>` that is any aggregation source other
than `*`) SHALL be an exact equivalent — same result key, SQL and values — of:
`count(distinct <expr>[, <arguments>])` of `count_distinct(<expr>[, <arguments>])`,
`sum(distinct <expr>[, <arguments>])` of `sum_distinct(<expr>[, <arguments>])`,
`avg(distinct <expr>[, <arguments>])` of `avg_distinct(<expr>[, <arguments>])`, and
`min(distinct <expr>[, <arguments>])` and `max(distinct <expr>[, <arguments>])` of `min(<expr>[, <arguments>])` and
`max(<expr>[, <arguments>])`. `array_agg(distinct <expr>)` SHALL be SQL's DISTINCT `ARRAY_AGG`
(`aggregations/array-agg`), never a spelling of `collect(<expr>)`. Every other SQL-style `DISTINCT`
inside a call — another aggregation, `distinct *`, or several distinct operands — SHALL be rejected with an error
listing the accepted DISTINCT forms. Text inside string literals SHALL never be read as `distinct`.

#### Scenario: Mode A unchanged
- **WHEN** a model column's `sql` contains `SUM(amount)`
- **THEN** it is passed through as raw SQL exactly as before

#### Scenario: count(distinct) equals count_distinct
- **WHEN** a measure is written `count(distinct user_id)` or `COUNT(DISTINCT user_id)`
- **THEN** its columns, rows and SQL equal those of `count_distinct(user_id)`

#### Scenario: count(distinct) with an expression and a partition
- **WHEN** a measure is written `count(distinct coalesce(user_id, 0), partition_by=region)`
- **THEN** it equals `count_distinct(coalesce(user_id, 0), partition_by=region)`

#### Scenario: sum, avg, min and max with DISTINCT
- **WHEN** measures are written `sum(distinct amount)`, `AVG(DISTINCT amount)`, `min(distinct amount)` and `MAX(DISTINCT amount, partition_by=region)`
- **THEN** they equal `sum_distinct(amount)`, `avg_distinct(amount)`, `min(amount)` and `max(amount, partition_by=region)`

#### Scenario: array_agg(distinct) is not collect
- **WHEN** a DuckDB query measures `array_agg(distinct status)` and `collect(status)` over statuses `paid`, `paid`, NULL and `open`
- **THEN** the first returns a list holding `'open'`, `'paid'` and one NULL, and the second `['open', 'paid']`

#### Scenario: DISTINCT keyword rejected
- **WHEN** a measure is written `stddev(distinct amount)`, `count(distinct *)` or `count(distinct a, b)`
- **THEN** each is rejected with the error listing the accepted DISTINCT forms

## ADDED Requirements

### Requirement: A trailing window over an aggregate reads its operand's cells
A windowed second-order aggregation — an aggregation whose source has no row-level leaf,
`first` / `last` included — SHALL read its operand dataset's cells as its home rows: per
output cell, the aggregation SHALL be evaluated over the operand cells whose window time
lies in `[bucket_end − window, bucket_end)`, `bucket_end` being the exclusive upper edge of
the output cell's bucket of the query's active time dimension and a cell's window time its
own value of that bucket — the bucket's start. The interval's lower edge SHALL follow the
calendar rules of › Calendar-unit frame bounds clamp at month-end on every dialect. An
interval with no operand cell SHALL yield the aggregation's empty value, as an empty
interval of rows does. The operand grain SHALL contain the active bucket
(`queries/partitioned-aggregates` › Re-aggregation consumes attached operands as
datasets).

#### Scenario: Cell window time is the bucket start
- **WHEN** on the dated fixture of `queries/partitioned-aggregates` › Re-aggregation
  consumes attached operands as datasets a query by `region` and month selects
  `sum(sum(amount, partition_by=[city, region, ordered_at]), window='90d')` beside
  `sum(amount, window='90d')`
- **THEN** North March reads 62 for the windowed re-aggregation — the January cells,
  bucketed at 2024-01-01, fall before the interval start 2024-01-02 — and 72 for the
  row-level window, whose 2024-01-10 row falls inside, by executed values on SQLite and
  DuckDB

#### Scenario: A one-month window over monthly cells is the cell's own bucket
- **WHEN** the same query selects `sum(sum(amount, partition_by=[city, region, ordered_at]), window='1m')`
- **THEN** every (region, month) row equals `sum(amount, partition_by=[region, ordered_at])`
  — February's interval ends at 2024-03-01 and starts at 2024-02-01 on every dialect

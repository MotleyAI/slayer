## MODIFIED Requirements

### Requirement: Re-aggregation null, empty, and keyless cases are pinned
A NULL grain-key value SHALL form its own cell (null-safe grouping and
attachment). An outer cell whose operand cells all carry NULL values SHALL
yield NULL for value aggregations and 0 for `count`. A population cell with no
operand rows at all is governed by the population rules (no fabricated rows); a
degenerate re-aggregation reads its operand's value there (`queries/semantics` › A
degenerate re-aggregation reads its operand's value in every cell). A
keyless inner aggregate (`partition_by=[]`) forms a single-cell dataset; its
re-aggregation is the degenerate identity and follows the degenerate-warning
rule.

#### Scenario: Null grain component is one cell
- **WHEN** the inner grain contains a nullable column and rows with NULL exist
- **THEN** the NULL value forms exactly one inner cell, aggregated and attached
  null-safely, on every supported engine

#### Scenario: All-null operand values
- **WHEN** every inner cell of an outer cell has a NULL value
- **THEN** `avg`/`sum` yield NULL and `count` yields 0 for that cell, by
  executed values

#### Scenario: Keyless inner aggregate
- **WHEN** a query selects `avg(sum(amount, partition_by=[]))`
- **THEN** it executes as the global total (identity re-aggregation) with the
  degenerate-re-aggregation warning and no error

#### Scenario: Keyless degenerate re-aggregation over no rows
- **WHEN** a query with no dimensions selects `max(coalesce(sum(amount, partition_by=[]), 0))`
  over a dataset with no rows, once naming it as `population` and once omitting `population`
- **THEN** each returns one row reading 0, the value `coalesce(sum(amount, partition_by=[]), 0)`
  reads as a metric, by executed values on SQLite and DuckDB

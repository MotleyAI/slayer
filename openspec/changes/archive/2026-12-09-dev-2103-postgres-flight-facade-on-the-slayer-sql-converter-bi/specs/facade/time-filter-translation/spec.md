## REMOVED Requirements

### Requirement: Only a source-SQL BETWEEN lifts to date_range
**Reason**: A wire protocol no longer builds a query of its own; a `BETWEEN` on a time column is read by SLayer SQL as
the predicate it is, and nothing is lifted into `date_range`.
**Migration**: None for clients: `WHERE ordered_at BETWEEN '2024-01-01' AND '2024-12-31'` returns the same rows. Code
that inspected the translated query's `date_range` reads the statement's filter instead.

### Requirement: Relational time comparators translate verbatim
**Reason**: It described the shape of the query the removed translator built. The comparisons' meaning is kept by
"Translated time bounds keep their SQL meaning".
**Migration**: None for clients.

## MODIFIED Requirements

### Requirement: One-sided time filters return correct results end-to-end

A statement run over a wire protocol with a one-sided time filter SHALL return exactly the rows satisfying the filter.

#### Scenario: Open-ended date filter returns the matching rows

- **WHEN** a table holds rows on both sides of `2024-01-01` and
  `SELECT date_trunc('month', ordered_at), SUM(amount) FROM orders WHERE ordered_at >= '2024-01-01' GROUP BY 1` is run
- **THEN** the result covers exactly the rows with `ordered_at >= '2024-01-01'` and is non-empty

### Requirement: Translated time bounds keep their SQL meaning

In a statement run over a wire protocol, every comparison (`=`, `!=`, `<`, `<=`, `>`, `>=`, `BETWEEN`) between a date
or timestamp column and a date-only literal SHALL compare against the instant at the literal's midnight
(`'2024-12-31'` is `2024-12-31 00:00:00`), including typed `DATE '…'` / `TIMESTAMP '…'` literals, either operand
order, and a column that is not in the select list, so the statement returns exactly the rows the SQL compares
against. Each operator SHALL keep its strictness. A text column compared with such a literal SHALL be compared as
text.

#### Scenario: Lifted BETWEEN keeps midnight semantics

- **WHEN** a client runs `SELECT COUNT(*) FROM orders WHERE ordered_at BETWEEN '2024-01-01' AND '2024-12-31'` over rows at `2024-12-31 00:00` and `2024-12-31 10:00`
- **THEN** the midnight row is counted and the `10:00` row is not

#### Scenario: BETWEEN plus a comparator on the same column

- **WHEN** a client runs a count with `WHERE ordered_at BETWEEN '2024-01-01' AND '2024-12-31' AND ordered_at >= '2024-06-01'`
- **THEN** only rows from `2024-06-01 00:00:00` through `2024-12-31 00:00:00` are counted

#### Scenario: Verbatim comparator keeps midnight semantics

- **WHEN** a client runs a count with `WHERE ordered_at >= '2024-01-01' AND ordered_at < '2025-01-01'` over a row at exactly `2025-01-01 00:00:00`
- **THEN** that row is not counted; with `<=` it is

#### Scenario: Typed literal and reversed operand order

- **WHEN** a client runs a count with `WHERE DATE '2024-01-01' <= ordered_at`
- **THEN** it counts the rows at or after the instant `2024-01-01 00:00:00`

#### Scenario: Unprojected timestamp column

- **WHEN** a client runs `SELECT SUM(amount) FROM orders WHERE ordered_at <= '2024-12-31' AND ordered_at != '2024-06-01'`
- **THEN** the sum includes a `2024-12-31 00:00` row and excludes a `2024-12-31 10:00` row and a `2024-06-01 00:00` row

#### Scenario: Text columns are untouched

- **WHEN** a client runs a count with `WHERE status = '2024-12-31'`
- **THEN** `status` is compared with the text `2024-12-31`

## MODIFIED Requirements

### Requirement: A query zone is an optional IANA zone on each stage

A query stage SHALL accept an optional `time_zone`: an IANA zone name (including `UTC`). The final stage's `time_zone` SHALL be the query's zone; a stage's effective zone SHALL be its own `time_zone`, else the query's zone, else none. An unknown zone name SHALL be refused with a typed error naming the value when the query is constructed or the field assigned. Under `conformance="ossie"` a `time_zone` SHALL be refused as not a part of an Ossie query.

Scenario data for this capability (executed on SQLite and DuckDB unless a scenario says otherwise): datasource `shop` with `time_zone: UTC`; table `orders(id, amount, ordered_at, paid_at, local_slot, order_day)`, with `ordered_at` a naive timestamp (`DateTime`) holding UTC wall-clock values, `paid_at` an instant (`DateTimeTz`; DuckDB `TIMESTAMPTZ`, SQLite ISO text with offset `+00:00`) equal to `ordered_at` as an instant, `local_slot` a naive civil timestamp (`DateTime`, `time_zone: civil`) and `order_day` a `Date`. Rows: (1, 10, 2025-01-01 03:30, …, 2025-01-01 09:00, 2025-01-01), (2, 20, 2025-01-01 06:00, …, 2025-01-01 09:00, 2025-01-01), (3, 30, 2025-01-31 23:30, …, 2025-01-31 09:00, 2025-01-31), (4, 40, 2025-03-09 06:30, …, 2025-03-09 09:00, 2025-03-09). In `America/New_York` the rows' `ordered_at` reads 2024-12-31 22:30, 2025-01-01 01:00, 2025-01-31 18:30 and 2025-03-09 01:30; in `Asia/Tokyo` 2025-01-01 12:30, 2025-01-01 15:00, 2025-02-01 08:30 and 2025-03-09 15:30.

#### Scenario: A local-day bucket
- **WHEN** a query with `time_zone: America/New_York` has the time dimension `date_trunc('day', ordered_at)` and the metric `sum(amount)`
- **THEN** the rows are (2024-12-31, 10), (2025-01-01, 20), (2025-01-31, 30), (2025-03-09, 40)

#### Scenario: A stage zone overrides the query zone
- **WHEN** a two-stage query's first stage sets `time_zone: Asia/Tokyo` and buckets `date_trunc('month', ordered_at)` with `sum(amount)`, and the final stage sets `time_zone: America/New_York` and lists that stage's rows
- **THEN** the months are 2025-01 → 30, 2025-02 → 30, 2025-03 → 40, each month start reaching the final stage as a Tokyo wall-clock value converted to New York wall clock

#### Scenario: Unknown zone refused
- **WHEN** a query sets `time_zone: Mars/Olympus`
- **THEN** construction fails with the typed time-zone error naming `Mars/Olympus`

#### Scenario: Ossie conformance refuses a zone
- **WHEN** a query with `time_zone: UTC` runs with `conformance="ossie"`, fresh, as a saved-query refinement, and over a query-backed dataset whose stored stage sets a zone
- **THEN** the fresh query and the refinement are refused as not a part of an Ossie query, and the stored stage's zone is refused the same way

## MODIFIED Requirements

### Requirement: Predicates defining a dataset see stored values

A field's `filter`, a dataset's `filters` and row-level security predicates SHALL read stored values under every query zone, including through derived fields they reference, so a dataset's rows and access never depend on the query zone. Their clock calls SHALL read the database's clock.

#### Scenario: A dataset filter is zone-independent
- **WHEN** dataset `orders` has the filter `ordered_at >= '2025-01-01 04:00'` and queries with no zone, `time_zone: America/New_York` and `time_zone: Asia/Tokyo` count its rows
- **THEN** each count is 3

#### Scenario: A field filter through a derived field
- **WHEN** a field `paid_amount` has the filter `day_part >= 6` where `day_part = hour(ordered_at)`, and a query with `time_zone: America/New_York` sums `paid_amount`
- **THEN** the sum is 90, computed from the stored hours 3, 6, 23 and 6

#### Scenario: Row-level security is zone-independent
- **WHEN** a session policy restricts `orders` to `ordered_at = '2025-01-01 03:30:00'` and a query with `time_zone: Asia/Tokyo` counts rows
- **THEN** the count is 1

#### Scenario: A dataset filter's clock is zone-independent
- **WHEN** dataset `orders` has the filter `order_day <= current_date()` and queries with no zone and with `time_zone: Asia/Tokyo` count its rows
- **THEN** the counts are equal

### Requirement: Under a zone one clock reading is taken in the zone

The engine clock SHALL be read once per execution as an instant; a naive reading (an injected naive clock, `SLAYER_NOW`, the default) SHALL be taken as host-local. Under an effective zone Q, that instant taken in Q SHALL drive relative tokens, the `whole_periods_only` cut-off, the time spine's implied upper bound, and `now()` / `current_date()`, which SHALL render as literals of Q's wall clock and date. This SHALL hold wherever they are written: in the query, a derived field, a dataset metric or aggregation, a relationship condition and a joined population's `on`. A database clock call in a dialect-specific expression entry that names no zone of its own SHALL read the same. A query without a zone SHALL keep its clocks unchanged.

#### Scenario: Relative tokens in the zone
- **WHEN** the clock reads the instant 2025-01-01 03:30Z and a query with `time_zone: America/New_York` filters `ordered_at = 'today'`
- **THEN** it keeps exactly row 1, today being 2024-12-31 in New York

#### Scenario: now() and tokens agree
- **WHEN** the clock reads 2025-01-01 03:30Z and a query with `time_zone: America/New_York` has the dimensions `current_date()` and `now()` and the filter `ordered_at < 'tomorrow'`
- **THEN** `current_date()` is 2024-12-31, `now()` is 2024-12-31 22:30:00, and the filter keeps row 1

#### Scenario: whole_periods_only and the spine in the zone
- **WHEN** the clock reads 2025-03-01 02:00Z and a monthly query with `time_zone: America/New_York`, `whole_periods_only` and the spine runs
- **THEN** the results equal those of the same query without a zone under a clock reading the naive 2025-02-28 21:00 over the New York wall-clock values

#### Scenario: A stored definition reads the zone's clock
- **WHEN** the clock reads 2025-01-01 03:30Z and, under `time_zone: America/New_York`, a query groups by a field `today = current_date()` and by a relationship whose condition compares `current_date()` with a range key
- **THEN** both read 2024-12-31

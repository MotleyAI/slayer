## MODIFIED Requirements

### Requirement: Clock-dependent queries bypass the result cache
A query whose computation includes `now()` in any stage, or `current_date()` in a stage without a
time zone (`queries/time-zones`), written in the query or in a stored definition it reads, or a database clock
call left in its SQL, SHALL neither be served from nor stored in the engine's result
cache, including on refresh; other queries, including those with `current_date()` only under a time
zone, SHALL cache as before.

#### Scenario: Clock query not cached
- **WHEN** a query with filter `created_at >= date_add(current_date(), -30, 'day')` is executed twice with caching enabled
- **THEN** both executions run against the database

#### Scenario: Plain query still cached
- **WHEN** a query with filter `date_diff('day', created_at, shipped_at) > 3` is executed twice with caching enabled
- **THEN** the second execution is served from the cache

#### Scenario: Zoned current_date caches
- **WHEN** a query with `time_zone: UTC` and filter `created_at >= date_add(current_date(), -30, 'day')` is executed twice with caching enabled and a clock reading the same day
- **THEN** the second execution is served from the cache

#### Scenario: Zoned now still bypasses
- **WHEN** a query with `time_zone: UTC` and the dimension `now()` is executed twice with caching enabled
- **THEN** both executions run against the database

#### Scenario: A derived field's clock is not cached
- **WHEN** a query without a zone groups by a field `today = current_date()` and is executed twice with caching enabled
- **THEN** both executions run against the database

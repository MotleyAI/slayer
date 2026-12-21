## ADDED Requirements

### Requirement: Date functions agree on Spark and Databricks

On Spark, `date_part` (every part, the ISO week parts and `epoch` included), `date_diff`, `date_add`, `date_trunc`, every time-dimension granularity, `time_shift` and the time spine SHALL return the values "Date functions agree across dialects" requires of a Tier-1 dialect, on Spark 3.5 and on Spark 4. A time bucket of any granularity, day and sub-day included, SHALL be the bucket's start, never NULL. An integer sequence SHALL be generated without a recursive common table expression. Databricks SHALL render the same SQL for these constructs.

#### Scenario: The date matrix on Spark
- **WHEN** the date-function matrix and the server scenarios run on a live Spark 3.5 server and a live Spark 4 server
- **THEN** every case returns its oracle value, with no Spark-specific skip or expected failure

#### Scenario: Day and hour buckets
- **WHEN** a query on Spark has a time dimension on `ordered_at` at `day` granularity, and another at `hour`
- **THEN** each row's bucket is the start of its day and of its hour, and none is NULL

#### Scenario: ISO parts and the epoch
- **WHEN** on Spark the dimensions `date_part('isoyear', d)`, `date_part('isodow', d)` and `date_part('week', d)` read `2021-01-03`, and `date_part('epoch', ts)` reads the naive timestamp `2024-01-02 03:04:05.123456`
- **THEN** they yield 2020, 7, 53 and 1704164645.123456

#### Scenario: The time spine on Spark 3.5
- **WHEN** a query on Spark 3.5 uses the time spine over 40 days
- **THEN** it returns 40 buckets and its SQL holds no `WITH RECURSIVE`

#### Scenario: Databricks buckets
- **WHEN** a query with a `day` time dimension is rendered for Databricks
- **THEN** the bucket is rendered as on Spark

#### Scenario: A naive time in a daylight-saving gap
- **WHEN** on Spark 3.5 and on Spark 4, under the session zone `America/New_York`, `second`, `minute` and `hour` time dimensions read the naive timestamp `2025-03-09 02:30:45.1`, which that zone's daylight-saving gap skips
- **THEN** they yield `2025-03-09 02:30:45`, `2025-03-09 02:30:00` and `2025-03-09 02:00:00`, as under UTC

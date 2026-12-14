# facade/projection Specification

## Purpose
Defines what a plain projection through the BI wire facades (Postgres wire, Arrow Flight) returns, and guarantees
that every column a facade catalog advertises can be selected as advertised.

## Requirements

### Requirement: A plain projection returns one row per record

A `SELECT` over a wire protocol whose select list has no aggregate and no measure, and which has no `GROUP BY`, no
`HAVING`, no `DISTINCT` and no measure reference in `WHERE`, SHALL return one row per record of its relation (joined
rows included), as SQL does. A `SELECT DISTINCT`, a `GROUP BY`, a `HAVING`, an aggregate or measure in the select
list, or a measure reference in `WHERE` SHALL, under `slayer`, return grouped rows, one per distinct combination of
the projected fields. A time-grain projection such as `date_trunc('month', ordered_at)`, and an extraction
projection such as `month(ordered_at)`, SHALL follow the same rule: one value per record in a plain projection, one
per distinct value when grouped.

#### Scenario: Plain projection keeps duplicates
- **WHEN** a client runs `SELECT status FROM orders` over 10 orders with 3 distinct statuses
- **THEN** 10 rows are returned

#### Scenario: DISTINCT groups
- **WHEN** a client runs `SELECT DISTINCT status FROM orders` or `SELECT status FROM orders GROUP BY status`
- **THEN** 3 rows are returned

#### Scenario: Measure in WHERE groups
- **WHEN** `orders` has the dataset metric `revenue` and a client runs `SELECT status FROM orders WHERE revenue > 100`
- **THEN** the rows are grouped by `status` and filtered on the aggregated `revenue`

#### Scenario: Time grain without an aggregate
- **WHEN** a client runs `SELECT date_trunc('month', ordered_at) FROM orders` over 10 orders in 2 months
- **THEN** 10 rows are returned, each the month of its order; with `DISTINCT` 2 rows are returned

#### Scenario: Ordering and paging a plain projection
- **WHEN** a client runs `SELECT name, skills FROM contractors ORDER BY name LIMIT 2 OFFSET 1`
- **THEN** the second and third contractors by name are returned, one row each

### Requirement: Every advertised facade column is selectable

Every column a wire catalog advertises — in `information_schema.columns`, `pg_attribute` and Flight `GetTables`
table schemas — SHALL be selectable as `facade/discovery` › Every listed column is selectable under each conformance
requires, with the advertised wire type. A relation's advertised columns are its own fields and measures; a field of
a related dataset SHALL NOT be advertised or expanded by `SELECT *`, and SHALL be read through its relationship path
(`customers.region`). A plain `SELECT` of a path reached across a fanning or unproven hop (no declared cardinality and
no covering unique key) SHALL fail, since it would list rows its relation does not determine (semantics Axiom 12.5);
it SHALL stay usable in a grouped query. A list column SHALL also be groupable, one group per element set.

#### Scenario: Every column of a mixed-type model
- **WHEN** a model has a list column, a JSON column, a UUID column, a decimal column, a bytes column, an interval
  column and joins to a to-one and a to-many model, and each advertised column is selected alone over the Postgres
  wire and over Arrow Flight
- **THEN** every selection succeeds and returns the column's values

#### Scenario: BI table preview
- **WHEN** a BI tool previews `contractors`, whose `skills` is a list, with `SELECT id, name, skills FROM contractors`
- **THEN** one row per contractor is returned, with `skills` as its stored list's JSON array text and a NULL list as NULL

#### Scenario: Grouping on a list
- **WHEN** a client runs `SELECT skills, COUNT(*) FROM contractors GROUP BY skills` over contractors whose `skills`
  are `['go', 'sql', 'go']`, `['sql', 'go']` and NULL
- **THEN** two rows are returned: `["go","sql"]` with 2, and NULL with 1

#### Scenario: Ordering a grouped list
- **WHEN** a client runs `SELECT skills, COUNT(*) FROM contractors GROUP BY skills ORDER BY skills`, or orders by the
  ordinal `1`
- **THEN** it fails with an error naming the list type

#### Scenario: A fanning joined dimension is not advertised
- **WHEN** `things` reaches `parts` across a fanning hop (thing 1 with two parts, thing 2 with one, thing 3 none), and
  a client lists the columns of `things` and runs `SELECT parts.qty FROM things`, over the Postgres wire and over
  Arrow Flight
- **THEN** no column of `parts` is listed for `things` and the selection fails with `DistinctDimensionValuesError`;
  `SELECT parts.qty, COUNT(*) FROM things GROUP BY parts.qty` returns each quantity once and NULL once

#### Scenario: A path across a to-one hop
- **WHEN** `orders` reaches `customers` across a to-one hop and a client runs `SELECT customers.region FROM orders`
- **THEN** one row per order is returned, each its customer's region

### Requirement: Date-part projections are extraction
In a `SELECT` over a wire protocol, `YEAR(col)`, `QUARTER(col)`, `MONTH(col)`, `WEEK(col)`, `DAY(col)`, `HOUR(col)`,
`MINUTE(col)` and `SECOND(col)` (any case), `EXTRACT(<part> FROM col)` and `date_part('<part>', col)` SHALL project the
integer extraction `date_part('<part>', col)` of `queries/date-functions`, which `GROUP BY` and `ORDER BY` SHALL resolve
by expression, alias or ordinal. Each spelling SHALL return the same values; an unaliased one is named as
`lang/result-names` names it. `DATE_TRUNC('<unit>', col)`, `TIMESTAMP_TRUNC` and the Metabase Sunday-week wrapper SHALL
keep projecting time buckets. In `WHERE`, `MONTH(col)` and its siblings SHALL mean extraction.

#### Scenario: Month of year
- **WHEN** a client runs `SELECT MONTH(ordered_at), COUNT(*) FROM orders GROUP BY 1 ORDER BY 1` over orders in March 2024 and March 2025
- **THEN** one row is returned for month 3 counting both years' orders

#### Scenario: Spellings agree
- **WHEN** a client runs the same query with `EXTRACT(MONTH FROM ordered_at) AS m` and with `date_part('month', ordered_at) AS m`
- **THEN** each returns the same rows under the column name `m`

#### Scenario: DATE_TRUNC keeps the bucket
- **WHEN** a client runs `SELECT DATE_TRUNC('month', ordered_at), COUNT(*) FROM orders GROUP BY 1`
- **THEN** one row is returned per month bucket, as before

#### Scenario: Extraction in WHERE
- **WHEN** a client runs `SELECT COUNT(*) FROM orders WHERE MONTH(ordered_at) = 3`
- **THEN** it counts the March orders of every year

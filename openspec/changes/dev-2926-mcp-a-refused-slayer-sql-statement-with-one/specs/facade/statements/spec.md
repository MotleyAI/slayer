## ADDED Requirements

### Requirement: The Postgres wire reads a refused statement that has one reading
The Postgres wire SHALL run a data statement with `forgiving` on (`lang/entry-point`), in the simple and the extended
protocol, and SHALL describe it the same way: a statement whose refusals carry a reading (`lang/readings`) SHALL be
described and run as read, its `Describe` reporting the columns the read statement returns. Each reading made SHALL
reach the client as one NOTICE on the statement's run, SQLSTATE `01P01`, its message the `read_as` warning's sentence;
a `Describe` SHALL send none. A statement still refused, and any statement on a connection whose conformance is
`ossie`, SHALL fail with the error and SQLSTATE it has without `forgiving`. Flight SQL SHALL NOT run or describe a
statement with `forgiving`: it has no channel for a statement's warnings, and SHALL refuse with the fix.

The scenarios read the list model of `lang/readings`.

#### Scenario: A statement is read over the wire
- **WHEN** a Postgres-wire client runs `SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1 ORDER BY 1` as a simple query
- **THEN** it returns `(gold, 10.0)`, `(silver, 20.0)` and one NOTICE with SQLSTATE `01P01` naming `SUM(orders.amount)` and `AGG(SUM(orders.amount))`

#### Scenario: Each reading runs over the wire
- **WHEN** a client runs `SELECT UNNEST(tags) AS t, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1`, `SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1` and `SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1 ORDER BY 1`
- **THEN** the first two return `(a, 1)`, `(b, 2)` and the third `(Ann, 3)`, `(Bob, 3)`, each with one NOTICE

#### Scenario: Two readings, two notices
- **WHEN** a client runs `SELECT MAX(buyer.id) AS m FROM orders o CROSS JOIN products p`
- **THEN** it returns `2` and two NOTICEs

#### Scenario: The extended protocol
- **WHEN** a client parses `SELECT tier, SUM(orders.amount) AS s FROM customers WHERE id > $1 GROUP BY 1 ORDER BY 1`, describes it, and twice binds `0` and executes it
- **THEN** the description names `tier` and `s` with a text and a float type and one integer parameter and sends no NOTICE, and each execution returns `(gold, 10.0)`, `(silver, 20.0)` and one NOTICE

#### Scenario: A statement still refused keeps its SQLSTATE
- **WHEN** a client runs `SELECT e.value AS t, no_such FROM customers CROSS JOIN UNNEST(tags) AS e`
- **THEN** it fails with `42703` and the message of the typed column error whose fix names `e`, and no NOTICE

#### Scenario: The strict conformance over the wire
- **WHEN** a connection opened with `slayer.conformance=ossie` runs `SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1`
- **THEN** it fails with the typed column error whose fix names `o.buyer.name`

#### Scenario: Flight SQL refuses
- **WHEN** a Flight SQL client runs `SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1`, and asks for its schema
- **THEN** each fails with `INVALID_ARGUMENT` and the message of `DistinctDimensionValuesError` whose fix names `AGG(SUM(orders.amount))`

## MODIFIED Requirements

### Requirement: date_part extracts calendar components with ISO week conventions
`date_part(part, ts)` SHALL return an integer: `year`, `quarter` (1–4), `month` (1–12), `day`
(day of month), `day_of_year` (1–366), `hour` (0–23), `minute`, `second` (whole seconds),
`millisecond` (the millisecond component: the fractional second truncated to whole milliseconds,
0–999, never rounded and never including the whole seconds);
`day_of_week` SHALL be ISO-8601 numbering, Monday = 1 through Sunday = 7, whatever the database's
session settings; `dow` SHALL be Postgres's numbering, Sunday = 0 through Saturday = 6, whatever the
database's session settings; `week` SHALL be the ISO-8601 week number (weeks start Monday, week 1 contains
January 4th) and `iso_year` the ISO year that week belongs to. `epoch` SHALL return a number, not an
integer: the seconds from 1970-01-01 00:00:00 to the operand's wall-clock value, its fractional second
kept, a DATE operand read as its midnight. Parts finer than a day on a DATE
operand SHALL return 0. A NULL operand SHALL give NULL. Every part SHALL return the same value on every
Tier-1 dialect.

#### Scenario: Sunday is day 7
- **WHEN** `date_part('day_of_week', '2024-06-02')` (a Sunday) is evaluated
- **THEN** the result is 7, and for `'2024-06-03'` (a Monday) it is 1

#### Scenario: Sunday is dow 0
- **WHEN** `date_part('dow', x)` is evaluated over DATE and TIMESTAMP rows on Sunday 2024-06-02 (midnight and 23:30), Monday 2024-06-03 and Saturday 2024-06-08, and a NULL
- **THEN** the results are 0, 0, 1, 6 and NULL on every Tier-1 dialect, while `date_part('day_of_week', x)` gives 7, 7, 1, 6 and NULL

#### Scenario: Epoch seconds
- **WHEN** `date_part('epoch', x)` is evaluated over the DATE 1970-01-02, the TIMESTAMP 2024-01-01 00:00:01.5 and a NULL
- **THEN** the results are 86400, 1704067201.5 and NULL on every Tier-1 dialect

#### Scenario: ISO week across a year boundary
- **WHEN** `date_part('week', '2024-12-30')` and `date_part('iso_year', '2024-12-30')` are evaluated
- **THEN** the results are 1 and 2025, while `date_part('year', '2024-12-30')` is 2024

#### Scenario: Hour of a DATE
- **WHEN** `date_part('hour', order_date)` is evaluated
- **THEN** the result is 0 for every row

#### Scenario: Millisecond is the truncated component
- **WHEN** `date_part('millisecond', created_at)` and `date_part('second', created_at)` are evaluated over rows holding `2024-12-30 10:15:42.123`, `2024-12-30 10:15:42.001999`, `2024-12-30 10:15:42.999999`, `2024-12-30 10:15:42` and `1969-07-20 20:17:40.5`
- **THEN** the milliseconds are 123, 1, 999, 0 and 500 and the seconds 42, 42, 42, 42 and 40, on every Tier-1 dialect

#### Scenario: Millisecond of a DATE
- **WHEN** `date_part('millisecond', order_date)` is evaluated
- **THEN** the result is 0 for every row

### Requirement: extract is the SQL spelling of date_part
`extract(<part> from x)` SHALL mean exactly `date_part('<part>', x)` — same value, same result key,
same SQL — for every canonical part and every date-part alias, the part written bare or as a string
literal, `extract` and `from` matched case-insensitively, `x` any temporal operand (including nested
calls and expressions). A part outside the canonical parts and aliases SHALL be rejected with the
error listing the accepted parts. Text inside string literals SHALL never be read as `extract` or
`from`.

#### Scenario: Extract with an alias part
- **WHEN** a query on `orders` has the expression dimension `extract(isodow from created_at)`
- **THEN** its columns, rows and SQL equal those of `date_part('day_of_week', created_at)`

#### Scenario: Extract over a nested operand
- **WHEN** a measure uses `max(EXTRACT(day FROM coalesce(shipped_at, created_at)))`
- **THEN** it equals `max(date_part('day', coalesce(shipped_at, created_at)))`

#### Scenario: Unknown extract part
- **WHEN** a filter uses `extract(century from created_at) > 0`
- **THEN** the query is rejected with an error listing the accepted parts

#### Scenario: Extract of dow and epoch
- **WHEN** filters use `extract(DOW from created_at) = 0` and `extract(EPOCH from created_at) > 0`
- **THEN** they keep the rows `date_part('dow', created_at) = 0` and `date_part('epoch', created_at) > 0` keep

#### Scenario: Keyword text in a string literal
- **WHEN** a filter uses `status == 'extract(day from x)'`
- **THEN** the literal is compared unchanged

### Requirement: Ambiguous weekday names name both conventions
`weekday` SHALL NOT heal: as a `date_part` or `extract` part it SHALL be rejected, and
as a function call that resolves to no aggregation (including a model's custom aggregation of that
name) it SHALL be rejected; in both cases the error SHALL state that the name has conflicting
weekday numberings across databases and give `date_part('day_of_week', x)` (ISO, Monday = 1 …
Sunday = 7) and `date_part('dow', x)` (Sunday = 0 … Saturday = 6). `dayofweek` SHALL be
rejected the same way as a function call that resolves to no aggregation, the error also giving
`EXTRACT(DAYOFWEEK FROM x)`; as a part it SHALL mean `day_of_week` (› Date-part aliases mean their
date_part). `dow(x)` SHALL mean `date_part('dow', x)`, unless the model declares a custom aggregation
named `dow`, which a call SHALL then be.

#### Scenario: dow as a function
- **WHEN** a query on `orders` has the expression dimension `dow(created_at)`
- **THEN** its columns, rows and SQL equal those of `date_part('dow', created_at)`

#### Scenario: dayofweek as an extract part
- **WHEN** a filter uses `extract(dayofweek from created_at) = 1`
- **THEN** it keeps exactly the Monday rows, as `date_part('day_of_week', created_at) = 1` does

#### Scenario: Custom aggregation named weekday still works
- **WHEN** a model declares a custom aggregation `weekday` and a measure uses `weekday(amount)`
- **THEN** the measure renders the model's `weekday` aggregation

#### Scenario: Custom aggregation named dow still works
- **WHEN** a model declares a custom aggregation `dow` and a measure uses `dow(amount)`
- **THEN** the measure renders the model's `dow` aggregation

#### Scenario: dayofweek as a function
- **WHEN** a query on `orders` has the expression dimension `DAYOFWEEK(created_at)`
- **THEN** the query is rejected with an error giving `EXTRACT(DAYOFWEEK FROM x)`, `date_part('day_of_week', x)` and `date_part('dow', x)`

#### Scenario: weekday and dow as parts
- **WHEN** filters use `extract(dow from created_at) = 0` and `date_part('weekday', created_at) = 1`
- **THEN** the first keeps exactly the Sunday rows, and the second is rejected with the explanatory error

### Requirement: The interval spelling is date_add
`x + interval(n, unit)`, `interval(n, unit) + x` and `x - interval(n, unit)` SHALL mean exactly
`date_add(x, n, unit)` (for subtraction, `date_add(x, -n, unit)`) and SHALL resolve to the same
value as that call, sharing its result key and SQL. The SQL interval literals `INTERVAL '<n> <unit>'`,
`INTERVAL '<n>' <unit>` and `INTERVAL <n> <unit>` (one unit; keyword and unit case-insensitive; a
unit's plural form accepted) SHALL mean `interval(n, unit)` in all of these positions. An interval
multiplied by a number — `k * interval(n, unit)` or `interval(n, unit) * k`, `k` any numeric
expression, the product parenthesised or not — SHALL mean `interval(k * n, unit)` in the same
positions, its count following `date_add`'s count rules. Chains SHALL
apply left to right. `interval` SHALL follow the same count and unit rules as `date_add`. An interval
in any other position — standalone, as the left side of `-`, negated, compared, nested in
another interval, added to or multiplied by another interval, or as a function argument — SHALL be rejected before
binding with an error pointing to `date_add`, and an interval literal naming more than one unit
(`INTERVAL '1 day 2 hours'`) SHALL be rejected with an error suggesting a chain.

#### Scenario: Operator spelling equals date_add
- **WHEN** one measure uses `max(shipped_at - interval(2, 'day'))` and another `max(date_add(shipped_at, -2, 'day'))`
- **THEN** both resolve to the same value and render identical SQL

#### Scenario: Chained intervals
- **WHEN** a filter uses `created_at + interval(1, 'month') + interval(2, 'hour') < now()`
- **THEN** it binds as `date_add(date_add(created_at, 1, 'month'), 2, 'hour') < now()`

#### Scenario: Commuted addition
- **WHEN** a filter uses `interval(7, 'day') + order_date > current_date()`
- **THEN** it binds as `date_add(order_date, 7, 'day') > current_date()`

#### Scenario: A multiplied interval
- **WHEN** filters use `order_date + 7 * INTERVAL '1 DAY' > CURRENT_DATE`, `order_date + INTERVAL '1 DAY' * 7 > CURRENT_DATE` and `order_date + (-EXTRACT(DOW FROM order_date) * INTERVAL '1 DAY') <= order_date`
- **THEN** they bind as `date_add(order_date, 7, 'day') > current_date()` twice and `date_add(order_date, -date_part('dow', order_date), 'day') <= order_date`

#### Scenario: Stray interval rejected
- **WHEN** a filter uses `interval(7, 'day') - order_date > 0`, `-interval(7, 'day') + order_date > order_date`, or `order_date + interval(1, 'day') * interval(1, 'day') > order_date`
- **THEN** each is rejected with an error pointing to `date_add`

#### Scenario: SQL interval literals equal date_add
- **WHEN** filters use `order_date + INTERVAL '7 days' > CURRENT_DATE`, `order_date + INTERVAL '7' DAY > CURRENT_DATE` and `order_date + INTERVAL 7 DAY > CURRENT_DATE`
- **THEN** each binds as `date_add(order_date, 7, 'day') > current_date()`

#### Scenario: Multi-unit interval literal rejected
- **WHEN** a filter uses `order_date + INTERVAL '1 day 2 hours' > now()`
- **THEN** it is rejected with an error suggesting `+ INTERVAL '1 day' + INTERVAL '2 hours'`

### Requirement: TO_DATE and TO_TIMESTAMP parse ISO strings
`TO_DATE(s)` SHALL mean `CAST(s AS DATE)` and `TO_TIMESTAMP(s)` SHALL mean `CAST(s AS TIMESTAMP_NTZ)`,
matched case-insensitively, with that cast's value, result key, SQL and errors on every dialect.
`TO_DATE(<string literal>, 'YYYY-MM-DD')` SHALL mean `TO_DATE(<string literal>)`, and `TO_TIMESTAMP(<string
literal>, <format>)` SHALL mean `TO_TIMESTAMP(<string literal>)` for the formats `YYYY-MM-DD`,
`YYYY-MM-DD HH24:MI:SS`, `YYYY-MM-DD HH24:MI:SS.MS` and `YYYY-MM-DD HH24:MI:SS.US`, each format a string literal in
any letter case; a positional parameter bound to a string counts as a string literal. A literal that is no ISO date or
timestamp SHALL fail as that cast fails. Any other call with a second (format) argument — another format, or a first
argument that is no string literal — and any other argument count SHALL be rejected at plan time with the
unknown-function error naming the function and the form (format parsing is Ossie EXPERIMENTAL). Inside a model that
declares a custom aggregation of the same name, a call SHALL be that aggregation.

#### Scenario: Parse ISO strings
- **WHEN** dimensions are `TO_DATE('2024-01-15')` and `TO_TIMESTAMP('2024-01-15 10:30:00')`
- **THEN** they yield the DATE 2024-01-15 and the TIMESTAMP 2024-01-15 10:30:00 on every Tier-1 dialect, as `CAST('2024-01-15' AS DATE)` and `CAST('2024-01-15 10:30:00' AS TIMESTAMP_NTZ)` do

#### Scenario: An ISO format over a literal
- **WHEN** filters use `order_date >= TO_DATE('2024-01-15', 'YYYY-MM-DD')` and `created_at < TO_TIMESTAMP('2024-01-15 10:30:00.000000', 'YYYY-MM-DD HH24:MI:SS.US')`
- **THEN** they keep the rows `order_date >= DATE '2024-01-15'` and `created_at < TIMESTAMP '2024-01-15 10:30:00'` keep, on every Tier-1 dialect

#### Scenario: Format argument refused
- **WHEN** a dimension is `TO_DATE(code, 'YYYY-MM-DD')`, `TO_TIMESTAMP(code, 'YYYY-MM-DD HH24:MI:SS')`, `TO_DATE('15/01/2024', 'DD/MM/YYYY')` or `TO_DATE(NULL, 'YYYY-MM-DD')`
- **THEN** the query fails at plan time with the unknown-function error naming the two-argument form

#### Scenario: A malformed literal
- **WHEN** a filter uses `order_date >= TO_DATE('2024-02-30', 'YYYY-MM-DD')`
- **THEN** it fails as `CAST('2024-02-30' AS DATE)` fails

#### Scenario: Custom aggregation named to_date
- **WHEN** a model declares a custom aggregation `to_date` and a measure uses `to_date(amount)`
- **THEN** the measure renders the model's `to_date` aggregation

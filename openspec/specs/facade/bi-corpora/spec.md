# facade/bi-corpora Specification

## Purpose
What the statements real BI tools send return over the Postgres wire, pinned by corpora captured from those tools, so
a BI tool's connect, sync and chart queries keep working as SLayer SQL changes.

## Requirements

### Requirement: A captured BI corpus is answered as the tool needs
For each captured corpus — Superset 6.1.0 over SQLAlchemy 1.4 and psycopg2, Tableau Server 2023.1.20 over pgjdbc —
every distinct statement the tool sent, replayed over the Postgres wire with the protocol it was sent with, against
the jaffle demo built with its date shift anchored at 2026-12-10, SHALL be answered as follows. A probe or catalog
statement SHALL return the rows a Postgres 14 server holding the same relations would return for it, as pinned in the
corpus; a probe whose value is fixed per connection SHALL succeed with the column names and types its description
gives. A no-op SHALL get its command response and an empty statement an empty-query response. A write SHALL be
refused with `25006`. A data statement SHALL return the rows SLayer SQL defines for it: for a
statement that reads no measure, the rows the same text returns when run directly on the demo's database over its
tables, unless the corpus records why that database reads the text otherwise; for a statement that reads a measure,
the rows pinned in the corpus. A statement that reads the current time SHALL succeed with the column names and types
its description gives. In every case the row description SHALL name the columns, with the types, that `Describe`
gives for the statement.

#### Scenario: Superset connects and reflects
- **WHEN** the Superset corpus's connect and reflection statements are replayed — the `hstore` type lookup, schema and table listing, and SQLAlchemy's column, primary-key, foreign-key, index, unique, check and comment queries for every jaffle table
- **THEN** each returns its pinned rows; the column query gives each field and measure with its Postgres type name, the primary-key query gives each table's declared key, and the foreign-key query gives `orders.customer_id` → `customers.id`

#### Scenario: Superset charts
- **WHEN** the Superset corpus's chart statements are replayed — aggregates aliased `"SUM(order_total)"`, five `DATE_TRUNC` grains filtered by `TO_DATE('…', 'YYYY-MM-DD')`, a series limit joined to a ranked subquery, a virtual dataset nested as `virtual_table`, `HAVING`, `SUM` over a measure column, `SELECT pg_backend_pid()` and `DISTINCT` filter values
- **THEN** each returns its oracle's rows

#### Scenario: Tableau connects and discovers
- **WHEN** the Tableau corpus's connect statements are replayed — `SET`, `show "lc_collate"`, the `max_index_keys` setting, pgjdbc's primary-key and imported-key queries, `SELECT * FROM "jaffle_shop"."orders" WHERE 1=0`, the temp-table probes and the empty statement after each `ROLLBACK`
- **THEN** the discovery statement describes every field and measure column of `orders`, the key queries return the pinned keys, the temp-table probes are refused with `25006`, and each empty statement gets an empty-query response

#### Scenario: Tableau worksheets
- **WHEN** the Tableau corpus's worksheet statements are replayed — aliases such as `"sum:order_total:ok"` and `"TEMP(Domain)"`, `CAST(TRUNC(EXTRACT(…)) AS INTEGER)` date parts, `EXTRACT(DOW …)` weekdays and week truncation, `n * INTERVAL '1 DAY'`, `EXTRACT(EPOCH …)` day differences, top-N joins on `IS NOT DISTINCT FROM`, LOD subqueries and Custom SQL wrapped as `"Custom SQL Query"`
- **THEN** each returns its oracle's rows

### Requirement: The Superset workflow runs against a live Superset
A live Superset 6.1.0 SHALL connect to SLayer's Postgres wire, create a dataset for each jaffle dataset with its
fields and measure columns under their Postgres types and its primary and foreign keys, return for each chart of a
fixed set the rows the Superset corpus pins for that chart's statement, and run a SQL Lab statement.

#### Scenario: Live Superset
- **WHEN** the live Superset suite runs
- **THEN** the connection test passes, every jaffle dataset is created with its columns and keys, every chart returns its pinned rows, and `SELECT status, COUNT(*) FROM jaffle_shop.orders GROUP BY status` returns from SQL Lab

### Requirement: Metabase joins through a foreign key
After a live Metabase syncs SLayer's Postgres wire, a field that holds a foreign key SHALL carry Metabase's
foreign-key type pointing at the referenced key, and a question that groups through it SHALL return the rows the
equivalent SLayer SQL join returns.

#### Scenario: An implicit join in Metabase
- **WHEN** Metabase syncs the jaffle demo and runs an MBQL question counting `orders` grouped by `customers.name` through `orders.customer_id`
- **THEN** `orders.customer_id` is a foreign key to `customers.id`, and the question returns the rows of `SELECT c.name, COUNT(*) FROM jaffle_shop.orders o LEFT JOIN jaffle_shop.customers c ON o.customer_id = c.id GROUP BY c.name`

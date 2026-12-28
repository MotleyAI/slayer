## ADDED Requirements

### Requirement: A field reads its own column the same way in every position

A field with no `expression` SHALL read the one source column its name denotes, and SHALL read that same column in
every position: a dimension, a time dimension, an aggregation's argument, a query or dataset filter, a relationship
key, a reference from another definition, a live type probe, and its displayed definition. A name that is a plain
identifier of the database, as `models/table-names` › "Every writer stores a table name that reads back as its live
table" defines one, SHALL denote the column the database reads that name unquoted as; any other name SHALL denote the
column spelled exactly so, including a name holding a space, a dot, a hyphen, a dollar sign, a double quote, a
leading digit, or a reserved word. Where the database is not known, a plain identifier SHALL be a letter or `_`, then
letters, digits or `_`. Each database SHALL read the column in its own identifier quotes.

#### Scenario: A column name with a space is grouped, summed and filtered
- **WHEN** Postgres table `t(id INTEGER PRIMARY KEY, "Unit Price" NUMERIC(10,2))` holds 1.50 and 2.25, and dataset `t` has field `Unit Price` with no expression
- **THEN** a query with dimension `t."Unit Price"` returns 1.50 and 2.25, metric `sum(t."Unit Price")` returns 3.75, `count(t.*)` with filter `t."Unit Price" > 2` returns 1, and the SLayer SQL `SELECT sum("Unit Price") AS s FROM t` returns 3.75

#### Scenario: A hyphen is part of the name, never a subtraction
- **WHEN** DuckDB table `t(id, a, b, "a-b")` holds rows `(1, 10, 1, 5)` and `(2, 20, 2, 7)` and dataset `t` has fields `a`, `b` and `a-b` with no expression
- **THEN** metric `sum(t."a-b")` returns 12, and grouping by `t."a-b"` returns 5 and 7

#### Scenario: A double quote in a column name
- **WHEN** a DuckDB or SQLite table holds a column `Weird"Q` with values 1 and 2, read by field `Weird"Q` with no expression beside a field `id`
- **THEN** metric `sum(t."Weird""Q")` returns 3, and a query grouping by `t.id` returns its rows

#### Scenario: Reserved words, leading digits and mixed case
- **WHEN** a DuckDB, SQLite and Postgres table holds columns `order`, `1st` and `OrderTotal` (created quoted), each read by a field of its name with no expression
- **THEN** on each database grouping by and summing each field reads its column

#### Scenario: A dotted column name
- **WHEN** a DuckDB table holds a column `tax.rate` with values 0.1 and 0.3, read by field `tax.rate` with no expression
- **THEN** metric `avg(t."tax.rate")` returns 0.2

#### Scenario: A folded name holding a dollar sign
- **WHEN** on Snowflake and on Oracle a table holds a column created unquoted as `A$B`, read by field `a$b` with no expression
- **THEN** grouping by `t."a$b"`, filtering on it and summing it all read the column `A$B` and return its values

#### Scenario: Every database writes the column in its own quotes
- **WHEN** SQL is generated for field `Unit Price` with no expression, grouped and summed, on MySQL, SQL Server and BigQuery
- **THEN** both the grouping and the sum read the column as `` `Unit Price` `` on MySQL and BigQuery and as `[Unit Price]` on SQL Server

#### Scenario: A relationship keyed on a field with no expression
- **WHEN** field `Customer Id` of `orders` has no expression, the table `orders` holds a column `Customer Id`, and a relationship to `customers` is keyed on it
- **THEN** the dataset saves, and a query grouping `orders` by `customers.region` joins on the source column `Customer Id`

#### Scenario: An sql-mode dataset reads its result column the same way
- **WHEN** an sql-mode dataset `SELECT id, price AS "Unit Price" FROM t` has field `Unit Price` with no expression
- **THEN** metric `sum(prices."Unit Price")` returns the sum of `price`, as it does for a table-mode dataset over the same column

### Requirement: Every writer stores a field that reads back as its live column

When ingestion or an importer creates a field for a live column, the field SHALL read exactly that column in every
position. A field named after its column, whose name denotes that column by "A field reads its own column the same
way in every position", SHALL have no `expression`. Any other field for a live column — one renamed to keep names
distinct, or one whose name would denote another column (a quoted lower-case Snowflake or Oracle name) — SHALL have
its column's spelling as its `expression`: a quoted live name double-quoted, any other bare when it is a plain,
unreserved name, else double-quoted, each double quote in the name written twice. A field's name
SHALL be its live column's name, changed only to keep it distinct from another field. Ingestion SHALL keep a column
whose name holds a dot as a field of that name; a BigQuery STRUCT subfield SHALL NOT become a field.

#### Scenario: The issue's repro
- **WHEN** DuckDB table `people(id INTEGER PRIMARY KEY, "First Name" VARCHAR)` is ingested
- **THEN** dataset `people` has field `First Name` with no expression, grouping by `people."First Name"`, filtering on it, `count_distinct(people."First Name")` and a relationship keyed on it all read the column, re-ingesting changes nothing, and `validate_datasets` reports no drift

#### Scenario: A dotted column is ingested
- **WHEN** DuckDB table `t(id INTEGER PRIMARY KEY, "tax.rate" DOUBLE)` is ingested
- **THEN** dataset `t` has field `tax.rate` with no expression, `avg(t."tax.rate")` returns the column's average, re-ingesting changes nothing, and `validate_datasets` reports no drift

#### Scenario: A BigQuery STRUCT subfield is not a field
- **WHEN** a BigQuery table holding `id INT64` and `addr STRUCT<city STRING>` is ingested
- **THEN** its dataset has fields `id` and `addr` and no field `addr.city`

#### Scenario: A folded name and its quoted twin
- **WHEN** a Snowflake table holds a column created unquoted as `FOO` and a column created as `"foo"`, and is ingested
- **THEN** field `foo` has no expression and reads `FOO`, field `foo_2` has expression `"foo"` and reads `foo`, grouping by each returns its own column's values, and re-ingesting changes nothing

#### Scenario: A lone quoted lower-case name stays exact
- **WHEN** on Snowflake and on Oracle a table holds a column created as `"foo"` and no column `FOO`, and is ingested
- **THEN** field `foo` has expression `"foo"` and a query grouping by it returns that column's values

#### Scenario: A dollar-sign column is ingested
- **WHEN** on Snowflake and on Oracle a table holds a column created unquoted as `A$B` and one created as `"c$d"`, and is ingested
- **THEN** field `a$b` has no expression and reads `A$B`, field `c$d` has expression `"c$d"` and reads `c$d`, `validate_datasets` reports no drift, and re-ingesting changes nothing

#### Scenario: An imported field over a column with a space
- **WHEN** an OSI model is imported whose dataset `people` has field `First Name` over a source table holding a column `First Name`
- **THEN** the import reports nothing missing from the source, the field reads the column `First Name`, and a query grouping by `people."First Name"` returns its values

#### Scenario: A renamed field reads its column
- **WHEN** a DuckDB table holding a column `_count` is ingested
- **THEN** field `count_col` has expression `_count` and summing it reads the column `_count`

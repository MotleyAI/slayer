# aggregations/array-agg Specification

## Purpose
Defines `ARRAY_AGG`, the built-in aggregation with SQL's meaning: the list of a value's inputs per cell, NULL inputs kept as elements, NULL for a cell with no input rows, and the order as written. `collect` stays SLayer's distinct, sorted, NULL-dropping list aggregate (`aggregations/collect`).

The examples use `orders(id, region, status, amount, placed)` with these rows:
- 1: region N, status `paid`, amount 10, placed 1
- 2: region N, status `paid`, amount 20, placed 2
- 3: region N, status NULL, amount 30, placed 3
- 4: region N, status `open`, amount 40, placed 4
- 5: region S, status `zzz`, amount 50, placed 5

## Requirements

### Requirement: ARRAY_AGG returns SQL's value

In every Mode B position — native expressions and queries, a document's `sql` or `OSSIE_SQL_2026` text, and an `ANSI_SQL` entry — `ARRAY_AGG(x)` SHALL return, per cell, the list of the values of `x` over the cell's input rows. Duplicates SHALL be kept. A NULL input SHALL be kept as a NULL element. `ARRAY_AGG(DISTINCT x)` SHALL keep one element per distinct value, NULL counting as one value. A cell with no input rows SHALL take NULL, never an empty list. Without an `ORDER BY` inside the call the elements' order SHALL be unspecified. The callee and `DISTINCT` SHALL match case-insensitively.

#### Scenario: DISTINCT keeps one NULL element
- **WHEN** a query on `orders` filtered to region N measures `ARRAY_AGG(DISTINCT status)`
- **THEN** it returns a list holding exactly `'open'`, `'paid'` and one NULL, in some order

#### Scenario: Plain ARRAY_AGG keeps duplicates and NULLs
- **WHEN** a query filtered to region N measures `ARRAY_AGG(status)`
- **THEN** it returns a list of four elements: `'paid'` twice, `'open'` once and one NULL

#### Scenario: No input rows give NULL
- **WHEN** a query measures `ARRAY_AGG(status)` with the filter `amount > 1000`
- **THEN** its one row holds NULL, not `[]`

#### Scenario: The same text in an Ossie document
- **WHEN** an Ossie document imported into a DuckDB datasource after this change declares on `orders` the metric `statuses` with expression `ARRAY_AGG(DISTINCT status)`, and another metric whose only expression is the entry `{dialect: ANSI_SQL, expression: "ARRAY_AGG(DISTINCT status)"}`, and a query reads both grouped by `region`
- **THEN** both return for N a list holding `'open'`, `'paid'` and one NULL, and for S `['zzz']`

### Requirement: ARRAY_AGG orders as written

`ARRAY_AGG` SHALL accept an `ORDER BY` of one or more keys inside its parentheses, after its argument, each key with an optional `ASC` / `DESC` and an optional `NULLS FIRST` / `NULLS LAST`, and SHALL return the elements in that order. A key without a `NULLS` clause SHALL place NULLs last when ascending and first when descending. With `DISTINCT`, every `ORDER BY` key SHALL be the argument itself; any other key SHALL be rejected with a typed error naming the rule. An `ORDER BY` inside the parentheses of any other call SHALL stay a syntax error.

#### Scenario: Ordered by another key
- **WHEN** a query filtered to region N measures `ARRAY_AGG(status ORDER BY placed DESC)`
- **THEN** it returns `['open', NULL, 'paid', 'paid']`

#### Scenario: Default NULL placement
- **WHEN** a query filtered to region N measures `ARRAY_AGG(DISTINCT status ORDER BY status)` and `ARRAY_AGG(DISTINCT status ORDER BY status DESC)`
- **THEN** they return `['open', 'paid', NULL]` and `[NULL, 'paid', 'open']`

#### Scenario: Explicit NULL placement
- **WHEN** a query filtered to region N measures `ARRAY_AGG(DISTINCT status ORDER BY status NULLS FIRST)`
- **THEN** it returns `[NULL, 'open', 'paid']`

#### Scenario: DISTINCT ordered by another key
- **WHEN** a measure is `ARRAY_AGG(DISTINCT status ORDER BY placed)`
- **THEN** it is rejected with a typed error stating that a DISTINCT `ARRAY_AGG` orders only by its argument

#### Scenario: ORDER BY in another call
- **WHEN** a measure is `SUM(amount ORDER BY placed)`
- **THEN** it is rejected as a syntax error

### Requirement: FILTER excludes rows from ARRAY_AGG

`ARRAY_AGG(…) FILTER (WHERE p)` SHALL aggregate only the input rows where `p` holds. A row where `p` does not hold SHALL contribute no element, while a row where `p` holds and the value is NULL SHALL contribute a NULL element. A cell where `p` holds for no input row SHALL take NULL, and SHALL keep its row.

#### Scenario: A filtered-out row is no element
- **WHEN** a query grouped by `region` measures `ARRAY_AGG(status) FILTER (WHERE amount >= 30)`
- **THEN** N returns a list holding exactly one NULL and `'open'`, and S returns `['zzz']`

#### Scenario: A group with no filtered rows keeps its row
- **WHEN** a query grouped by `region` measures `ARRAY_AGG(status) FILTER (WHERE amount > 45)`
- **THEN** N's row is present with NULL and S returns `['zzz']`

### Requirement: ARRAY_AGG takes scalar inputs and returns a list

`ARRAY_AGG` SHALL be a built-in aggregation eligible by default wherever `collect` is (`aggregations/collect` › collect takes scalar inputs only), and SHALL be rejected on list-valued and opaque inputs with a typed error. Its result SHALL be a list of the input's type, usable wherever a list is accepted, as a `collect` result is (`aggregations/collect` › collect results are lists): as an operand of the list functions, which read its non-NULL elements and return NULL for a NULL list (`queries/list-functions`), and as a list column of a later query stage. REST and MCP responses SHALL return a NULL element as JSON `null` and a NULL list as `null`. It SHALL be rejected as a dimension, and with `OVER (…)`, each with a typed error.

#### Scenario: List functions over the result
- **WHEN** a query grouped by `region` measures `length(ARRAY_AGG(status))` and `contains(ARRAY_AGG(status), 'open')`
- **THEN** N returns `2` and `true` (its element set: `'open'`, `'paid'`), and S returns `1` and `false`

#### Scenario: JSON result
- **WHEN** the query measuring `ARRAY_AGG(DISTINCT status ORDER BY status)` filtered to region N runs through the MCP `query` tool with JSON output
- **THEN** the value is the JSON list `["open", "paid", null]`

#### Scenario: ARRAY_AGG of a list
- **WHEN** a measure is `ARRAY_AGG(tags)` over a list column `tags`
- **THEN** it fails with a typed error naming the list input

#### Scenario: ARRAY_AGG under OVER
- **WHEN** a measure is `ARRAY_AGG(status) OVER (PARTITION BY region)`
- **THEN** it is rejected with a typed error

### Requirement: ARRAY_AGG runs where the database can hold its value

`ARRAY_AGG` SHALL return SQL's value per the requirements above on DuckDB, Postgres, Trino, Presto, Snowflake, Spark, Databricks and Redshift; on Redshift a list too large for the database SHALL fail as `models/list-columns` "Redshift fails a list it cannot build" defines. It SHALL fail at plan time, with a typed error naming `ARRAY_AGG`, the database and `collect(x)` as the list aggregate that runs there, on ClickHouse (whose lists cannot be NULL), on BigQuery (whose lists hold no NULL element and cannot be NULL) and on every database without lists: SQLite, MySQL, MariaDB, SQL Server and Oracle.

#### Scenario: Same value on every supporting database
- **WHEN** a query grouped by `region` measuring `ARRAY_AGG(DISTINCT status ORDER BY status)`, `ARRAY_AGG(status)` and `ARRAY_AGG(status) FILTER (WHERE amount > 45)` runs on DuckDB, Postgres, Trino, Presto, Snowflake, Spark 3.5, Spark 4 and Redshift
- **THEN** every database returns for N `['open', 'paid', NULL]`, a four-element list with one NULL, and NULL

#### Scenario: Refused on ClickHouse and BigQuery
- **WHEN** a query on a ClickHouse datasource, and one on a BigQuery datasource, measures `ARRAY_AGG(DISTINCT status)`
- **THEN** each fails at plan time naming `ARRAY_AGG`, the database and `collect(status)`

#### Scenario: Refused without lists
- **WHEN** a query on a SQLite datasource measures `ARRAY_AGG(status)`
- **THEN** it fails at plan time naming `ARRAY_AGG`, SQLite and `collect(status)`

#### Scenario: Spark keeps NULL elements
- **WHEN** a query filtered to region N measures `ARRAY_AGG(status ORDER BY placed DESC)` and `ARRAY_AGG(DISTINCT status ORDER BY status NULLS FIRST)` on Spark 3.5 and on Spark 4
- **THEN** both return `['open', NULL, 'paid', 'paid']` and `[NULL, 'open', 'paid']`, although Spark's own `array_agg` drops NULL inputs

#### Scenario: Databricks renders the Spark SQL
- **WHEN** `ARRAY_AGG(DISTINCT status ORDER BY status)` is rendered for Databricks
- **THEN** it renders the SQL Spark runs, with no plan-time refusal

### Requirement: A model's own array_agg is its aggregation

When a model defines an aggregation named `array_agg`, every `array_agg` call over that model's columns without `DISTINCT` or `ORDER BY` SHALL be that aggregation, as before this change; other models SHALL get the built-in.

#### Scenario: Custom array_agg keeps answering
- **WHEN** a SQLite model stored by the previous release defines `array_agg` with formula `SUM({value})` and a query asks for `array_agg(amount)`
- **THEN** it returns the sum of `amount`, as on the previous release, and no list-support error is raised

### Requirement: Strict conformance refuses ARRAY_AGG

Under `ossie` (filters) and `ossie` (SLayer SQL statement expressions), every `ARRAY_AGG` form — plain, `DISTINCT`, with `ORDER BY`, with `FILTER` or under `OVER` — SHALL be refused as a function `OSSIE_SQL_2026` does not define. Under the default conformance a document's portable `sql` holding `ARRAY_AGG` SHALL stay valid.

#### Scenario: Refused under strict conformance
- **WHEN** an `ossie` query's filter, and an `ossie` statement's expression, each hold `ARRAY_AGG(status)`, `ARRAY_AGG(DISTINCT status)` or `ARRAY_AGG(status ORDER BY placed)`
- **THEN** each is refused, naming `ARRAY_AGG` as not an `OSSIE_SQL_2026` function

#### Scenario: Valid in a document under the default conformance
- **WHEN** a document's metric has the portable `sql` `ARRAY_AGG(DISTINCT status)`
- **THEN** the document loads and saves with no validity error

## ADDED Requirements

### Requirement: Redshift SUPER arrays get an inferred element type

For a Redshift `SUPER` column, ingestion SHALL decide from the stored values, with one query per such column, whether it is a list column and of which element type. A `SUPER` column that holds at least one non-NULL value, every non-NULL value an array, SHALL be `datatype: ARRAY`, and its `element_type` SHALL follow the arrays' non-NULL elements: numbers that are all integral map to `INT`, other numbers to `DOUBLE`, booleans to `BOOLEAN`, strings to `TEXT`, mixed scalar families to `TEXT`, and objects, nested arrays or no non-NULL elements to `UNKNOWN`. Any other `SUPER` column — one with no non-NULL value, or holding a non-NULL value that is not an array — SHALL be ingested as a column of the database's native JSON type (`queries/json`). Every re-ingest SHALL infer each Redshift `SUPER` column again: one stored as JSON whose live values now make it a list column SHALL be re-typed to `ARRAY` as "Re-ingest re-types TEXT list columns" defines; a stored `ARRAY` column SHALL NOT be re-typed to JSON, and its `element_type` SHALL be re-inferred only while it is `UNKNOWN`.

#### Scenario: Integer elements
- **WHEN** a Redshift `SUPER` column holds only arrays of integers, and NULLs, and is ingested
- **THEN** it is `datatype: ARRAY`, `element_type: INT`

#### Scenario: Non-integral numbers
- **WHEN** a Redshift `SUPER` column's arrays hold `1` and `1.5`
- **THEN** its `element_type` is `DOUBLE`

#### Scenario: Boolean and string elements
- **WHEN** one Redshift `SUPER` column's arrays hold only booleans, and another's only strings
- **THEN** their `element_type`s are `BOOLEAN` and `TEXT`

#### Scenario: Mixed scalar elements
- **WHEN** a Redshift `SUPER` column's arrays hold strings and integers
- **THEN** its `element_type` is `TEXT`

#### Scenario: Opaque elements
- **WHEN** one Redshift `SUPER` column's arrays hold objects, another's nested arrays, and a third holds only `[]` and `[null]`
- **THEN** each is `datatype: ARRAY`, `element_type: UNKNOWN`

#### Scenario: A non-array value
- **WHEN** a Redshift `SUPER` column holds arrays in some rows and an object or a scalar in another
- **THEN** it is not a list column, and is ingested as a JSON column that `json_value` reads

#### Scenario: A column with no non-NULL value
- **WHEN** a Redshift `SUPER` column holds only NULLs, or its table has no rows, and is ingested
- **THEN** it is not a list column, and is ingested as a JSON column

#### Scenario: A JSON column re-typed to a list
- **WHEN** a Redshift `SUPER` column ingested as JSON, with a description and `allowed_aggregations: [count, max]`, now holds only arrays of strings, and the datasource is re-ingested
- **THEN** it is `datatype: ARRAY`, `element_type: TEXT`, keeps its description, has `allowed_aggregations: [count]`, and every stored definition the re-type breaks is reported in `broken_dependents`

#### Scenario: Re-ingest re-infers only an opaque element type
- **WHEN** a Redshift `SUPER` column ingested as `element_type: UNKNOWN` now holds arrays of integers, another ingested as `element_type: INT` now also holds strings, and the datasource is re-ingested
- **THEN** the first is `element_type: INT` and the second stays `element_type: INT`

#### Scenario: A list column stays a list
- **WHEN** a Redshift `SUPER` column ingested as `datatype: ARRAY` now also holds an object, and the datasource is re-ingested
- **THEN** it stays `datatype: ARRAY` with its stored `element_type`

### Requirement: Redshift fails a list it cannot build

On Redshift, a list built from rows — by `collect`, by `ARRAY_AGG`, or as a list's element set — whose serialised elements exceed the database's limit of 16,000,000 bytes SHALL fail with the database's error, and SHALL NOT be returned truncated.

#### Scenario: An oversized collected list
- **WHEN** on Redshift a query measures `collect(x)` and `ARRAY_AGG(x)` over a group whose elements serialise to more than 16,000,000 bytes
- **THEN** the query fails with Redshift's error and returns no list

## MODIFIED Requirements

### Requirement: Ingestion maps native list types

Ingestion SHALL map each dialect's native list type to `ARRAY` with the declared element type: Postgres `T[]`, BigQuery `REPEATED T` / `ARRAY<T>`, DuckDB `T[]` / `LIST` (on its INFORMATION_SCHEMA fallback path too), ClickHouse `Array(T)` with `Nullable` / `LowCardinality` unwrapped, Trino `array(T)`, and Snowflake structured `ARRAY(T)`; a Redshift `SUPER` column SHALL map to `ARRAY` as "Redshift SUPER arrays get an inferred element type" defines. Nested lists and lists of records SHALL get `element_type: UNKNOWN`. `db_type` SHALL keep the raw database type including its element type.

#### Scenario: BigQuery REPEATED field
- **WHEN** a BigQuery table with `skills REPEATED STRING` is ingested
- **THEN** the column is `datatype: ARRAY`, `element_type: TEXT`, with a `db_type` naming the array and its `STRING` element

#### Scenario: Postgres integer array
- **WHEN** a Postgres table with `scores integer[]` is ingested
- **THEN** the column is `datatype: ARRAY`, `element_type: INT`

#### Scenario: DuckDB list via the INFORMATION_SCHEMA fallback
- **WHEN** a DuckDB table with `scores INTEGER[]` is ingested through the INFORMATION_SCHEMA path
- **THEN** the column is `datatype: ARRAY`, `element_type: INT`, never `INT`

#### Scenario: ClickHouse wrapped element
- **WHEN** a ClickHouse table with `tags Array(LowCardinality(Nullable(String)))` is ingested
- **THEN** the column is `datatype: ARRAY`, `element_type: TEXT`

#### Scenario: Nested list
- **WHEN** a DuckDB table with `grid INTEGER[][]` is ingested
- **THEN** the column is `datatype: ARRAY`, `element_type: UNKNOWN`

### Requirement: Backends without native lists reject list constructs

On SQLite, MySQL, MariaDB, SQL Server and Oracle, every list construct — a list function over a list, an array literal, element access, a list child and `collect` — SHALL fail at plan time with a typed error naming the construct and the database. Spark and Databricks have native lists and SHALL run every list construct.

#### Scenario: List function on SQLite
- **WHEN** a model on a SQLite datasource declares a list column and a query filters `contains(skills, 'go')`
- **THEN** the query fails at plan time naming `contains` and SQLite

#### Scenario: collect on MySQL
- **WHEN** a query on a MySQL datasource has the measure `collect(team)`
- **THEN** it fails at plan time naming `collect` and MySQL

#### Scenario: Element access on Databricks
- **WHEN** a model on a Databricks datasource declares a list column `skills` and a query has the dimension `skills.value`
- **THEN** the query renders Databricks SQL that reads the list's elements, and no plan-time refusal is raised

#### Scenario: A Spark array column ingests as a list
- **WHEN** a Spark table with an `ARRAY<STRING>` column `skills` and an `ARRAY<INT>` column `scores` is ingested
- **THEN** the fields are `ARRAY` with element types `STRING` and `INTEGER`

#### Scenario: An element filter in a correlated position on Spark
- **WHEN** on Spark 3.5 and on Spark 4 a query counts contractors with the filter `skills.value = 'go'`, and another filters a joined dataset's list the same way
- **THEN** each returns the count the same query returns on DuckDB, and neither fails

### Requirement: Re-ingest re-types TEXT list columns

When a stored column is `TEXT`, or is a Redshift `SUPER` column stored as JSON, and its live column is a native list, re-ingest SHALL change it to `datatype: ARRAY` with the live `element_type` and `db_type`, keeping every other stored attribute (description, label, meta) and keeping `allowed_aggregations` only as far as it names `count` and `count_distinct`. A stored `ARRAY` column's `element_type` SHALL NOT be overwritten, except a Snowflake or Redshift `UNKNOWN` being re-inferred.

Before saving such a re-type, re-ingest SHALL check every stored definition of the datasource that depends on the re-typed column — measures, derived columns and model filters of any model reaching it, transitively through derived columns, and saved queries (query-backed models) reading it — by planning it without execution against the models as stored and as re-typed. Each definition that plans before the re-type and fails after it SHALL be reported in the re-ingest result's `broken_dependents`, naming its model, its kind (`metric`, `field`, `filter` or `saved_query`), its name, the re-typed column and the error's type and message, and SHALL be emitted as a structured warning; a definition whose check could not run SHALL be reported as unchecked with the reason. The CLI and MCP ingest output SHALL list each broken dependant. Definitions that failed before the re-type SHALL NOT be reported. The re-type SHALL be saved whether or not dependants break, and the check SHALL leave the ingest's SQL client open and usable.

#### Scenario: Re-typing keeps metadata
- **WHEN** a stored model has `skills: TEXT` with a description, the live column is `VARCHAR[]`, and the datasource is re-ingested
- **THEN** `skills` is `datatype: ARRAY`, `element_type: TEXT`, and keeps its description

#### Scenario: Re-typing keeps only the count aggregation
- **WHEN** a stored `skills: TEXT` has `allowed_aggregations: [count, max]`, its live column is `VARCHAR[]`, and the datasource is re-ingested
- **THEN** `skills` is `datatype: ARRAY` with `allowed_aggregations: [count]`

#### Scenario: Re-typing keeps a distinct count
- **WHEN** a stored `skills: TEXT` has `allowed_aggregations: [count, count_distinct, min]`, its live column is `VARCHAR[]`, and the datasource is re-ingested
- **THEN** `skills` is `datatype: ARRAY` with `allowed_aggregations: [count, count_distinct]`

#### Scenario: A user's element type survives
- **WHEN** a stored `ARRAY` column has `element_type: TEXT` set by the user over a live `INTEGER[]` column, and the datasource is re-ingested
- **THEN** its `element_type` stays `TEXT`

#### Scenario: Dependants broken by the re-type are reported
- **WHEN** a stored model with `tags: TEXT` over a live `VARCHAR[]` column has the measure `nt` = `max(tags)` and a saved query filters `tags = 'go'`, and the datasource is re-ingested
- **THEN** `tags` is re-typed, and `broken_dependents` names the measure `nt` and the saved query, each with the list-type error, each also a warning, and listed by the CLI and MCP ingest output

#### Scenario: Raw-SQL definitions are checked but not reported
- **WHEN** the re-typed model has the derived column `first_tag` = `upper(tags)` and the model filter `tags = 'go'`
- **THEN** neither is reported, since neither plans differently after the re-type

#### Scenario: A dependant across a join
- **WHEN** a model joined to-one to the re-typed model has a measure `max(contractors.tags)`
- **THEN** that measure is reported on its own model

#### Scenario: A dependant that still works is not reported
- **WHEN** the re-typed model's measures `n_tagged` = `count(tags)` and `n_sets` = `count_distinct(tags)`, and a saved query groups by `tags`
- **THEN** none of them is reported

#### Scenario: A definition already broken is not reported
- **WHEN** a measure referencing `tags` failed to plan before the re-type for an unrelated reason
- **THEN** it is not reported

#### Scenario: A name mention that is no reference
- **WHEN** another model's derived column is `'tags'` (a string literal) or its own column is named `tags` without reaching the re-typed model
- **THEN** it is not checked or reported

#### Scenario: The ingest's client stays usable
- **WHEN** a re-ingest through a caller's client reports broken dependants
- **THEN** that client executes a statement afterwards

### Requirement: An sql-mode list column's element type is declared

An `sql`-mode model's `ARRAY` column without a declared `element_type` SHALL have `element_type: UNKNOWN`, whether the model is saved by a client or loaded from a store. A declared `element_type` SHALL be kept by every re-ingest, and an `UNKNOWN` one SHALL change only as the Snowflake untyped-array and Redshift `SUPER` re-inference allow.

#### Scenario: Undeclared element type
- **WHEN** an `sql`-mode model over DuckDB selects the `VARCHAR[]` column `skills` and declares it `datatype: ARRAY` without an `element_type`
- **THEN** `skills` is `datatype: ARRAY`, `element_type: UNKNOWN`, and `skills.value` as a dimension fails naming the opaque element type

#### Scenario: Undeclared element type in a stored model
- **WHEN** a store holds that `sql`-mode model without an `element_type` on `skills`, and it is loaded and saved again
- **THEN** it loads, `skills` is `element_type: UNKNOWN`, and the saved document carries `element_type: UNKNOWN`

#### Scenario: Declared element type
- **WHEN** the same model declares `skills` with `element_type: TEXT` and is re-ingested
- **THEN** `skills` keeps `element_type: TEXT` and `contains(skills, 'go')` runs

#### Scenario: An undeclared element type stays opaque on re-ingest
- **WHEN** the model with the undeclared `skills` over DuckDB `VARCHAR[]` is re-ingested
- **THEN** `skills` stays `element_type: UNKNOWN`

#### Scenario: Snowflake re-inference applies to sql-mode
- **WHEN** an `sql`-mode model over Snowflake declares `tags: ARRAY` without an `element_type`, its query selects an untyped `ARRAY` column whose element type is inferred as `INT`, and the datasource is re-ingested
- **THEN** `tags` is `element_type: INT`

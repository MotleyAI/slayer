# models/list-columns Specification

## Purpose
Defines list (array) columns as model metadata: the `ARRAY` type and its element type, ingestion of native list types, what a list column may and may not do, the non-NULL-element rule, re-typing on re-ingest, and how list columns are presented to agents.

## Requirements

### Requirement: The list type carries an element type

A column whose values are lists of scalars SHALL have `datatype: ARRAY` and an `element_type` naming the scalar type of its elements (`TEXT`, `INT`, `DOUBLE`, `BOOLEAN`, `DATE`, `TIMESTAMP`, or `UNKNOWN` for opaque elements such as nested lists or records). `element_type` SHALL be required when the type is `ARRAY` (except on an `sql`-mode model, see below), SHALL be rejected on any other type, and SHALL never be `ARRAY`. A column with `UNKNOWN` elements supports only NULL tests and `count`; every construct reading its elements or its element set — `length`, grouping, comparison, `IN`, `count_distinct` and `<field>.value` — SHALL fail with a typed error naming the opaque element type.

#### Scenario: Missing element type
- **WHEN** a table-backed model is saved with a column `datatype: ARRAY` and no `element_type`
- **THEN** the save fails with a typed error naming the column and `element_type`

#### Scenario: Element type on a scalar column
- **WHEN** a model is saved with a column `datatype: TEXT, element_type: INT`
- **THEN** the save fails with a typed error naming the column

#### Scenario: Opaque elements
- **WHEN** a column is `datatype: ARRAY, element_type: UNKNOWN` and queries use, in turn, the filter `col IS NULL` with the measure `count(col)`, the dimension `length(col)`, `col` as a dimension of a grouping query, and `col.value` as a dimension
- **THEN** the first query runs, and each of the others fails with a typed error naming the opaque element type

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

### Requirement: Snowflake untyped arrays get an inferred element type

For a Snowflake `ARRAY` without a declared element type, ingestion SHALL infer `element_type` from the stored elements with one query per such column: a single scalar family maps to its type, mixed scalar families to `TEXT`, and objects, nested arrays or no non-NULL elements to `UNKNOWN`. A re-ingest SHALL re-infer only while the stored `element_type` is `UNKNOWN`. A structured `ARRAY(T)` SHALL use `T` without a query.

#### Scenario: Integer elements
- **WHEN** an untyped Snowflake `ARRAY` column holds only integers and is ingested
- **THEN** its `element_type` is `INT`

#### Scenario: Mixed scalar elements
- **WHEN** an untyped Snowflake `ARRAY` column holds strings and integers
- **THEN** its `element_type` is `TEXT`

#### Scenario: Object elements
- **WHEN** an untyped Snowflake `ARRAY` column holds objects
- **THEN** its `element_type` is `UNKNOWN`

#### Scenario: Structured array
- **WHEN** a Snowflake `ARRAY(VARCHAR)` column is ingested
- **THEN** its `element_type` is `TEXT` and no inference query runs

### Requirement: A list's elements are its non-NULL elements

Every list construct — list functions, element access, sampling and `collect` — SHALL treat a list's elements as its non-NULL elements. A NULL list is distinct from an empty list.

#### Scenario: NULL element is not an element
- **WHEN** a row's `skills` is `['sql', NULL]`
- **THEN** `length(skills)` is 1, `contains(skills, 'go')` is FALSE, and the row contributes one `skills.value` row, `'sql'`

### Requirement: A whole list groups and compares as its element set

A whole list's value for equality SHALL be its **element set**: its distinct non-NULL elements, sorted ascending as `collect` sorts them. A NULL list SHALL stay NULL, and a list holding only NULL elements SHALL equal `[]`. A query that groups (it has measures, or `distinct_dimension_values` is true) SHALL accept a list-valued dimension, whether it names the column or is an expression, form its cells by element-set equality and show each cell's element set; NULL lists SHALL form one cell of their own. A raw-rows query (`distinct_dimension_values: false`) SHALL project each record's list as stored, order and repeats kept. A list SHALL be accepted as a grain member wherever a group key is, including `partition_by=`. `=`, `<>`, `IS DISTINCT FROM`, `IS NOT DISTINCT FROM` and `IN` between two lists SHALL compare element sets, the lists' element types belonging to one type family as for `contains_any`; `L IN (M1, M2)` SHALL equal `L = M1 OR L = M2`. A list SHALL NOT be compared with a scalar, SHALL NOT be an operand of `<`, `<=`, `>`, `>=` or `BETWEEN`, and SHALL NOT be an `order` key. `IS NULL` / `IS NOT NULL` SHALL be accepted. The aggregations over a list-valued source SHALL be `count`, which counts non-NULL lists, and `count_distinct`, which counts distinct element sets of non-NULL lists; every other built-in aggregation, `collect` and every custom aggregation over a list-valued source SHALL be rejected — whether the source is a column or an expression. `allowed_aggregations` on a list column naming anything but `count` and `count_distinct` SHALL fail at save time. A query that groups by a list-valued dimension, or measures `count_distinct` over a list, SHALL carry a structured warning saying the operation reads whole lists as sets and naming the element alternative `<list>.value`. Each rejection SHALL be a typed error naming its remedy.

The scenarios use `contractors` with `skills ARRAY<TEXT>`: Ann `['go', 'sql', 'go']`, Bob `['sql', NULL]`, Cid `[]`, Dee NULL, Eve `['go']`, Fay `['sql', 'go']`, Gil `[NULL]`.

#### Scenario: List as a dimension
- **WHEN** a query on `contractors` has the dimension `skills` and the measure `count(*)`
- **THEN** it returns `['go', 'sql']` 2 (Ann, Fay), `['sql']` 1, `[]` 2 (Cid, Gil), `['go']` 1 and NULL 1, and the response carries a warning naming `skills.value`

#### Scenario: List projected per record
- **WHEN** a query on `contractors` has the dimensions `id` and `skills` and `distinct_dimension_values: false`
- **THEN** it returns one row per contractor with that contractor's list as stored — Ann's as `['go', 'sql', 'go']` — and NULL for a NULL list

#### Scenario: List-valued expression projected per record
- **WHEN** a raw-rows query has a computed dimension whose expression is the list column `skills`, and a grouping query has the same computed dimension and the measure `count(*)`
- **THEN** the raw-rows query returns each contractor's list as stored, and the grouping query returns the cells of the scenario "List as a dimension"

#### Scenario: A list as a partition key
- **WHEN** a query on `contractors` has the dimensions `id` and `skills` and the measure `count(*, partition_by=skills)`
- **THEN** Ann and Fay each carry 2, Cid and Gil each carry 2, and Bob, Dee and Eve each carry 1

#### Scenario: Ordering by a list
- **WHEN** a raw-rows query on `contractors` orders by `skills`
- **THEN** it fails with a typed error naming the list type

#### Scenario: Comparing two lists
- **WHEN** queries measure `count(*)` with the filters `skills = ['sql', 'go']`, `skills <> ['go']` and `skills IS NOT DISTINCT FROM []` in turn
- **THEN** they return 2 (Ann, Fay), 5 (Ann, Bob, Cid, Fay, Gil) and 2 (Cid, Gil)

#### Scenario: A list in a list of lists
- **WHEN** a query measures `count(*)` with the filter `skills IN (['go'], ['sql'])`
- **THEN** it returns 2 (Bob, Eve), and with `NOT IN` it returns 4 (Ann, Cid, Fay, Gil)

#### Scenario: Comparing a list
- **WHEN** a filter is `skills = 'go'` or `skills IN ('go', 'sql')`
- **THEN** it fails with a typed error naming `contains` / `contains_any`

#### Scenario: Ordering comparisons on lists
- **WHEN** a filter is `skills < ['go']` or `skills BETWEEN ['a'] AND ['z']`
- **THEN** it fails with a typed error naming the list type

#### Scenario: Lists of different element types
- **WHEN** a filter is `skills = [DATE '2025-01-01']`
- **THEN** it fails with a typed error naming `TEXT` and `DATE`

#### Scenario: Distinct count of a list
- **WHEN** a measure is `count_distinct(skills)`
- **THEN** it returns 4 (`['go', 'sql']`, `['sql']`, `[]`, `['go']`), and the response carries a warning naming `count_distinct(skills.value)`

#### Scenario: Counting lists
- **WHEN** a measure is `count(skills)` over rows holding `['go']`, `[]` and NULL
- **THEN** it returns 2

#### Scenario: Custom aggregation over a list
- **WHEN** a model's custom aggregation `my_agg` is applied as `my_agg(skills)`
- **THEN** the query fails with a typed error naming the list type

#### Scenario: Aggregating a collected list
- **WHEN** a measure is `min(collect(team))`
- **THEN** it fails with a typed error naming the list type

#### Scenario: Save-time allowed aggregations
- **WHEN** a model is saved with a list column whose `allowed_aggregations` is `[sum]`, and another with `[count, count_distinct]`
- **THEN** the first save fails with a typed error naming the column, and the second succeeds

#### Scenario: NULL test
- **WHEN** a filter is `skills IS NULL`
- **THEN** it keeps exactly the rows whose list is NULL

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

### Requirement: Agents see list columns and their operations

`inspect` of a model or column, `search` column hits and `datasets_summary` SHALL render a list column's type as `ARRAY<element type>`, its element samples when profiled, and the operations it supports: `contains`, `contains_all` / `contains_any`, element access through `<field>.value`, and grouping and comparison as a set. The JSON rendering SHALL carry `element_type`.

#### Scenario: Rendered list column
- **WHEN** `inspect` of the model `contractors` renders it at `compact=False` with a profiled `skills` column
- **THEN** the rendering shows `ARRAY<TEXT>`, the sampled elements, names `contains`, `contains_all` and `skills.value`, and says the list groups and compares as a set

### Requirement: Snowflake JSON reads on arrays keep working

`json_value` SHALL accept a list column whose `db_type` is a JSON-family type, so that a Snowflake `ARRAY` remains readable as JSON.

#### Scenario: Reading an array element as JSON
- **WHEN** a Snowflake `ARRAY` column `tags` is queried with the dimension `json_value(tags, '$[0]')`
- **THEN** the query renders the Snowflake JSON read of the first element

### Requirement: BigQuery and ClickHouse read a NULL list as empty

On BigQuery, which stores a NULL list as an empty one, and on ClickHouse, which has no NULL list, a list that is NULL — stored, or absent across an outer join — SHALL read as `[]` in grouping, comparison, `length` and distinct counting.

#### Scenario: Absent list on ClickHouse
- **WHEN** on ClickHouse `assignments` joins `contractors` to-one, one assignment's contractor is missing, and a query on `assignments` has the dimension `contractors.skills` and the measure `count(*)`
- **THEN** that assignment is counted in the `[]` cell, together with the assignments of contractors whose list is empty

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

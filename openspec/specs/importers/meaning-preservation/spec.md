# importers/meaning-preservation Specification

## Purpose
Rules every importer (Cube, dbt, OSI) obeys so an imported model reads each source construct with the source's meaning — up to SLayer's documented NULL conventions — and reports anything it cannot carry.

Scenarios below use a table `orders(id, status, state, amount, tags)` with rows `(1, 'paid', 'open', 10, ['a', 'b'])`, `(2, 'paid', 'paid', 20, ['b'])` and `(3, 'open', 'x', 5, NULL)`, `tags` a list of text.

## Requirements

### Requirement: Physical references read the physical column

Every column reference an importer takes from the source's own SQL (a reference to a column of the source table, as opposed to a reference to a source-defined member) SHALL read that physical column in the imported model, whatever fields the model declares, including when a different field of the model holds the physical column's name (a derived, filtered or renamed field); the shared name SHALL keep its own definition. Resolution SHALL NOT depend on the order in which the source declares its members. References inside nested scopes (subqueries, CTEs, `UNION` branches) SHALL be left as written, and the rest of the source's SQL text SHALL be kept verbatim, apart from the identifier folding of "Imported SQL reads with the source's identifier folding". A reference to a physical column that is absent, ambiguous or of undecidable case SHALL keep its existing verdicts in this capability.

#### Scenario: A renamed dimension holding a physical name
- **WHEN** a Cube cube over `orders` declares dimension `status` with `sql: {CUBE}.state` and dimension `status_upper` with `sql: UPPER({CUBE}.status)`
- **THEN** grouping by `status` returns `open`, `paid` and `x`, and `status_upper` returns `PAID`, `PAID` and `OPEN` for ids 1, 2 and 3

#### Scenario: The same collision in dbt
- **WHEN** a dbt semantic model over `orders` declares dimension `status` with `expr: state` and measure `paid_cnt` with `agg: sum` and `expr: CASE WHEN status = 'paid' THEN 1 ELSE 0 END`
- **THEN** `paid_cnt` imports and returns 2

#### Scenario: The same collision in OSI
- **WHEN** an OSI dataset over `orders` declares field `status: state` and field `status_upper: UPPER(status)`
- **THEN** `status_upper` imports and returns `PAID`, `PAID` and `OPEN` for ids 1, 2 and 3

#### Scenario: Declaration order does not matter
- **WHEN** the Cube cube above declares `status_upper` before `status`
- **THEN** both import with the same values

#### Scenario: Nested scopes are left alone
- **WHEN** a Cube dimension `min_amount` is `(SELECT MIN(amount) FROM orders)` and the cube also declares dimension `amount` with `sql: {CUBE}.amount * 2`
- **THEN** `min_amount` imports with the subquery kept as written and returns 5 on every row

### Requirement: A filtered helper never masks its source column

A column an importer creates to carry a row filter for one measure SHALL NOT take the name of the physical column it reads, and SHALL NOT be reused by an unfiltered reference. Two measures over the same expression with different filters SHALL get different helpers; the same expression with the same filter SHALL share one.

#### Scenario: Filtered measure next to a plain reference
- **WHEN** a Cube cube over `orders` declares measure `paid_amount` (`sum`, `sql: {CUBE}.amount`, filter `{CUBE}.status = 'paid'`) and dimension `amount_x2` with `sql: {CUBE}.amount * 2`
- **THEN** `paid_amount` returns 30 and `amount_x2` returns 20, 40 and 10

### Requirement: Identifier matching follows the source dialect

A quoted physical identifier SHALL match a column exactly; an unquoted one SHALL match using the datasource dialect's identifier folding. A reference that matches more than one column SHALL drop the construct holding it, with a report naming the reference; this includes a reference that matches one live column by its folded spelling and another by its exact spelling. Emitted SQL SHALL keep the source's quoting.

#### Scenario: Case-only ambiguity
- **WHEN** a dbt model declares dimensions `s_lower` (`expr: status`) and `s_upper` (`expr: '"Status"'`) over two distinct physical columns, a dimension `s_len` with `expr: LENGTH(Status)`, and the datasource dialect folds unquoted identifiers case-insensitively
- **THEN** `s_len` is dropped and the report names `Status` as ambiguous

#### Scenario: Folded and exact live spellings on Snowflake
- **WHEN** a Snowflake table has columns `FOO` and `"foo"`, and a cube dimension reads `{CUBE}.foo`
- **THEN** the dimension is dropped and the report names `foo` as ambiguous

### Requirement: Column types come from the database first

When the import's datasource is configured and reachable, each imported column's type SHALL be the type the database reports: a base column's type from the live table (a list column as a list with its element type), an expression column's type from a type probe (a list result with element type `UNKNOWN`). A source's table name SHALL name the table the source means — quoted, unquoted mixed-case (read per "Imported SQL reads with the source's identifier folding"), reserved-word, schema- and catalog-qualified names alike — and a source's own SQL SHALL be a read-only query. When the database cannot report a type — including a source SQL or expression the importer cannot read as SQL, or a source SQL that is not a read-only query — the importer SHALL use, in order: the source's declared type; the numeric type a `sum` or `avg` implies (`sum_boolean` → integer); `TEXT` for a column only counted. A column with no type from any of these that a `min`, `max` or other order-dependent aggregation reads SHALL drop that measure with a report telling the user to re-import against a reachable datasource or declare the type. A declared type the database contradicts SHALL be reported for information.

#### Scenario: List measure source typed from the database
- **WHEN** a Cube measure `tag_cnt` is `count` over `{CUBE}.tags` and the datasource is reachable
- **THEN** the column `tag_cnt` reads is a list of text, and `validate_datasets` proposes no deletion for the model

#### Scenario: Offline count source
- **WHEN** the same cube is imported with the datasource not configured
- **THEN** `tag_cnt` imports reading a `TEXT` column and the report holds one informational entry saying types were not checked against the database, naming the reason

#### Scenario: Offline min over an untyped source
- **WHEN** a Cube measure `latest` is `max` over `{CUBE}.created_at`, no dimension reads `created_at`, and the datasource is not configured
- **THEN** `latest` is dropped and the report says to re-import against a reachable datasource or declare the type

#### Scenario: Declared type contradicted by the database
- **WHEN** a dbt column declares `data_type: text` and the live column is an integer
- **THEN** the column is typed `INT` and the report holds an informational entry naming the column

#### Scenario: Mixed-case schema-qualified table
- **WHEN** a cube's `sql_table` is `"Sales"."Order Items"`, a live table with an integer column `qty` and a timestamp column `placed_at`, and the datasource is reachable
- **THEN** `qty` is typed `INT` and `placed_at` `TIMESTAMP` from the live table, and the report holds no entry saying types were not checked

#### Scenario: Reserved-word table name
- **WHEN** a dbt model or cube reads a live table named `order` (bare in the source) with an integer column `amount`, and the datasource is reachable
- **THEN** `amount` is typed `INT` from the live table

#### Scenario: Catalog-qualified table
- **WHEN** a cube's `sql_table` is `analytics.sales.orders` on a datasource that reaches catalog `analytics`, and `orders` has an integer column `qty`
- **THEN** `qty` is typed `INT` from the live table

#### Scenario: Quoted name containing a dot
- **WHEN** a cube's `sql_table` is `"sales.v2".orders`, naming table `orders` in the schema `sales.v2`
- **THEN** the columns are typed from that table, not from a schema `sales` or a table `v2`

#### Scenario: Expression probe over a quoted source
- **WHEN** a dbt dimension's `expr` is `qty * 2` over a model whose source is a mixed-case or reserved-word table, or SQL selecting from one, and the datasource is reachable
- **THEN** the dimension is typed from the probe — `INT` where the driver names the type, else the numeric type its type category gives — never from the offline fallback

#### Scenario: Source SQL the importer cannot read
- **WHEN** a dbt model's SQL, with refs inlined, is text the importer cannot read as a query, or is not a read-only query
- **THEN** the import completes, its columns fall back per this requirement, and the report holds an informational entry saying types were not checked against the database, naming the reason

### Requirement: Aggregations SLayer refuses over a type are dropped at import

A source measure whose aggregation SLayer does not accept over its input's type (for example `count_distinct`, `min`, `max`, `sum` or `avg` over a list) SHALL be dropped at import with a report naming the measure and the type, rather than imported to fail at query time. `count` over a list SHALL import.

#### Scenario: count_distinct over a list
- **WHEN** a Cube measure is `count_distinct` over `{CUBE}.tags` and the datasource is reachable
- **THEN** the measure is dropped and the report names it and the list type

### Requirement: Untranslatable measures are dropped with a report

An imported measure whose aggregation reads a name that is neither a column of its model nor a resolvable join path SHALL be dropped at import with a report naming the measure and the reference, for every importer.

#### Scenario: Aggregation over an unknown name
- **WHEN** a Cube calculated measure is `SUM({missing_member})` and the cube declares no member `missing_member`
- **THEN** the measure is dropped and the report names it and `missing_member`

### Requirement: Every importer is checked against the source's numbers

For each importer there SHALL be a fixture holding every known ambiguous form (physical/logical collisions in each surface, self-named transforms, filtered helpers, same-model dotted references, raw SQL aggregates, list columns and list functions) whose import, executed on DuckDB, returns the numbers the source system defines; each refusal SHALL appear in the import report.

#### Scenario: The meaning-preservation fixtures
- **WHEN** the Cube, dbt and OSI fixtures are imported and their measures and dimensions are queried on DuckDB
- **THEN** every value equals the source's expected value and every refused construct has a report entry

### Requirement: Imported SQL reads with the source's identifier folding

Each importer SHALL read every unquoted identifier of the source's physical SQL — table names, source queries, member, field, entity and join expressions, FILTER_PARAMS bodies — with the identifier folding of the datasource's database, and store it in a spelling SLayer reads as the same name. On a dialect that folds unquoted identifiers (Postgres, Redshift, Snowflake, Oracle) an unquoted identifier holding an upper-case letter SHALL be stored lowercased (on Postgres its ASCII letters only); on every other dialect it SHALL be stored as written. Quoted identifiers, logical references (Cube member and cube references, dbt Jinja, OSI metric references and references to another dataset's fields), string literals, comments and the rest of the text SHALL be stored byte-identical. Names local to the SQL (CTE names, table and column aliases) SHALL be folded alike at their declaration and at every use. A dbt member without an `expr` SHALL read the physical column its name folds to and keep its name.

#### Scenario: Unquoted mixed-case table on Postgres
- **WHEN** a Postgres datasource holds `"Sales"."OrderItems"` with an integer `qty` and the row `(4)`, and `sales.orderitems` with a text `qty` and the row `('t')`, and a Cube cube's `sql_table` is `Sales.OrderItems` with dimension `qty`
- **THEN** `qty` is typed `TEXT` and grouping by `qty` returns `t`

#### Scenario: Quoted mixed-case table on Postgres
- **WHEN** the same cube's `sql_table` is `"Sales"."OrderItems"`
- **THEN** `qty` is typed `INT` and grouping by `qty` returns `4`

#### Scenario: The same two tables through dbt and OSI
- **WHEN** a dbt semantic model's SQL is `SELECT qty FROM Sales.OrderItems`, or an OSI dataset's `source` is `Sales.OrderItems`, over the same datasource
- **THEN** `qty` is typed `TEXT` and returns `t`; with `"Sales"."OrderItems"` written instead it is typed `INT` (the dbt SQL source: the numeric type its type category gives) and returns `4`

#### Scenario: Mixed-case column on Postgres
- **WHEN** on Postgres a Cube dimension `amount` has `sql: {CUBE}.OrderAmount` and a measure `total` sums `{CUBE}.OrderAmount`
- **THEN** both read the physical column `orderamount`

#### Scenario: Snowflake
- **WHEN** on a Snowflake datasource a cube's `sql_table` is `Sales.OrderItems` with dimension `amount` over `{CUBE}.OrderAmount`
- **THEN** the SQL SLayer generates for a query on `amount` reads the table `sales.orderitems` and the column `orderamount`, both unquoted

#### Scenario: A dialect that does not fold
- **WHEN** the cube above is imported over DuckDB
- **THEN** its `sql_table` and column SQL are stored as written

#### Scenario: Quoted names, literals, comments and logical references kept
- **WHEN** on Postgres a cube dimension's SQL is `CONCAT({CUBE}."Status", 'Paid', {CUBE}.Region) -- Note`
- **THEN** the stored SQL keeps `"Status"`, `'Paid'` and `-- Note` as written and reads the physical column `region`

#### Scenario: Names local to a source query
- **WHEN** on Postgres a cube's `sql` is `WITH Recent AS (SELECT Qty AS Total FROM Sales.OrderItems) SELECT Total FROM Recent ORDER BY Total`
- **THEN** the model reads `sales.orderitems` and exposes the column `total`

#### Scenario: dbt member without an expr
- **WHEN** on Postgres a dbt dimension `OrderDate` declares no `expr`
- **THEN** the imported column is named `OrderDate` and reads the physical column `orderdate`

#### Scenario: OSI reference to another dataset's field
- **WHEN** on Postgres an OSI field expression of dataset `orders` is `UPPER(Customers.Region)`, where `Customers` is another dataset with field `Region`
- **THEN** the reference resolves to field `Region` of `Customers`

### Requirement: An import whose identifier case cannot be determined is refused

When a Cube or dbt import has no datasource dialect (its datasource is not configured) and its physical SQL holds an unquoted identifier with an upper-case letter, or a dbt relation name part with an upper-case letter that the quoting policy leaves unquoted or undetermined, the import SHALL be refused before any model is produced or saved, with an error listing those identifiers and saying to configure the datasource (it need not be reachable) or to quote the names. An import whose physical identifiers are all lowercase or quoted SHALL import without a dialect as before.

#### Scenario: Offline mixed-case Cube
- **WHEN** `slayer import-cube` runs with a datasource that is not configured and a cube whose `sql_table` is `Sales.OrderItems`
- **THEN** the command fails without a traceback, names `Sales` and `OrderItems`, and saves no model

#### Scenario: Offline lowercase Cube
- **WHEN** the same import runs with `sql_table: sales.orderitems` and lowercase member SQL
- **THEN** the models import as before

#### Scenario: Configured but unreachable datasource
- **WHEN** the datasource is a configured Postgres datasource that cannot be reached and the cube's `sql_table` is `Sales.OrderItems`
- **THEN** the cube imports with `sql_table` `sales.orderitems`, and the report holds the informational entry saying types were not checked

### Requirement: An unparseable fragment that may need folding is dropped

On a dialect that folds unquoted identifiers, a physical SQL fragment the importer cannot parse that holds an unquoted word with an upper-case letter SHALL drop the construct holding it — the member, or the whole model when it is the model's source query or table name — with a report naming the fragment and saying its identifiers could not be read with the source's meaning.

#### Scenario: Unparseable mixed-case dimension
- **WHEN** on Postgres a cube dimension `doubled` has `sql: {CUBE}.Amount +* 2`
- **THEN** `doubled` is dropped with a report naming its SQL, and the rest of the cube imports

### Requirement: Self-named transforms import with the source's meaning

A source dimension or field whose definition transforms the physical column of its own name SHALL import in every importer, reading that physical column, with no report.

#### Scenario: Cube self-named dimension
- **WHEN** a Cube cube over `orders` declares dimension `status` with `sql: UPPER({CUBE}.status)`
- **THEN** grouping by `status` returns `PAID` for 2 rows and `OPEN` for 1

#### Scenario: dbt self-named dimension
- **WHEN** a dbt semantic model over `orders` declares dimension `status` with `expr: UPPER(status)`
- **THEN** grouping by `status` returns `PAID` for 2 rows and `OPEN` for 1

#### Scenario: OSI self-named field
- **WHEN** an OSI dataset over `orders` declares field `status: UPPER(status)`
- **THEN** grouping by `status` returns `PAID` for 2 rows and `OPEN` for 1

### Requirement: One hidden reader per physical column

When an importer needs a field to read a physical column and no unfiltered field reads it bare (a physical reader, `models/field-expressions` › A physical reader is a bare source column without a filter), it SHALL add one hidden field reading that column, and every surface of the import (dimensions, measures, filters, relationship keys, other cubes' references) SHALL reuse it. Physical columns SHALL be told apart by their exact spelling under the source's quoting and case rules. The hidden field SHALL be named `<column>_raw`, else `<column>_raw_2`, `<column>_raw_3` and so on, taking the first name free of the dataset's other fields, independent of the order members are declared or visited. Importing the same source twice SHALL produce the same datasets.

#### Scenario: A taken name gets the next suffix
- **WHEN** a Cube cube over `orders` declares dimension `status_raw` with `sql: {CUBE}.state`, dimension `status` with `sql: {CUBE}.state`, and a join keyed on `{CUBE}.status`
- **THEN** the join is keyed on a hidden field `status_raw_2` reading the physical `status`, and grouping by `status_raw` returns `open`, `paid` and `x`

#### Scenario: One helper serves every surface
- **WHEN** a cube's join key and one of another cube's dimensions both read the physical `status` of `orders`, whose dimension `status` is `UPPER({CUBE}.status)`
- **THEN** `orders` gains exactly one hidden field reading `status`, used by both

#### Scenario: Re-import is stable
- **WHEN** the same Cube project is imported twice
- **THEN** both imports produce identical datasets

### Requirement: DISTINCT and percentile aggregates import with their meaning
Every importer reading aggregate SQL (Cube measures, dbt measure expressions, Ossie dialect entries) SHALL import
`SUM(DISTINCT x)` as `sum_distinct(x)`, `AVG(DISTINCT x)` as `avg_distinct(x)`, `MIN(DISTINCT x)` and
`MAX(DISTINCT x)` as `min(x)` and `max(x)`, `PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY x)` as
`percentile_disc(x, p=p)`, and `APPROX_PERCENTILE(x, p)` as `percentile_approx(x, p=p)`, each with an optional
`FILTER (WHERE …)`. It SHALL import `ARRAY_AGG(x)`, `ARRAY_AGG(DISTINCT x)` and either with an `ORDER BY` of keys, each
with an optional direction and `NULLS` placement, as the SQL aggregate `ARRAY_AGG` of the same form
(`aggregations/array-agg`), with an optional `FILTER (WHERE …)`, never as `collect`. On a datasource whose database's own
`ARRAY_AGG` drops NULL inputs (Snowflake), a source `ARRAY_AGG(DISTINCT x)` that is unordered or ordered ascending by
`x` SHALL import as `collect(x)`, and every other `ARRAY_AGG` form SHALL be dropped with a report naming that
difference. An imported `ORDER BY` key without a `NULLS` clause SHALL carry the source database's own NULL placement
explicitly. An approximate percentile whose arguments are not one value and one fraction literal in [0, 1] — an
accuracy or weight argument, or a bucket count such as BigQuery's `APPROX_QUANTILES(x, n)` — SHALL be dropped with a
report, as SHALL a DISTINCT over several operands, a DISTINCT in any other aggregate, a percentile fraction that is
not a numeric literal in [0, 1], an `ARRAY_AGG` over several operands or with any other modifier (`IGNORE NULLS`, a
`LIMIT`, a DISTINCT ordered by a key other than its argument), and an `ARRAY_AGG` on a datasource where it fails at
plan time (`aggregations/array-agg` › ARRAY_AGG runs where the database can hold its value).

#### Scenario: Cube DISTINCT sum
- **WHEN** a Cube calculated measure is `SUM(DISTINCT {CUBE}.qty)`
- **THEN** it imports as `sum_distinct(qty)` and returns the same value as the source

#### Scenario: Discrete percentile
- **WHEN** a Cube calculated measure is `PERCENTILE_DISC(0.9) WITHIN GROUP (ORDER BY {CUBE}.amount)`
- **THEN** it imports as `percentile_disc(amount, p=0.9)`

#### Scenario: Approximate percentile on Trino and Snowflake
- **WHEN** a measure's SQL on a Trino and on a Snowflake datasource is `APPROX_PERCENTILE(amount, 0.5)`
- **THEN** each imports as `percentile_approx(amount, p=0.5)`

#### Scenario: Bucketed approximate quantiles are dropped
- **WHEN** a measure's SQL on a BigQuery datasource is `APPROX_QUANTILES(amount, 100)[OFFSET(50)]`
- **THEN** the measure is dropped with a report naming it

#### Scenario: Unsupported DISTINCT stays dropped
- **WHEN** a measure's SQL is `STDDEV(DISTINCT amount)` or `COUNT(DISTINCT a, b)`
- **THEN** the measure is dropped with a report naming it and the construct

#### Scenario: ARRAY_AGG imports as itself
- **WHEN** Cube calculated measures on a DuckDB datasource are `ARRAY_AGG({CUBE}.status)`, `ARRAY_AGG(DISTINCT {CUBE}.status)` and `ARRAY_AGG({CUBE}.status ORDER BY {CUBE}.placed DESC)`
- **THEN** each imports as the same `ARRAY_AGG` form over `status`, and returns the source's value, NULL elements included

#### Scenario: Snowflake's NULL-dropping ARRAY_AGG keeps its meaning
- **WHEN** Cube calculated measures on a Snowflake datasource are `ARRAY_AGG(DISTINCT {CUBE}.status)` and `ARRAY_AGG({CUBE}.status)`
- **THEN** the first imports as `collect(status)` and the second is dropped with a report naming Snowflake's dropping of NULL inputs

#### Scenario: Imported ORDER BY keeps the source's NULL placement
- **WHEN** a Cube calculated measure on a DuckDB datasource is `ARRAY_AGG({CUBE}.status ORDER BY {CUBE}.status DESC)`
- **THEN** it imports with `NULLS LAST` on that key, and returns the source's value, with its NULL element last

#### Scenario: Unsupported ARRAY_AGG is dropped
- **WHEN** a measure's SQL is `ARRAY_AGG(status IGNORE NULLS)`, or `ARRAY_AGG(DISTINCT status)` on a ClickHouse datasource
- **THEN** the measure is dropped with a report naming it and the construct

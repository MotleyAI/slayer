# models/schema-drift Specification

## Purpose
Query-time schema-drift attribution: when a query fails, decide whether drift in the models the failed statement read explains it, cheaply and without blaming models the statement never read.

## Requirements

### Requirement: Attribution is scoped to the read set
When a data or EXPLAIN query fails, the system SHALL attribute the failure to schema drift only on evidence about the models whose relations the executed statement contains (the read set), across every stage, producer and semi-join it renders and excluding stages pruned from the final statement. A spliced query-backed model SHALL count as read when its stages are in the final statement. Drift on a model outside the read set SHALL NOT turn the failure into a `SchemaDriftError`. A drift entry restating the query failure itself (`invalid_sql`) SHALL NOT count as evidence, including as a whole-model drop of a read model.

#### Scenario: Drift in a read model wraps the failure
- **WHEN** a query reading `orders` and joining `customers` fails and the live `customers` table was dropped
- **THEN** the query raises `SchemaDriftError` whose `to_delete` names `customers`, with the database error as its cause

#### Scenario: Drift only in an unread model of the same join component does not wrap
- **WHEN** `orders` joins `customers` and `products`, a query reading only `orders` and `customers` fails for a reason unrelated to drift, and a column of the live `products` table was dropped
- **THEN** the original database error propagates, not `SchemaDriftError`

#### Scenario: Single-stage and multi-stage statements attribute alike
- **WHEN** the dropped table is read by a single-stage query, by a stage of a multi-stage query, by a cross-model producer, or by a filter semi-join, and the query fails
- **THEN** each query raises `SchemaDriftError` naming the model over the dropped table

#### Scenario: A pruned stage is not read
- **WHEN** a multi-stage query declares a stage whose relation the final statement does not use, that stage's model has drift, and the query fails for an unrelated reason
- **THEN** the original database error propagates, not `SchemaDriftError`

#### Scenario: A query-backed source is read through its stages
- **WHEN** a query over a query-backed model fails and a base model its stages read has a dropped column the stages use
- **THEN** the query raises `SchemaDriftError` naming that base model

#### Scenario: An invalid sql model is no evidence
- **WHEN** a query reading an `sql` model fails and the model's only drift entry is its own `invalid_sql` whole-model drop
- **THEN** the original database error propagates, not `SchemaDriftError`

### Requirement: The drift payload names the blamed models
`SchemaDriftError.datasets` (the REST 422 `schema_drift` body's `datasets`) SHALL list, sorted and without duplicates, exactly the models named by its `to_delete` entries.

#### Scenario: Only drifted read models are listed
- **WHEN** a query reads `orders` and `customers`, only the live `customers` table has drift that does not cascade to `orders`, and the query fails
- **THEN** `SchemaDriftError.datasets` is `["customers"]`

### Requirement: Attribution inspects only read models
Attribution SHALL introspect only the live objects of read `sql_table` models, trial-execute only read `sql` models, and run the SQLite affinity probe only on read models, resolving each model's table exactly as full validation does. Explicit validation (`validate_datasets`, ingest validation, `validate-datasets --force-clean`) SHALL remain whole-datasource.

#### Scenario: Unread tables are not introspected
- **WHEN** a datasource holds ten tables and a failing query reads one of them
- **THEN** attribution introspects the columns, keys and foreign keys of that one table only

#### Scenario: Unread sql models are not trial-executed
- **WHEN** a datasource holds several `sql` models and a failing query reads none of them
- **THEN** attribution trial-executes no `sql` model

#### Scenario: Explicit validation stays whole-datasource
- **WHEN** `validate_datasets` is called for a datasource
- **THEN** it reports drift on every model of that datasource, as before

#### Scenario: Explicit validation of an unreachable datasource reports no sql drift
- **WHEN** `validate_datasets` is called for a datasource that cannot be connected to
- **THEN** it raises the connection error instead of reporting its `sql` models as dropped

### Requirement: Attribution reuses live-schema facts for a bounded time
Attribution SHALL reuse the live-schema facts it gathered for a datasource (schema listings, table metadata, `sql`-model trial results, and an "introspection unavailable" outcome) for at most 60 seconds from when they were first gathered, sharing them between concurrent failures. Verdicts SHALL be recomputed from the current persisted models on every failure. A cached listing's absence of a table SHALL be trusted only for tables that listing was taken to look for; otherwise the listing SHALL be re-taken. Explicit validation SHALL NOT use reused facts.

#### Scenario: Repeated failures reuse the snapshot
- **WHEN** the same failing query runs five times within 60 seconds
- **THEN** the datasource's schemas are listed once and each read table is introspected once

#### Scenario: Concurrent failures share one snapshot
- **WHEN** several queries reading the same table fail concurrently on one datasource
- **THEN** that table is introspected once

#### Scenario: Facts expire
- **WHEN** a query fails, more than 60 seconds pass, and it fails again
- **THEN** the second failure gathers the live facts afresh

#### Scenario: Unavailable introspection is reused as no verdict
- **WHEN** the datasource's schemas cannot be listed and a query fails twice within 60 seconds
- **THEN** both failures propagate the original database error and schema listing is attempted once

#### Scenario: An unreachable datasource is reused as no verdict
- **WHEN** the datasource cannot be connected to and queries reading its `sql_table` or `sql` models fail twice within 60 seconds
- **THEN** both failures propagate the original database error and the connection is attempted once

#### Scenario: A model edit within the window is honoured
- **WHEN** a query fails, then within 60 seconds the model is edited to drop the column the live table lost, and a different query on the model fails
- **THEN** attribution judges the edited model and does not blame the removed column

#### Scenario: A newly created table is not reported dropped
- **WHEN** a query fails, then within 60 seconds a new table is created and a model is re-pointed at it, and a query reading that model fails
- **THEN** attribution re-lists the schema and does not report the model's table as dropped

#### Scenario: A dropped table's absence is reused
- **WHEN** a read table is dropped and queries reading it fail three times within 60 seconds
- **THEN** each failure raises `SchemaDriftError` and the schemas are listed once

#### Scenario: Explicit validation reads live
- **WHEN** a failed query cached live facts and `validate_datasets` is then called within 60 seconds
- **THEN** `validate_datasets` introspects the live schema afresh

### Requirement: Attribution uses the query's resolved datasource
Attribution SHALL validate only against the datasource the failed statement executed on, including when the source model declares no `data_source`.

#### Scenario: Only the executing datasource is validated
- **WHEN** a query fails and two other datasources are configured, one of them named by the source model
- **THEN** attribution introspects only the datasource the query ran on

### Requirement: An unreadable live table is no drift evidence
Validation, explicit and query-time, SHALL NOT report a model as drifted when its table is present in the schema listing but its metadata could not be read; such a model SHALL get no verdict.

#### Scenario: A listed table that fails to introspect is not reported dropped
- **WHEN** a datasource's tables `a` and `b` are listed, reading `b`'s metadata fails while `a` succeeds, and `validate_datasets` runs
- **THEN** no entry names `b`'s model

### Requirement: A join drop addresses exactly one edge
Explicit validation SHALL report a dropped join by its edge reference (the target model's name when it
is the only join from the model to that target, else the edge name) and SHALL additionally carry an
exact reference (`to`, `name`, `from_columns`, `to_columns`) for every dropped join. Applying the drift SHALL
remove exactly the joins whose live keys or target are gone, never another join to the same target.
The exact references SHALL be accepted unchanged by the model-editing surface.

#### Scenario: Dropping one FK column keeps the parallel edge
- **WHEN** `orders` joins `addresses` on `billing_address_id` and on `shipping_address_id`, the live
  `billing_address_id` column is dropped, and the drift is applied
- **THEN** only the billing join is removed and the shipping join remains

#### Scenario: Non-parallel join drops report the target as before
- **WHEN** the only join from `orders` to `customers` loses its live key column
- **THEN** the drift entry's join list reports `customers`

#### Scenario: Exact references replay through model editing
- **WHEN** a drift entry's removal, serialised as JSON, is passed unchanged to the model-editing
  surface
- **THEN** exactly the reported joins are removed

#### Scenario: A query-backed stage cascades only on the edges it walks
- **WHEN** a query-backed stage over `orders` reads `shipping_address.city` (or `orders.shipping_address.city`)
  and the billing join is dropped
- **THEN** that model is kept, while a stage reading `billing_address.city` is removed

#### Scenario: Every hop of a stage reference's route counts
- **WHEN** a stage over `Invoice` reads `Consumer.email` along `Invoice → Subscription → Customer → Consumer`,
  spelled in full or short form, and any one of those joins is dropped
- **THEN** the query-backed model is removed; dropping a join off that route does not remove it

### Requirement: A non-list column over a live list is a re-type finding

When a stored column's type is not `ARRAY` and its live column is a native list, explicit validation and query-time attribution SHALL report a re-type finding naming the model, the column, the live list type, and re-ingesting as the remedy. They SHALL NOT report it as a type mismatch to delete. Re-ingesting SHALL re-type such a column to the live list in place, keeping its description, label and meta, keeping among its allowed aggregations only those a list column allows, and dropping its `format` and time granularity; a second re-ingest SHALL change nothing. A query failure explained by such a column SHALL raise `SchemaDriftError` carrying the finding. A stored `ARRAY` column whose live column is a native list SHALL NOT be reported as drift; this includes `sql`-mode models, whose live types are read from the query result. An `sql`-mode model SHALL get the same finding and the same in-place re-type on re-ingest, each result column typed from the live schema of the tables its query reads, else from the type the database reports for the result column; a result column neither yields as a list is not detected. An `sql`-mode model whose query takes variables SHALL be read as a query passing no variables binds it (› A parameterized sql source is checked as a query without variables binds it); only one that cannot be bound is exempt.

#### Scenario: Stale TEXT list column
- **WHEN** `validate_datasets` runs on a datasource whose stored `contractors.skills` is `TEXT` and whose live column is `VARCHAR[]`
- **THEN** it reports a re-type finding for `contractors.skills` with the re-ingest remedy, and no deletion of `skills`

#### Scenario: A refused GROUP BY explained
- **WHEN** a BigQuery query groups by a stored `TEXT` column whose live column is `REPEATED STRING`, and the database refuses it
- **THEN** the query raises `SchemaDriftError` carrying the re-type finding

#### Scenario: A declared list in an sql-mode model
- **WHEN** an `sql`-mode model declares `skills` as `ARRAY` with `element_type: TEXT` and its query returns a text list
- **THEN** validation reports no drift for `skills`

#### Scenario: An imported DOUBLE measure column over a list
- **WHEN** `validate_datasets` runs on a model whose stored `scores` is `DOUBLE` and whose live column is `INTEGER[]`
- **THEN** it reports a re-type finding for `scores`, no deletion, and re-ingesting re-types `scores` to the list with only `count` allowed

#### Scenario: Re-typing drops format and granularity
- **WHEN** a stored `TIMESTAMP` column `seen` with a description, label, meta, a `format` and a time granularity reads a live `TIMESTAMP[]` column, and the datasource is re-ingested twice
- **THEN** after the first re-ingest `seen` is `datatype: ARRAY`, `element_type: TIMESTAMP`, with no `format` or granularity and its description, label and meta kept, and the second re-ingest changes nothing

#### Scenario: A stale column in an sql-mode model
- **WHEN** an `sql`-mode model declares `scores` as `DOUBLE` and its query selects the live `INTEGER[]` column `scores`
- **THEN** `validate_datasets` reports a re-type finding for `scores` with the re-ingest remedy and no deletion, a query failing on `scores` raises `SchemaDriftError` carrying it, and re-ingesting re-types `scores` to a list of `INT` with only `count` allowed

#### Scenario: A stale column in a parameterized sql-mode model
- **WHEN** an `sql`-mode model declares `scores` as `DOUBLE`, its query selects the live `INTEGER[]` column `scores` and holds a `{? ?}` block, and the datasource is re-ingested
- **THEN** `validate_datasets` reports the re-type finding for `scores` before the re-ingest, and the re-ingest re-types `scores` to a list of `INT`

### Requirement: Attribution blames only drift the failing statement reads

Within the read models, a failure SHALL be attributed to schema drift only on a drift entry or finding that touches what the failed statement reads: a whole-model drop of a read model; a removal, from a read model, of a column the statement reads (including through a derived column's definition and as a join key), of a join it crosses, of a measure or aggregation it uses, or of a model filter; or a re-type finding on a column it reads. Any other drift in a read model SHALL NOT turn the failure into a `SchemaDriftError`.

#### Scenario: Unrelated drifted column leaves the database error

- **WHEN** on SQLite a model over `t(id, x, s, ts)` declares `ts` as `INT` while the live column is `TEXT`, and a query for `sum(bad)` fails because the derived column `bad` calls a function SQLite lacks
- **THEN** the original database error propagates, not `SchemaDriftError`

#### Scenario: A read drifted column wraps

- **WHEN** the live column `x` of the same table was dropped and a query for `sum(x)` fails
- **THEN** the query raises `SchemaDriftError` naming the removal of `x`

#### Scenario: A column read through a derived column

- **WHEN** a derived column `y` is defined over `x`, the live `x` was dropped, and a query for `sum(y)` fails
- **THEN** the query raises `SchemaDriftError`

#### Scenario: A join key the statement joins on

- **WHEN** a query joins `orders` to `customers` on `customer_id`, the live `customer_id` column was dropped, and the query fails
- **THEN** the query raises `SchemaDriftError`

### Requirement: SQLite temporal columns stored as TEXT are not drift

On SQLite, a stored `DATE` or `TIMESTAMP` column whose live column is `TEXT` SHALL NOT be reported as drift by explicit validation or query-time attribution.

#### Scenario: Hand-typed SQLite date column

- **WHEN** `validate_datasets` runs on a SQLite model declaring `signup_at` as `TIMESTAMP` over a live `TEXT` column
- **THEN** it reports nothing for `signup_at`

### Requirement: A bare sql_table resolves in the connection's default schema
Schema-drift checks — explicit validation (`validate_datasets`, ingest validation,
`validate-datasets --force-clean`) and query-time drift attribution — SHALL resolve a model
whose `sql_table` is unqualified against the connection's default schema, however many other
schemas the database holds. The default schema SHALL be the one the connection itself uses
for unqualified names; on BigQuery that is the dataset in the connection URL
(`bigquery://<project>/<dataset>`). An unqualified `sql_table` SHALL NOT resolve to an object
in any other schema.

#### Scenario: A bare model in the URL dataset survives a second dataset
- **WHEN** a BigQuery datasource's connection URL names dataset `a`, the project also holds dataset `b`, and a model's `sql_table` is the bare name of a table in `a`
- **THEN** `validate_datasets` reports no `WholeDatasetDelete` for that model

#### Scenario: Column drift on a bare model is still reported
- **WHEN** the default schema is known from the connection, the database holds a second schema, and a column of the live table behind a bare-named model was dropped
- **THEN** `validate_datasets` reports an edit removing that column, not a `WholeDatasetDelete`

#### Scenario: A bare name never resolves to another schema
- **WHEN** a model's bare `sql_table` names an object that exists only in a non-default schema
- **THEN** `validate_datasets` reports a `WholeDatasetDelete` for that model

#### Scenario: A same-named object elsewhere does not shadow the default
- **WHEN** an object named like a model's bare `sql_table` exists in both the default schema and another schema, and only the other schema's object has the model's columns
- **THEN** drift checks compare the model against the default schema's object, and a model whose `sql_table` is qualified with the other schema compares against that schema's object

#### Scenario: Query-time attribution resolves bare names the same way
- **WHEN** the default schema is known from the connection, the database holds a second schema, and a query reading a bare-named model whose live table is unchanged fails for an unrelated reason
- **THEN** the original database error propagates, not `SchemaDriftError`

#### Scenario: A schema list that cannot be read falls back to the default
- **WHEN** the database's schema list cannot be read during query-time attribution and the default schema is known only from the connection
- **THEN** a bare-named model whose live table is unchanged is not reported as deleted

### Requirement: A type mismatch on an existing column is a re-type finding

When a stored column's live column exists but its type conflicts with the live type (different type buckets, an operable stored type over an opaque live type, or an `INT` column SQLite's storage probe finds holding non-integer values), explicit validation and query-time attribution SHALL report a re-type finding and SHALL NOT delete the column or cascade from it, for table-backed and `sql`-mode models alike. Lists and scalars SHALL share one re-type finding kind (`finding: "retype"`), naming the model, data source, column, stored type, live SLayer type, the live database type name where the database reports one, the typed remedy kind, and the remedy. The remedy kind SHALL be `reingest` for a live list on a table-backed model or a SQLite column the storage probe widened, and `set_type` otherwise, including every conflict on an `sql`-mode model. The remedy SHALL agree with the remedy kind: re-ingesting the datasource for `reingest`, setting the column's type to the live type for `set_type`. A serialized re-type finding without a remedy kind SHALL still load, taking its kind from its remedy text; a remedy text that is neither form SHALL be refused. `validate_datasets` SHALL return it as a report-only entry, `--force-clean` SHALL NOT apply it, the CLI SHALL print it as a `RE-TYPE:` line, and REST and MCP SHALL return it in the same serialized shape. A query failure explained by such a column SHALL raise `SchemaDriftError` carrying the finding, under the existing read-set attribution rules. A column absent from the live table or result, a missing table, and a missing join key SHALL still be deletions and cascade as before.

#### Scenario: A column typed by 1.6.0 reflection
- **WHEN** a table-backed model ingested by 1.6.0 stores `duration: TIMESTAMP` over a live Postgres `interval` column and `kind: TEXT` over a live MySQL `YEAR` column, and `validate_datasets` runs
- **THEN** it reports a re-type finding for each, naming the live types, and no deletion

#### Scenario: A column typed by the 1.6.0 probe
- **WHEN** an `sql`-mode model stores `payload: TEXT` over a live Postgres `json` result column and `validate_datasets` runs
- **THEN** it reports a re-type finding naming `UNKNOWN` and `json`, and no deletion

#### Scenario: Force-clean keeps the column
- **WHEN** `slayer validate-datasets --force-clean` runs on that datasource
- **THEN** every such column and the measures over it are still stored, and the output carries a `RE-TYPE:` line per column

#### Scenario: A genuinely retyped column
- **WHEN** a stored `code: TEXT` column's live column became `INTEGER`
- **THEN** validation reports a re-type finding with remedy kind `set_type`, the set-the-type remedy and no deletion

#### Scenario: A SQLite column the storage probe widens
- **WHEN** a stored SQLite `INT` column holds doubles or text, with a measure and a derived column over it
- **THEN** validation reports a re-type finding with the probe's verdict (`DOUBLE` or `TEXT`), remedy kind `reingest` and the re-ingest remedy, and the column, measure and derived column are not deleted

#### Scenario: A list keeps the re-ingest remedy
- **WHEN** a stored `skills: TEXT` column of a table-backed model reads a live `VARCHAR[]` column
- **THEN** the re-type finding has kind `retype`, the live list type, remedy kind `reingest` and the re-ingest remedy

#### Scenario: A list in an sql-mode model is a type change
- **WHEN** an `sql`-mode model stores `skills: TEXT` and its query returns a text list
- **THEN** the re-type finding has remedy kind `set_type` and the set-the-type remedy

#### Scenario: Any sql-mode conflict is a type change
- **WHEN** an `sql`-mode model stores `span: TIMESTAMP` and its query returns an `INTERVAL`
- **THEN** the re-type finding has remedy kind `set_type` and the set-the-type remedy

#### Scenario: A finding serialized without a remedy kind loads
- **WHEN** a re-type finding serialized before the remedy kind existed is loaded, with either remedy text
- **THEN** it loads with remedy kind `reingest` for the re-ingest text and `set_type` for the set-the-type text, and its remedy and summary are unchanged

#### Scenario: An unrecognized remedy text is refused
- **WHEN** a re-type finding without a remedy kind is loaded and its remedy text is neither form
- **THEN** loading fails with a validation error

#### Scenario: A missing column is still deleted
- **WHEN** a stored column's live column no longer exists
- **THEN** validation reports its deletion and the cascade, as before

#### Scenario: A query failure explained by a re-type
- **WHEN** a query reading a column with a re-type finding fails on the database
- **THEN** it raises `SchemaDriftError` carrying that finding

#### Scenario: One serialized shape
- **WHEN** the same datasource is validated through REST, MCP and the Python API
- **THEN** each returns the re-type finding with the same fields, the remedy kind included

### Requirement: An untyped document field is a type finding that cleanup writes in
Validation SHALL report each semantic-model document field that declares no `datatype` and whose live type it can determine as a finding `{finding: "untyped", dataset_name, data_source, semantic_model, field, live_type, summary}`, on every validation surface (engine, MCP, REST, CLI). The CLI's `--force-clean` SHALL apply these findings with the same prompt and `--yes` as its deletes, writing into the document: an Ossie scalar type or `Opaque` as the field's `datatype`; a list as `datatype: Opaque` plus a `SLAYER` entry on the field recording the list type and its element type. Applying SHALL change only those fields of the document (`models/semantic-model-documents` › Saves keep the document's text outside what was edited). MCP and REST SHALL NOT apply findings. A field whose live type cannot be determined SHALL NOT be reported as untyped.

#### Scenario: An untyped decimal is reported and written
- **WHEN** document field `orders.amount` declares no `datatype`, its live column is a decimal, and `slayer validate-datasets --force-clean --yes` runs
- **THEN** the report lists `orders.amount` as untyped with live type `Decimal`, and the stored document's field declares `datatype: Decimal` with every other line unchanged

#### Scenario: A list is written as Opaque with a SLAYER entry
- **WHEN** document field `orders.tags` declares no `datatype`, its live column is a list of strings, and `--force-clean --yes` runs
- **THEN** the field declares `datatype: Opaque` and carries a `SLAYER` entry recording a list of `String`

### Requirement: Drift clears a vanished enforced key
Schema drift SHALL report, and its apply SHALL remove, each enforced key set of a dataset that
the live table no longer carries as a primary key or unconditional unique key, and every
enforced key set of a dataset whose dialect does not enforce unique keys. The edit removes
the enforcement record only: the declared key, the relationships and their `trusted` flags
are left as they are.

#### Scenario: A dropped constraint clears the enforced key
- **WHEN** `customers.enforced_keys` lists `[customer_id]` and the live DuckDB table no longer
  has that primary key
- **THEN** drift reports the enforced key and applying it removes the record, after which a
  join onto `customers` is no longer trusted unless its relationship declares `trusted`

#### Scenario: An author's trusted flag is never cleared
- **WHEN** a relationship onto a Snowflake table declares `trusted: true`
- **THEN** drift reports nothing about it and the flag survives an apply

### Requirement: Drift checks every base field's source column

Schema drift SHALL check the source column of every base field of a table-backed dataset against the live table. A base field reads one physical column, with or without a `filter`. The missing-column check, the re-type check and the cascade to the fields, metrics, relationships and filters that read a dropped field all take part. A filtered base field whose source column the live table lacks SHALL be dropped like an unfiltered one, and every metric reading it SHALL be dropped with it. Relationship keys and live typing SHALL keep treating a filtered field as no physical reader.

#### Scenario: A filtered field whose column vanished is dropped
- **WHEN** a dataset declares `amount` (`expression: amount`), `paid_amount` (`expression: amount`, `filter: status = 'paid'`) and the metric `paid_revenue` (`sum(paid_amount)`), and the live table no longer has `amount`
- **THEN** the drift removes `amount`, `paid_amount` and `paid_revenue`, each with a reason naming the missing column

#### Scenario: A filtered field over a re-typed column is a re-type finding
- **WHEN** the live type of `amount` becomes text and `paid_amount` reads it under a filter
- **THEN** a re-type finding is reported for `paid_amount` as for `amount`

#### Scenario: Two fields on one column, metrics naming either
- **WHEN** two fields, one filtered, read the quoted physical column `"Amount"`, and metrics sum each of them, and the live table no longer has `"Amount"`
- **THEN** both fields and both metrics are removed

#### Scenario: A filtered field is still not a relationship key
- **WHEN** a relationship names a filtered base field as its key
- **THEN** it is refused as before

### Requirement: An sql-mode base field is matched by the column it reads

Schema drift and live typing of an sql-mode dataset SHALL match each field against the result columns by its name, and a base field also by the physical column it reads, quoting removed, exactly as a table-backed dataset's base field is matched against its live table. A field matching neither SHALL be dropped by drift when it is a base field, and left untyped by live typing.

#### Scenario: A quoted base field is not dropped
- **WHEN** an sql-mode dataset whose query returns the column `amount` declares the field `total` with `expression: '"amount"'`, and a metric `sum(total)`
- **THEN** drift removes neither the field nor the metric

#### Scenario: A quoted base field is typed from its column
- **WHEN** the same dataset leaves `total` untyped and the result column `amount` is numeric
- **THEN** live typing reports `total` as numeric

#### Scenario: A quoted base field whose column vanished is dropped
- **WHEN** the dataset's query no longer returns `amount`
- **THEN** drift removes `total` and the metric reading it, with a reason naming `total`

### Requirement: Drift checks read only what the checked datasets reference
Schema-drift checks — explicit validation (`validate_datasets`, ingest validation, `validate-datasets --force-clean`) and query-time drift attribution, for table-backed and `sql`-mode datasets alike — SHALL list objects in and introspect only the connection's default schema and the schemas the checked datasets name: the schema qualifying a dataset's `sql_table`, and the schema of each table an `sql`-mode dataset's query is attributed to. The default schema SHALL be in scope even when every checked dataset is qualified. Within those schemas they SHALL introspect only the objects the checked datasets name. They MAY enumerate the database's schema names, but SHALL NOT list the objects of, or introspect an object in, any other schema. An `sql`-mode dataset whose source tables cannot be attributed SHALL be checked through its query's result, never through a scan of every schema. A schema a dataset names that no longer exists SHALL make that dataset's table missing. The existing fail-closed outcomes SHALL hold within this scope: a needed schema whose objects cannot be listed gives no verdict, and when every object the checked datasets name is listed but none can be read, no dataset gets a verdict.

#### Scenario: Explicit validation never reads another schema
- **WHEN** the database holds the default schema and an unrelated schema `other` with tables, and `validate_datasets` runs on datasets whose `sql_table`s are bare
- **THEN** no object in `other` is listed or introspected, and the verdicts equal those of a database without `other`

#### Scenario: Query-time attribution never reads another schema
- **WHEN** a query over a bare-named dataset fails and the database also holds an unrelated schema `other`
- **THEN** attribution lists and introspects no object in `other`

#### Scenario: Only the named objects are introspected
- **WHEN** the default schema holds tables `a`, `b` and `c` and `validate_datasets` runs on a single dataset over `a`
- **THEN** only `a` is introspected

#### Scenario: A qualified dataset is checked in its own schema
- **WHEN** a dataset's `sql_table` is `other.orders` and a column of the live `other.orders` was dropped
- **THEN** `validate_datasets` reports an edit removing that column

#### Scenario: The default schema is read when every checked dataset is qualified
- **WHEN** the checked datasets are one qualified to `other` and one bare over a default-schema table, and both live tables are unchanged
- **THEN** `validate_datasets` reports nothing for either dataset

#### Scenario: A dropped table in a named schema is a whole-dataset delete
- **WHEN** a dataset's `sql_table` names a table, bare or qualified, that no longer exists in its schema
- **THEN** `validate_datasets` reports a `WholeDatasetDelete` for that dataset

#### Scenario: A vanished schema is a whole-dataset delete
- **WHEN** a dataset's `sql_table` is qualified to a schema that no longer exists
- **THEN** `validate_datasets` reports a `WholeDatasetDelete` for that dataset

#### Scenario: An sql-mode dataset reading a qualified table is checked there only
- **WHEN** an `sql`-mode dataset's query joins a bare default-schema table to `other.items` under aliases or through a CTE, and the database also holds an unrelated schema `third`
- **THEN** its live types are read from the default schema and `other` only, and no object in `third` is listed or introspected

#### Scenario: Every named object unreadable gives no verdict
- **WHEN** every object the checked datasets name is listed but reading each one's metadata fails
- **THEN** `validate_datasets` reports no entry

### Requirement: A scoped ingest judges relationship targets against every stored dataset
Ingest validation SHALL validate only the datasets in the ingest's scope, but SHALL judge whether a relationship's target dataset exists against every dataset stored for the datasource. A relationship whose target is a stored dataset outside the ingest's scope SHALL NOT be reported as dropped.

#### Scenario: A relationship to an out-of-scope dataset survives a scoped re-ingest
- **WHEN** `orders` has a relationship to `customers`, both are stored and live, and the datasource is re-ingested with `include_tables` naming only `orders`
- **THEN** the ingest reports no drop for the relationship from `orders` to `customers`

### Requirement: How a table's schema is spelled never decides drift

Schema-drift checks — explicit validation (`validate_datasets`, ingest validation, `validate-datasets --force-clean`) and query-time drift attribution — SHALL match a model's `sql_table` to its live table by what each part names, not by how it is spelled: a quoted and an unquoted spelling of the same name, a spelling that names the connection's own catalog and one that omits it, a schema whose name holds a dot, and spellings the database compares equal by its own name equality (see `models/table-names`) SHALL each resolve to the same live table. A spelling the database compares unequal to every live table SHALL NOT resolve to one. A bare `sql_table` SHALL still resolve only in the connection's default schema, and a qualified one SHALL NOT resolve to a bare-named object of another schema. A `sql_table` that cannot be read, or names a catalog the connection does not reach, SHALL give no drift verdict for its model — never a `WholeDatasetDelete`. When the schema list cannot be read, the schemas the models name — dotted ones included — SHALL still be introspected, and a model whose live table exists SHALL NOT be reported as deleted.

#### Scenario: A hand-written dotted sql_table is not dropped
- **WHEN** a DuckDB database holds table `orders` in schema `"sales.v1"` and a model's `sql_table` is `"sales.v1".orders` with that table's columns
- **THEN** `validate_datasets` reports no drift for it, and `validate-datasets --force-clean` deletes nothing

#### Scenario: A catalog-qualified spelling is the same table
- **WHEN** a DuckDB model's `sql_table` is `memory."sales.v1".orders` and that table exists with the model's columns
- **THEN** `validate_datasets` reports no drift for it

#### Scenario: Quoted and unquoted spellings of one schema
- **WHEN** on Postgres one model's `sql_table` is `"analytics".orders` and another's is `analytics.orders`, and the table exists with both models' columns
- **THEN** `validate_datasets` reports no drift for either

#### Scenario: Column drift on a dotted schema's table is still reported
- **WHEN** a column of the live table behind a model whose `sql_table` is `"sales.v1".orders` is dropped
- **THEN** `validate_datasets` reports an edit removing that column, not a `WholeDatasetDelete`

#### Scenario: An unreadable schema list never deletes a dotted schema's model
- **WHEN** the database's schema list cannot be read and a model's `sql_table` is `"sales.v1".orders`, whose table exists
- **THEN** neither `validate_datasets` nor `validate-datasets --force-clean` reports or deletes the model

#### Scenario: An unreachable catalog gives no verdict
- **WHEN** on Postgres a model's `sql_table` names a catalog other than the connection's current database
- **THEN** `validate_datasets` reports no `WholeDatasetDelete` for it

#### Scenario: Query-time attribution reads a dotted schema
- **WHEN** a query reading a model whose `sql_table` is `"sales.v1".orders` fails for a reason unrelated to drift, the live table being unchanged
- **THEN** the original database error propagates, not `SchemaDriftError`

#### Scenario: A case-differing spelling on DuckDB is the same table
- **WHEN** a DuckDB database holds table `"Shop"."Orders"` and a model's `sql_table` is `shop.orders` with that table's columns
- **THEN** `validate_datasets` reports no drift for it, and `validate-datasets --force-clean` deletes nothing

#### Scenario: A case-differing table name on SQLite is the same table
- **WHEN** a SQLite database holds table `Orders` and a model's `sql_table` is `orders` with that table's columns
- **THEN** `validate_datasets` reports no drift for it

#### Scenario: A case-differing spelling on a case-insensitive MySQL server
- **WHEN** a MySQL server with `lower_case_table_names=1` holds table `shop.orders` and models' `sql_table`s are `Shop.orders`, `Shop.Orders` and `SHOP.ORDERS`, each with that table's columns
- **THEN** `validate_datasets` reports no drift for any of them

#### Scenario: A case-differing spelling on a database comparing names exactly is drift
- **WHEN** a MySQL server with `lower_case_table_names=0`, or a ClickHouse server, holds table `Shop.Orders` and no `shop` schema, and a model's `sql_table` is `shop.orders`
- **THEN** `validate_datasets` reports a `WholeDatasetDelete` for it

#### Scenario: SQL Server follows the database's collation
- **WHEN** a SQL Server database holds table `Shop.Orders` and a model's `sql_table` is `shop.orders`, with the database's collation `SQL_Latin1_General_CP1_CI_AS` in one case and `Latin1_General_CS_AS` in the other
- **THEN** `validate_datasets` reports no drift under the case-insensitive collation and a `WholeDatasetDelete` under the case-sensitive one

#### Scenario: SQL Server ignores accents under an accent-insensitive collation
- **WHEN** a SQL Server database with collation `Latin1_General_CI_AI` holds table `Äpfel.Orders` and a model's `sql_table` is `Apfel.orders`
- **THEN** `validate_datasets` reports no drift for it

#### Scenario: A case-differing spelling on Trino
- **WHEN** a Trino catalog holds table `shop.orders` and a model's `sql_table` is `Shop.Orders`
- **THEN** `validate_datasets` reports no drift for it

#### Scenario: Snowflake with quoted identifiers ignoring case
- **WHEN** a Snowflake connection has `QUOTED_IDENTIFIERS_IGNORE_CASE` on, its database holds table `MIXED.ORDERS`, and a model's `sql_table` is `"Mixed".orders`
- **THEN** `validate_datasets` reports no drift for it

#### Scenario: A case-insensitive BigQuery dataset
- **WHEN** a BigQuery dataset `Probe_CI` created with `is_case_insensitive=TRUE` holds table `Orders`, and a model's `sql_table` is `probe_ci.orders`
- **THEN** `validate_datasets` reports no drift for it, while the same spelling over an ordinary dataset `Probe_CS` holding `Orders` reports a `WholeDatasetDelete`

#### Scenario: BigQuery's case-insensitive datasets cannot be read
- **WHEN** BigQuery's record of which datasets are case-insensitive cannot be read, and a model's `sql_table` spells a dataset or table in a case different from the live one
- **THEN** names compare exactly, as without the dataset option, and the check raises no error

### Requirement: Drift clears an enforced non-null that no longer holds
Schema drift SHALL report, as `enforced_not_null:<field>`, and its apply SHALL remove (`remove.enforced_not_null`), each `enforced_not_null` entry whose live column is reported nullable or is gone. A live column whose nullability is unknown SHALL be no evidence: its entry is neither reported nor removed. Drift SHALL never set or clear a field's `not_null`.

#### Scenario: A dropped NOT NULL clears the entry
- **WHEN** `people.enforced_not_null` lists `email` and the live DuckDB column `email` is altered to allow NULL
- **THEN** drift reports `enforced_not_null:email`, applying it removes the entry, and a grain covering `[email]` no longer determines `people` unless `email` declares `not_null`

#### Scenario: Unknown nullability keeps the entry
- **WHEN** `people.enforced_not_null` lists `email` and column reflection cannot state the live column's nullability
- **THEN** drift reports nothing about it and the entry survives an apply

#### Scenario: An author's declaration is never cleared
- **WHEN** a field declares `not_null: true` and its live column is nullable
- **THEN** drift reports nothing about the declaration and it survives an apply

### Requirement: Drift compares a field's column by its name and exactness

Schema-drift checks (`validate_datasets`, ingest validation, query-time attribution) and re-ingest SHALL compare each
field with the live column it reads by that column's name and by whether the name is exact or folded, compared by the
database's own name equality. A quoted column and its folded twin SHALL stay two columns, each matched to the field
that reads it. A column whose name is not a plain identifier SHALL match the field that reads it, and SHALL be
reported dropped under that field's name once the live table no longer holds it. Re-ingest SHALL add a live column
unless a stored field's column is that exact column: the column a base field reads, or the column a derived field's
name denotes; a field's name alone SHALL NOT cover a column.

#### Scenario: Dropping a quoted twin
- **WHEN** a Snowflake table holding `FOO` and `"foo"` is ingested as fields `foo` and `foo_2`, and the column `"foo"` is then dropped
- **THEN** `validate_datasets` reports field `foo_2` dropped and not field `foo`, and re-ingesting keeps field `foo` reading `FOO`

#### Scenario: Non-plain names are matched and dropped by name
- **WHEN** a DuckDB table holding `"First Name"` and `"tax.rate"` is ingested, then `"First Name"` is dropped
- **THEN** before the drop `validate_datasets` reports no drift, and after it reports field `First Name` dropped and not field `tax.rate`

#### Scenario: Adding a quoted twin
- **WHEN** a Snowflake or Oracle dataset with base field `foo` reading `FOO` is re-ingested after the table gains `"foo"`
- **THEN** field `foo_2` reading `"foo"` is added, `foo` keeps reading `FOO`, and a second re-ingest changes nothing

#### Scenario: A renamed base field does not cover its name's column
- **WHEN** a stored field `amount_col` reads `amount` and the table gains a column `amount_col`
- **THEN** re-ingest adds field `amount_col_2` reading `amount_col`, and a second re-ingest changes nothing

#### Scenario: A derived field covers the column its name denotes
- **WHEN** a Snowflake dataset holds a derived field `FOO` and the table has `FOO`, or holds a derived field `foo` and the table has `FOO` and `"foo"`
- **THEN** re-ingest adds no field for `FOO`, and in the second case adds field `foo_2` reading `"foo"`

### Requirement: A parameterized sql source is checked as a query without variables binds it
Wherever SLayer runs an `sql`-mode dataset's source against the database outside a query — the drift trial of explicit validation and of query-time attribution, re-ingest re-typing, the save-time trial and unknown-type resolution — the source SHALL be bound exactly as a query passing no variables binds it (`queries/variables` › Mode-A surfaces bind variables as literals): each `{? ?}` block resolved under the dataset's `query_variables`, collapsing where a variable it reads has no value, and each `{var}` outside a block bound as a literal from `query_variables`. Only the dataset's own `query_variables` SHALL be read, never a query's variables. A source SHALL count as one that cannot be bound when a `{var}` outside a block has no default, a placeholder stands outside a literal position, or a default is no literal in its position.

A source that binds SHALL be drift-checked, re-type-checked and reported exactly as an `sql`-mode source holding no placeholder: its bound text is what the trial runs, what decides whether a refusal is drift or invalid SQL, and what identifies a trial that datasets share. A source holding a placeholder SHALL NOT be reported as drift because of the placeholder.

#### Scenario: An optional block is not drift
- **WHEN** table `fx(currency, valid_from, recorded_at, rate)` exists, dataset `fx` has source `SELECT * FROM fx WHERE {? (recorded_at IS NULL OR recorded_at <= '{as_of}') ?}` and no `query_variables`, and `validate_datasets` runs
- **THEN** the report holds no entry for `fx`

#### Scenario: A defaulted variable is not drift
- **WHEN** dataset `fx` has source `SELECT * FROM fx WHERE currency = '{currency}'` and `query_variables: {currency: EUR}`, and `validate_datasets` runs
- **THEN** the report holds no entry for `fx`

#### Scenario: A dropped column under a block-bearing source is still found
- **WHEN** dataset `fx` has the block-bearing source above and a base field `rate`, and the live table no longer has a `rate` column
- **THEN** `validate_datasets` reports the removal of `fx.rate` as it does for a source holding no placeholder

#### Scenario: A broken block-bearing source is reported as a broken source
- **WHEN** dataset `fx` has source `SELECT * FROM missing_table WHERE {? recorded_at <= '{as_of}' ?}` and `validate_datasets` runs against a reachable datasource
- **THEN** the report holds the whole-dataset entry a source `SELECT * FROM missing_table WHERE (1 = 1)` gets

#### Scenario: Sources binding to one text share a trial
- **WHEN** two datasets' sources differ as templates but bind to the same text, a third binds to a different text, and `validate_datasets` runs
- **THEN** the database receives one trial for the first two and one for the third

### Requirement: A source that cannot be bound is reported as not checked
A source that cannot be bound SHALL NOT be trial-run, and SHALL yield no delete or re-type entry. Explicit validation SHALL report it on every validation surface (engine, MCP, REST, CLI) as a report-only finding `{finding: "source_not_checked", dataset_name, data_source, detail, summary}`, where `detail` says why the source cannot be bound. Cleanup SHALL NOT act on the finding. Query-time attribution SHALL NOT blame such a dataset for a failure. Re-ingest SHALL leave such a dataset's field types as stored and report no error for it.

#### Scenario: An undefaulted variable is not checked
- **WHEN** dataset `fx` has source `SELECT * FROM fx WHERE currency = '{currency}'` and no `query_variables`, and `validate_datasets` runs
- **THEN** the report holds one `source_not_checked` finding for `fx` whose `detail` names `currency`, and no delete for `fx`

#### Scenario: The CLI lists the finding and cleanup leaves the dataset
- **WHEN** `slayer validate-datasets --force-clean --yes` runs over the dataset above
- **THEN** the output lists `fx` as not checked with its reason, and dataset `fx` is still stored unchanged

#### Scenario: Re-ingest skips a source that cannot be bound
- **WHEN** the datasource holding the dataset above is re-ingested
- **THEN** `fx` is unchanged and the ingest reports no error for it

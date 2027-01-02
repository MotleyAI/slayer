# models/save-validation Specification

## Purpose
Defines how a model's source is validated at save time — before it is persisted —
so that a raw-`sql` model whose SQL is invalid for its datasource dialect is
rejected at the create/edit door rather than failing silently on first query.

## Requirements

### Requirement: Raw-sql model source is trial-executed at save time

When a model whose source is a raw `sql` expression (not `sql_table` and not
`source_queries`) is saved, the system SHALL trial-execute that SQL against the
model's live datasource with a zero-row guard before persisting it. If the
reachable datasource rejects the SQL, the save SHALL fail with an error that
names the model and its datasource, and the model SHALL NOT be persisted.

#### Scenario: Valid SQL is accepted and persisted

- **WHEN** a raw-`sql` model whose SQL selects existing columns from an existing
  table is saved against a reachable datasource
- **THEN** the trial-execute succeeds and the model is persisted

#### Scenario: SQL rejected by a reachable backend blocks the save

- **WHEN** a raw-`sql` model whose SQL has a syntax error, references a
  non-existent table, or references a non-existent column is saved against a
  reachable datasource
- **THEN** the save fails with an error naming the model and datasource
- **AND** the model is not persisted

#### Scenario: A trailing statement terminator does not cause a false rejection

- **WHEN** a raw-`sql` model whose otherwise-valid SQL ends with a trailing `;`
  is saved
- **THEN** the terminator is stripped before wrapping and the model is persisted

### Requirement: Inconclusive validation warns and saves

When the save-time check cannot obtain a definite verdict from the backend —
the datasource is unreachable, a transient error occurs, credentials are
rejected, or no datasource is configured for the model — the system SHALL log a
warning and persist the model anyway, rather than blocking the save. Only a
definite rejection from a reachable datasource blocks the save.

#### Scenario: Unreachable datasource does not block the save

- **WHEN** a raw-`sql` model is saved and the datasource cannot be reached
  (connection refused / host resolution failure / connection timeout)
- **THEN** a warning is logged and the model is persisted

#### Scenario: Transient error does not block the save

- **WHEN** a raw-`sql` model is saved and the trial-execute fails with a
  transient error (dropped connection, lock/deadlock)
- **THEN** a warning is logged and the model is persisted

#### Scenario: Credential rejection does not block the save

- **WHEN** a raw-`sql` model is saved and the datasource rejects the connection
  credentials
- **THEN** a warning is logged and the model is persisted

#### Scenario: Missing datasource configuration does not block the save

- **WHEN** a raw-`sql` model whose `data_source` is unset or not configured is
  saved
- **THEN** a warning is logged and the model is persisted

#### Scenario: Permission denied on a reachable datasource blocks the save

- **WHEN** a raw-`sql` model is saved against a reachable datasource whose valid
  credentials lack the privilege to read a referenced object
- **THEN** the save fails with an error and the model is not persisted, because
  the SQL is non-functional under that datasource's credentials

### Requirement: Parameterized source SQL is trial-executed as a query without variables binds it

When a raw-`sql` model's `sql` itself contains `{var}` or `{? ?}` placeholders,
the system SHALL trial-execute it bound as a query passing no variables binds it
(`models/schema-drift` › A parameterized sql source is checked as a query without
variables binds it), with the outcomes of a source holding no placeholder: a
reachable rejection refuses the save, an inconclusive verdict warns and saves. A
source that cannot be bound because a `{var}` outside a block has no default, or a
default is no literal in its position, SHALL skip the trial-execute (logging at
informational level) and be persisted, because a placeholder's value is not known at
save time. A source holding a placeholder outside a literal position SHALL be refused
at save before any binding (`queries/variables` › Mode-A surfaces bind variables as
literals). A placeholder that appears only in a column expression or
filter, and not in the model's `sql`, SHALL NOT cause the model `sql` check to be
skipped.

#### Scenario: Parameterized model SQL is skipped and saved

- **WHEN** a raw-`sql` model whose `sql` contains a `{var}` placeholder outside a
  `{? ?}` block, with no default in `query_variables`, is saved
- **THEN** the trial-execute is skipped and the model is persisted

#### Scenario: A placeholder only in a column expression does not skip the model-SQL check

- **WHEN** a raw-`sql` model whose `sql` is static but a `DatasetField.sql` contains a
  `{var}` placeholder is saved, and the static `sql` is invalid for the backend
- **THEN** the model `sql` is still trial-executed and the invalid SQL is
  rejected

#### Scenario: A valid block-bearing source saves

- **WHEN** a raw-`sql` model with `sql`
  `SELECT * FROM fx WHERE {? recorded_at <= '{as_of}' ?}` is saved against a
  reachable datasource holding `fx`
- **THEN** the source is trial-executed with the block collapsed and the model is
  persisted

#### Scenario: A broken block-bearing source is refused

- **WHEN** a raw-`sql` model with `sql`
  `SELECT * FROM missing_table WHERE {? recorded_at <= '{as_of}' ?}` is saved
  against a reachable datasource
- **THEN** the save fails with the error a source holding no placeholder gets, and
  the model is not persisted

#### Scenario: A valid source with a defaulted variable saves

- **WHEN** a raw-`sql` model with `sql` `SELECT * FROM fx WHERE currency = '{currency}'`
  and `query_variables: {currency: EUR}` is saved against a reachable datasource
  holding `fx`
- **THEN** the source is trial-executed with `currency` bound to `'EUR'` and the
  model is persisted

#### Scenario: A source broken under its defaults is refused

- **WHEN** a raw-`sql` model with `sql`
  `SELECT * FROM missing_table WHERE currency = '{currency}'` and
  `query_variables: {currency: EUR}` is saved against a reachable datasource
- **THEN** the save fails and the model is not persisted

### Requirement: Non-sql-mode models are not trial-executed

The save-time SQL check SHALL apply only to raw-`sql` models. A `sql_table`-backed
model and a query-backed (`source_queries`) model SHALL NOT trigger the
trial-execute, preserving their existing save behavior.

#### Scenario: sql_table-backed model is not trial-executed

- **WHEN** a `sql_table`-backed model is saved
- **THEN** no raw-SQL trial-execute is performed and existing save behavior is
  unchanged

#### Scenario: Query-backed model is not affected

- **WHEN** a query-backed (`source_queries`) model is saved
- **THEN** the raw-SQL trial-execute is not performed and the existing
  query-backed cache validation is unchanged

### Requirement: Validation applies at every create and edit door

The save-time SQL check SHALL run at every door that creates or edits a model
through the engine — the REST create/update endpoints, the CLI create command,
and the MCP `create_dataset` and `edit_dataset` tools. Direct ingestion / YAML-load
persistence SHALL remain out of scope and unaffected.

#### Scenario: REST create with invalid SQL is rejected

- **WHEN** a raw-`sql` model with SQL invalid for a reachable datasource is
  submitted to the REST create endpoint
- **THEN** the request fails with a client error and the model is not persisted

#### Scenario: MCP create_model with invalid SQL is rejected

- **WHEN** the MCP `create_dataset` tool is called with a raw-`sql` model whose SQL
  is invalid for a reachable datasource
- **THEN** the tool returns an error message and the model is not persisted

#### Scenario: MCP edit_model changing sql to invalid is rejected and leaves the original intact

- **WHEN** the MCP `edit_dataset` tool changes a model's `sql` to SQL invalid for a
  reachable datasource
- **THEN** the tool returns an error message and the previously-persisted model
  is left unchanged

#### Scenario: Ingestion / YAML-load persistence is not subject to the check

- **WHEN** a model is persisted through the ingestion / YAML-load path
- **THEN** the save-time trial-execute is not performed

### Requirement: Aggregation formulas are parse-checked at save time

When a model is saved through any engine create or edit door, every model-defined
aggregation `expression` SHALL be parsed with its placeholders replaced, in the model's
datasource dialect (sqlglot's generic dialect when the datasource cannot be resolved —
the check is never skipped). A formula that does not parse, or that places a placeholder
in a non-expression position, SHALL fail the save with an error naming the model and the
aggregation, before anything is persisted or trial-executed. Placeholder names SHALL NOT
be checked at save time, since query-time arguments may legitimately supply them; but a
declared parameter the rendered formula never references (for a formula-less built-in, one
that is not among its own parameters), or a formula on the ranked `first`/`last`, SHALL
fail the save with a typed error naming the model, the aggregation and the parameter.
Ingestion / YAML-load persistence SHALL remain out of scope.

#### Scenario: Unparseable formula blocks the save

- **WHEN** a model declaring an aggregation with formula `SUM({value}` is saved through the
  MCP `create_dataset` tool
- **THEN** the tool returns an error naming the model and the aggregation
- **AND** the model is not persisted

#### Scenario: Query-time-only placeholder is accepted

- **WHEN** a model declaring an aggregation with formula `SUM({value} * {scale})` and no
  declared `scale` parameter is saved
- **THEN** the save succeeds

#### Scenario: A declared parameter the formula never references blocks the save

- **WHEN** a model declaring an aggregation with formula `SUM({value}) * {k}` and parameters
  `k` and `unused` is saved
- **THEN** the save fails with a typed error naming the model, the aggregation and `unused`
- **AND** the model is not persisted

#### Scenario: Edit introducing a broken formula leaves the original intact

- **WHEN** the MCP `edit_dataset` tool changes an aggregation's formula to `SUM({value}`
- **THEN** the tool returns an error and the previously-persisted model is unchanged

### Requirement: MCP create_model accepts model-defined aggregations

The MCP `create_dataset` tool SHALL accept an optional `aggregations` list of aggregation
definitions (the same shape `edit_dataset` upserts), persisting them on the created model
subject to the same save-time checks. Combining `aggregations` with `query` SHALL be
rejected like the other table-model parameters.

#### Scenario: Custom aggregation declared at creation

- **WHEN** `create_dataset` is called with a table model and an aggregation
  `{"name": "sum_sq", "expression": "SUM({value} * {value})"}`
- **THEN** the model is persisted with that aggregation and a query using
  `sum_sq(amount)` succeeds

### Requirement: Self-referencing query-backed models are rejected at save time
Saving a query-backed model whose `source_queries` reference the model itself, directly or
through other query-backed models, SHALL fail with the query-backed cycle error naming the ordered
cycle path. **BREAKING**: such models previously saved through a cached-SQL short-circuit.

#### Scenario: Direct self-reference
- **WHEN** a query-backed model `A` whose stage sources `A` is saved
- **THEN** the save fails with the cycle error naming `A -> A`

#### Scenario: Transitive self-reference
- **WHEN** query-backed model `A` sources `B` and `B` sources `A`, and `A` is saved
- **THEN** the save fails with the cycle error naming the path

### Requirement: Model source SQL must be read-only and parse with its placeholders as literals

A raw-`sql` model's source SHALL be a read-only query. Before any trial-execution
the source SHALL be statically parsed and admitted only when its root is a query
(SELECT / set-operation / subquery) with no data-modifying statement nested (e.g.
a data-modifying CTE). Anything else — a non-query statement (INSERT / UPDATE /
DELETE / MERGE / DDL / COPY / GRANT / CALL / …) or SQL that cannot be parsed at
all — SHALL be rejected with no database round-trip, so persisting a model can
never mutate the datasource and SQL the query generator could not run either
fails fast. A parameterized source (`{var}` / `{? ?}`) SHALL be parsed with each
placeholder standing for a literal, so a parameterized non-read-only statement is
rejected, a parameterized source that does not parse is rejected, and a placeholder
in a non-literal position is rejected with the literal-values error
(`queries/variables` › Mode-A surfaces bind variables as literals). The trial-execute that follows for a parsed read-only query
SHALL run read-only where the dialect supports it and SHALL always roll back.

#### Scenario: Data-modifying model SQL is rejected without executing

- **WHEN** a raw-`sql` model whose `sql` holds a data-modifying statement (e.g.
  `WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x`) is saved
- **THEN** the save fails with an error and the SQL is never executed against
  the datasource

#### Scenario: Unparseable (non-parameterized) model SQL is rejected without a database call

- **WHEN** a raw-`sql` model whose `sql` carries no placeholders and cannot be
  parsed is saved
- **THEN** the save fails with an error and no query is run against the datasource

#### Scenario: An identifier-position placeholder is rejected

- **WHEN** a raw-`sql` model whose `sql` has an identifier-position placeholder
  (e.g. `SELECT * FROM {table}`) is saved
- **THEN** the save fails with the literal-values error and no query is run against
  the datasource

#### Scenario: Parameterized data-modifying SQL is rejected

- **WHEN** a raw-`sql` model whose `sql` is data-modifying but carries a
  placeholder (e.g. `DELETE FROM orders WHERE id = {id}`) is saved
- **THEN** the save fails with an error and no query is run against the datasource

#### Scenario: The trial-execute cannot persist a mutation

- **WHEN** a raw-`sql` model is trial-executed at save time
- **THEN** the probe runs in a rolled-back transaction (read-only where the
  dialect supports it), so nothing it runs is committed

### Requirement: Saves judge what they add or change
A save through SLayer SHALL apply its save-time checks to every definition the save adds or changes, and SHALL run the broken-dependents analysis over every stored definition that depends on what changed, as saves do today; a save that breaks a stored model-scoped metric SHALL be refused as `models/semantic-model-documents` › Explicit changes never break a model-scoped metric specifies. A definition the save neither adds nor changes, and which depends on nothing the save changes, SHALL NOT be judged, so a stored definition that fails every query (allowed in a user-written document, `models/semantic-model-documents` › Entities SLayer cannot evaluate yet still load) never blocks an unrelated save. A definition SLayer is asked to add or change that is guaranteed to fail every query SHALL be refused, whether or not Ossie defines it.

#### Scenario: An unrelated edit beside a windowed metric
- **WHEN** a stored document holds a model-scoped metric using `OVER`, and `edit_dataset` changes the description of one of its datasets
- **THEN** the save succeeds and the windowed metric is unchanged

#### Scenario: Authoring a windowed metric saves; an unwindowable function is refused
- **WHEN** `edit_semantic_model` adds a model-scoped metric whose expression uses `OVER`
- **THEN** the save succeeds and a query naming the metric returns its value; a metric windowing a function Ossie does not window (`last(orders.amount, orders.order_date) OVER ()`) fails the save with a typed error naming the metric and the function

#### Scenario: Renaming a referenced field warns about dependents
- **WHEN** a save renames the document field `orders.amount` that a model-scoped metric reads
- **THEN** the save is refused naming the metric and `orders.amount`, and nothing is stored

### Requirement: Saves re-validate the whole dataset or datasource

Saving a dataset, saving a document dataset's SLayer extensions, and saving a datasource SHALL first validate the object in full, every nested part included, with the checks construction applies, before any canonicalization, dialect conversion, peer loading or write. An object these checks refuse SHALL be refused with the construction error and nothing SHALL be written. Runtime-only state the object carries SHALL take part in the check as it does at construction, and the saved object SHALL NOT be modified by the check.

#### Scenario: A dataset changed in place is refused on save
- **WHEN** a dataset is saved after a field duplicating another's name was appended to its fields, after a key was appended to one relationship's `from_columns` only, after a non-field value was appended to its fields, or after `"bogus"` was appended to one field's `allowed_aggregations`
- **THEN** each save is refused with the error construction raises for that state, and the store's write was never called

#### Scenario: Document dataset extensions are re-validated
- **WHEN** a document-declared dataset whose fields gained a duplicate name in place has its SLayer extensions saved
- **THEN** the save is refused with the construction error and the document is unchanged

#### Scenario: A datasource changed in place is refused on save
- **WHEN** a datasource is saved after a value that is not a granularity was appended to its granularities
- **THEN** the save is refused with the construction error and the store's write was never called

#### Scenario: A valid dataset with runtime-only state saves as before
- **WHEN** a dataset carrying a metric that loaded with a load warning, and a document-declared dataset, are saved unchanged
- **THEN** both saves succeed exactly as before this change

### Requirement: Enforced keys name declared keys of a table-backed dataset
Saving a dataset SHALL refuse an `enforced_keys` entry that is not one of its declared key
sets (its primary key, or one of its unique keys, of one field or several), one naming a field that is not a base column,
and any `enforced_keys` on a dataset backed by `sql` or a backing query. A save that changes
a dataset's `source`, backing query or datasource SHALL drop its `enforced_keys`;
one that makes a field an enforced key names no longer a base column, or a different one,
SHALL drop that key.

#### Scenario: An undeclared enforced key is refused
- **WHEN** a dataset with primary key `id` is saved with `enforced_keys: [[email]]` and `email`
  is not unique
- **THEN** the save fails naming the entry

#### Scenario: A composite unique key may be enforced
- **WHEN** a table-backed dataset with `unique_keys: [[first_name, last_name]]` is saved with `enforced_keys: [[first_name, last_name]]`
- **THEN** the save succeeds and a relationship onto both fields is trusted

#### Scenario: A query-backed dataset cannot carry enforced keys
- **WHEN** a dataset whose `source` is a query is saved with an enforced key
- **THEN** the save fails

#### Scenario: Repointing drops enforced keys
- **WHEN** a dataset recording `[customer_id]` as enforced is saved with a `source` naming
  another table
- **THEN** the stored dataset has no enforced keys

#### Scenario: An enforced key on a computed field is refused
- **WHEN** a dataset is saved with `enforced_keys: [[customer_id]]` and field `customer_id`
  has the expression `lower(email)`
- **THEN** the save fails naming the entry

#### Scenario: Re-pointing a key field drops its enforced key
- **WHEN** a dataset recording `[customer_id]` as enforced is saved with field `customer_id`
  reading another column, or a computed expression
- **THEN** the stored dataset no longer records `[customer_id]` as enforced

### Requirement: A custom aggregation named like a built-in warns
Saving a dataset with a custom aggregation whose name equals a built-in aggregation's name compared without case, but not exactly, SHALL succeed and SHALL return a warning naming the dataset, the aggregation and the built-in, saying that every surface runs the built-in under that name. An aggregation with exactly a built-in's name SHALL get no such warning. An aggregation named `count` in another case SHALL get this warning and the GraphQL name warning for the reserved name `count`.

#### Scenario: Another case
- **WHEN** a dataset with the aggregation `Sum` and the expression `MAX({value})` is saved
- **THEN** the save succeeds with one warning naming `Sum` and the built-in `sum`

#### Scenario: Count in another case
- **WHEN** a dataset with the aggregation `Count` and the expression `MAX({value})` is saved
- **THEN** the save succeeds with one warning naming `Count` and the built-in `count`, and one warning that the GraphQL API leaves `Count` out as a reserved name

#### Scenario: The exact name
- **WHEN** a dataset that defines `weighted_avg` with its `weight` set is saved
- **THEN** the save carries no such warning

### Requirement: A save returns the warnings of its engine's providers
An engine SHALL hold a list of save-warning providers, empty by default. After a dataset is saved, the engine SHALL give each provider the stored datasets as they were before the save, as they are after it, and the saved dataset, and SHALL return the warnings each provider gives with the save's other warnings, on every surface that saves through that engine. A provider SHALL never change or refuse a save: when a provider raises, the save SHALL still succeed, the error SHALL be logged, and the other providers' warnings SHALL be returned.

#### Scenario: No provider
- **WHEN** a dataset is saved through an engine with no provider registered
- **THEN** the save returns only the warnings the engine itself gives

#### Scenario: A provider's warning
- **WHEN** a provider that returns one warning is registered on an engine, and a dataset is saved through it
- **THEN** the save's warnings hold that warning, and the provider was given the datasets before the save, the datasets after it and the saved dataset

#### Scenario: A provider that raises
- **WHEN** a provider that raises and a provider that returns one warning are registered, and a dataset is saved
- **THEN** the dataset is stored, the save returns the second provider's warning, and the server log has the first provider's error

### Requirement: A query-backed dataset's keys come from its backing query
Saving a dataset backed by a backing query SHALL refuse a `primary_key` or `unique_keys` entry that is not one of
the keys its backing query determines, naming the entry. The keys a backing query determines SHALL be those of its
last stage: its grain, or the keys it derives when it does not group (`models/join-cardinality` › Stage outputs carry
their provable uniqueness). A key with a member whose name a derived field takes (`models/field-expressions` › A
query-backed dataset declares derived fields) SHALL NOT be one of them, in the stored dataset and wherever the dataset
is read. An annotation of a member (`models/field-expressions` › A query-backed dataset annotates an output column
under its name) SHALL leave every key the member is part of as it is without the annotation. The stored dataset SHALL
carry the keys its backing query determines, a derived key among its unique keys whichever entry declared it. A key
the backing query does not determine SHALL be refused whatever the data holds.

The refusal SHALL name what stops the key, at the first stage that loses it: a member that stage does not show
unchanged, or whose name a derived field takes; else the join that may repeat rows, by the alias whose rows it repeats, the alias it adds and its condition
as written, as the `repeated_rows` warning names them (`queries/joined-relations` › An aggregation over rows a join may
have repeated is warned); else the dataset, stage or alias that has no key.

#### Scenario: A key the backing query does not determine is refused
- **WHEN** a dataset backed by a query grouped by `status` is saved with `primary_key: [amount_sum]`
- **THEN** the save fails naming `[amount_sum]`

#### Scenario: A key the backing query determines is kept
- **WHEN** a dataset backed by a query grouped by `status` is saved with `primary_key: [status]`, or is loaded and
  saved again
- **THEN** the save succeeds and the stored dataset carries the keys its backing query determines

#### Scenario: An ungrouped backing query's key is inferred
- **WHEN** `cells` has primary key `[month, region]` and a dataset backed by `SELECT c.month AS month, c.region AS region, c.target AS target, coalesce(t.amount, 0) AS amount FROM cells c LEFT JOIN totals t ON t.month = c.month AND t.region = c.region`, `totals` a stage grouping `sales` by `month` and `region`, is saved with no key
- **THEN** the stored dataset has `unique_keys: [[month, region]]`

#### Scenario: A declared key an ungrouped backing query derives is kept
- **WHEN** that dataset, and one backed by `SELECT c.month AS month, c.region AS region, c.target AS target FROM cells c`, are each saved with `primary_key: [month, region]`
- **THEN** each save succeeds, and the stored dataset has `unique_keys: [[month, region]]` and no primary key

#### Scenario: A stored dataset gains its key when saved again
- **WHEN** such a dataset stored with no key by an earlier version is loaded, saved again, and then made the base of a composite
- **THEN** the stored dataset has the derived key and the composite saves

#### Scenario: A key lost to a join names the join
- **WHEN** a dataset backed by `SELECT o.id AS id, l.qty AS qty FROM orders o JOIN lines l ON l.order_id = o.id` is saved with `primary_key: [id]`
- **THEN** the save fails naming `[id]`, the alias `o` whose rows are repeated, the alias `l` and the condition `ON l.order_id = o.id`

#### Scenario: A key lost to an expression names the member
- **WHEN** a dataset backed by `SELECT CAST(c.month AS DATE) AS month, c.region AS region FROM cells c` is saved with `primary_key: [month, region]`
- **THEN** the save fails naming `[month, region]` and the member `month`, which the stage does not show unchanged

#### Scenario: A declared field over a key column drops the key
- **WHEN** a dataset backed by `SELECT c.month AS month, c.region AS region, c.target AS target FROM cells c` declares `region` = `substr(region, 1, 1)`, and again with `primary_key: [month, region]`
- **THEN** the first is stored with no key, and the second save fails naming `[month, region]` and the member `region`

#### Scenario: An annotated key column keeps the key
- **WHEN** a dataset backed by that statement, and one backed by the same rows grouped by `c.month` and `c.region`, each declares `month` = `month` with `meta: {provenance: copied}` and is saved with no key, and a composite is saved with each as its base
- **THEN** each stored dataset has the key over `[month, region]` it has without the declaration, its expansion carries the same key, and each composite saves

#### Scenario: A declared key over annotated columns is accepted
- **WHEN** the dataset backed by that statement declares `month` = `month` with that `meta` and is saved with `primary_key: [month, region]`
- **THEN** the save succeeds, and the stored dataset has `unique_keys: [[month, region]]` and no primary key

#### Scenario: Every column annotated
- **WHEN** a dataset backed by `SELECT c.month AS month, c.region AS region FROM cells c` declares `month` = `month` and `region` = `region`, each with that `meta`
- **THEN** the stored dataset has `unique_keys: [[month, region]]`

#### Scenario: Another spelling or a filter over a key column drops the key
- **WHEN** the dataset backed by that statement declares, on DuckDB, `month` = `"Month"`, and again `month` = `month` with `filter: region = 'north'`
- **THEN** each is stored with no key

#### Scenario: A dataset annotated under an earlier version regains its key
- **WHEN** a dataset stored by an earlier version with `month` annotated, no key and `month` typed `String`, is loaded and its own fields are saved again
- **THEN** the stored dataset has `unique_keys: [[month, region]]`, `month` is typed `Date`, and it keeps its `meta`

#### Scenario: A key lost in an earlier stage names that stage
- **WHEN** a dataset's last stage selects `month` and `region` from stage `held`, a `UNION ALL` of two stages, and is saved with `primary_key: [month, region]`
- **THEN** the save fails naming `[month, region]` and the stage `held`, which has no key

### Requirement: Enforced non-null fields name unique-key members of a table-backed dataset
A dataset's `enforced_not_null` SHALL list the fields whose source columns the database enforces as `NOT NULL`, each named once. Saving a dataset SHALL refuse an entry that is not a member of one of its unique keys, one naming a field that is not a base column or that has a `filter`, and any entry on a dataset backed by `sql` or a backing query. A save that changes a dataset's `source`, backing query or datasource SHALL drop its `enforced_not_null`; one that makes an entry's field read another column or a computed expression, or gives it a `filter`, SHALL drop that entry.

#### Scenario: An entry naming no unique-key member is refused
- **WHEN** a dataset with primary key `[id]` and `unique_keys: [[email]]` is saved with `enforced_not_null: [city]`
- **THEN** the save fails with a typed error naming the entry `city`

#### Scenario: A unique-key member may be recorded
- **WHEN** a table-backed dataset with `unique_keys: [[first_name, last_name]]` is saved with `enforced_not_null: [first_name, last_name]`
- **THEN** the save succeeds and a grain covering `[first_name, last_name]` determines the dataset

#### Scenario: A query-backed dataset cannot record enforced non-null fields
- **WHEN** a dataset whose `source` is a query is saved with an `enforced_not_null` entry
- **THEN** the save fails

#### Scenario: Repointing drops the record
- **WHEN** a dataset recording `email` in `enforced_not_null` is saved with a `source` naming another table
- **THEN** the stored dataset has no `enforced_not_null`

#### Scenario: Re-pointing a recorded field drops its entry
- **WHEN** a dataset recording `email` in `enforced_not_null` is saved with field `email` reading another column, or the expression `lower(contact)`
- **THEN** the stored dataset no longer lists `email` in `enforced_not_null`

#### Scenario: A filtered field holds no enforced non-null record
- **WHEN** a dataset recording `email` in `enforced_not_null` is saved with field `email` given `filter: "enabled = true"`
- **THEN** the stored dataset no longer lists `email` in `enforced_not_null`, and saving `enforced_not_null: [email]` while `email` keeps that filter fails

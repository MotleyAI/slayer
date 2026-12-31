## ADDED Requirements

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

## MODIFIED Requirements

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

## ADDED Requirements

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

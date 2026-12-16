## MODIFIED Requirements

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

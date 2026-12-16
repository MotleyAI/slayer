## ADDED Requirements

### Requirement: A structured source names its table by its parts
A dataset `source` of the form `{kind: table, identifier: [...]}` SHALL name the table whose name parts, outermost first, are exactly the `identifier` parts: each part one name as stored, matched exactly whatever its case, a `.` or a quote within a part literal. It SHALL name the same table as the string source whose parts are those names, each quoted, and every reader of a dataset's table (query generation, ingestion, schema-drift validation, import typing) SHALL read it so. The dataset's `sql_table` SHALL be shown in the spelling "A stored table name reads with SLayer's identifier rule" reads as that table, quoting only the parts that rule would not read exactly. A `source` object whose `kind` is not `table` SHALL make the document invalid with a typed error naming the dataset and the kind and stating that SLayer supports `table`.

#### Scenario: A part holding a dot
- **WHEN** on DuckDB a document dataset has `source: {kind: table, identifier: [main, eu.customers]}` and schema `main` holds a table `eu.customers`
- **THEN** a query on the dataset returns that table's rows, and `validate_datasets` reports no drift for it

#### Scenario: A part is exact whatever its case
- **WHEN** on Postgres a document dataset has `source: {kind: table, identifier: [public, Orders]}`, and the schema `public` holds the tables `orders` and `"Orders"`
- **THEN** a query on the dataset reads the table `Orders`

#### Scenario: A structured and a string source name one table
- **WHEN** two datasets have `source: {kind: table, identifier: [public, orders]}` and `source: public.orders` on Postgres
- **THEN** both read the table `orders` of schema `public`

#### Scenario: An unsupported kind is refused
- **WHEN** a document dataset has `source: {kind: view, identifier: [v]}`
- **THEN** the document is invalid with a typed error naming the dataset and `view`

### Requirement: An edit keeps the shape of a dataset's source
A save that changes a dataset's table SHALL write its `source` in the shape the stored source has: a structured source as `{kind: table, identifier: [...]}` whose parts are the names the new `sql_table` reads as on the datasource ("A stored table name reads with SLayer's identifier rule": a quoted part or an unquoted part holding an upper-case letter as written, any other unquoted part as the database folds it), and a string source per "Every stored source names the table SLayer reads". A save that does not change the dataset's table SHALL leave its `source` as written. A dataset changed to a query SHALL store its query as a string `source`. A new dataset SLayer writes (a save without a stored source, ingestion, an importer, the stored-format upgrade) SHALL store a string `source`.

#### Scenario: Renaming the table of a structured source
- **WHEN** on Postgres a document dataset with `source: {kind: table, identifier: [public, orders]}` has its `sql_table` edited to `sales."Order Items"`
- **THEN** its stored `source` is `{kind: table, identifier: [sales, Order Items]}`, and a query reads that table

#### Scenario: An unrelated edit keeps the source
- **WHEN** the description of a dataset with a structured source is edited
- **THEN** its stored `source` is unchanged

#### Scenario: Ingestion writes strings
- **WHEN** a datasource is ingested
- **THEN** every new dataset's stored `source` is a string

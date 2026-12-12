## ADDED Requirements

### Requirement: The client reports the database's name equality

A client SHALL provide `name_equality()`, reporting how the database compares catalog, schema and table names, as `models/table-names` defines each database's name equality, read from the live connection wherever it depends on a server or session setting (MySQL's `lower_case_table_names`, SQL Server's server and database collations, Snowflake's `QUOTED_IDENTIFIERS_IGNORE_CASE`, BigQuery's case-insensitive datasets). Every statement it sends for this SHALL be a read, built as SLayer builds every statement, and SHALL leave the session as it found it. A read that fails SHALL report exact comparison, the connection recovered for the next call; a failure meaning the database is unreachable or refused the credentials SHALL raise as every metadata read does. SLayer SHALL treat a client that predates `name_equality()` as comparing names exactly. `DelegatingSqlClient` SHALL forward it, and the client conformance check SHALL exercise it.

#### Scenario: A case-insensitive MySQL server is reported
- **WHEN** the default client is connected to a MySQL server with `lower_case_table_names=1`
- **THEN** `name_equality()` reports schema and table names compared after lower-casing

#### Scenario: A SQL Server collation is reported per level
- **WHEN** the default client is connected to a SQL Server database with collation `Latin1_General_CS_AS` on a server with collation `SQL_Latin1_General_CP1_CI_AS`
- **THEN** `name_equality()` reports catalog names compared without case and schema and table names compared exactly

#### Scenario: A failed read compares exactly
- **WHEN** the database rejects the statement reading its name equality for a reason other than being unreachable
- **THEN** `name_equality()` reports exact comparison, and the next metadata read on the client succeeds

#### Scenario: A client predating the method
- **WHEN** a custom client implements every other contract method but not `name_equality()`, and its datasource is ingested
- **THEN** ingestion succeeds, comparing names exactly

#### Scenario: A delegating client forwards the name equality
- **WHEN** a `DelegatingSqlClient` subclass does not override `name_equality()`
- **THEN** it is served by the wrapped client

#### Scenario: Conformance exercises the name equality
- **WHEN** the client conformance check runs against the default client
- **THEN** it reports a result for reading the name equality

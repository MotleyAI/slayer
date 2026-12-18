## ADDED Requirements

### Requirement: A MotherDuck datasource behaves as a DuckDB datasource
Every requirement that states what SLayer plans, emits, returns, types or ingests on DuckDB SHALL hold on a
`motherduck` datasource: the same queries SHALL plan, and the same rows SHALL return with the same logical types, save
these differences, which SHALL be the only ones:

- the statement timeout is enforced by the client, and each statement runs in a transaction that begins read-only,
  as this spec states for `motherduck`;
- a function or construct MotherDuck's server cannot run as DuckDB's SQL SHALL be translated by MotherDuck's dialect
  where a translation returns DuckDB's result, and otherwise SHALL fail at plan time with a typed error naming it and
  the database, listed per function in the database support documentation.

How a `motherduck` datasource connects, and what its connections may do, are this spec's `motherduck` requirements;
the DuckDB requirements on local database files and in-memory databases SHALL NOT apply to it.

A value MotherDuck's endpoint sends in another form than in-process DuckDB returns it (a STRUCT, MAP or nested list
sent as text) SHALL be read as the value DuckDB returns.

#### Scenario: A portable library function returns DuckDB's value
- **WHEN** the portable library matrix runs on a `motherduck` datasource and on a `duckdb` one over the same rows
- **THEN** each case returns the same value with the same logical type on both

#### Scenario: A list field filters as on DuckDB
- **WHEN** a query filters a list field by an element on a `motherduck` datasource
- **THEN** it keeps the rows DuckDB keeps

#### Scenario: A time of day keeps its microseconds
- **WHEN** a query projects a time of day `12:34:56.123456` on a `motherduck` datasource
- **THEN** the cell is `12:34:56.123456`

#### Scenario: A window frame returns DuckDB's rows
- **WHEN** each window function and frame case runs on a `motherduck` datasource
- **THEN** it returns the rows it returns on DuckDB

#### Scenario: A nested list reads as a list
- **WHEN** a query returns a list of lists on a `motherduck` datasource
- **THEN** the cell is the list of lists DuckDB returns, not its text

#### Scenario: An exact decimal quotient returns DuckDB's decimal
- **WHEN** the exact-decimal scenarios (a decimal sum, a constant factor, a rounded and a truncated quotient with its
  tie and near-tie) run on a `motherduck` datasource
- **THEN** each returns the decimal DuckDB returns, never a float

#### Scenario: ARRAY_AGG keeps its NULL elements
- **WHEN** the `ARRAY_AGG` checks run on a `motherduck` datasource
- **THEN** each returns the list DuckDB returns, NULL elements included

#### Scenario: Ingestion matches DuckDB
- **WHEN** a MotherDuck database holding tables with a primary key, a foreign key, list columns and comments is
  ingested
- **THEN** the datasets carry the types, relationships and descriptions ingestion gives the same tables on DuckDB

#### Scenario: Drift is detected
- **WHEN** a column of an ingested MotherDuck table is dropped and a query reads it
- **THEN** the query fails with the drift error DuckDB gives

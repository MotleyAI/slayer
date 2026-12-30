## ADDED Requirements

### Requirement: Money columns are typed Decimal

A column whose database type is Postgres `money` or SQL Server `MONEY` / `SMALLMONEY` SHALL be typed `Decimal` by reflection, by ingestion and by the column-type probe alike — a SQLAlchemy type, an information-schema string, a cursor description and a result description — keeping its raw database type.

#### Scenario: Every reading of a money type is Decimal

- **WHEN** a money column is read as the SQLAlchemy types `postgresql.MONEY`, `mssql.MONEY` and `mssql.SMALLMONEY`, as the type strings `money`, `MONEY` and `SMALLMONEY`, as a Postgres cursor description of type `money`, and as a SQL Server result description naming `money` or `smallmoney`
- **THEN** each is typed `Decimal` and keeps its raw database type

#### Scenario: A probed money column is Decimal

- **WHEN** the column-type probe reads `SELECT amount, amount * 2 AS doubled FROM ledger` on Postgres, `amount` a `money` column
- **THEN** both columns are typed `Decimal` with the database type `money`

### Requirement: A Postgres money column is read as a decimal

On Postgres, a field whose database type is `money` SHALL be read as `numeric` wherever SLayer reads it — a projection, a filter, an order key, a group key, a join key, an aggregate, a row-level security predicate, a stage boundary, a query-backed dataset's column, a field defined over it, and a profile sample — whatever the field's declared datatype, and at most once per read. Its values SHALL be returned as exact decimals, never as locale text, and every aggregation, comparison and arithmetic over it SHALL execute, typed as `queries/exact-decimals` types its declared datatype (`avg` is `Float`). A definition's own database SQL (Mode A) SHALL keep reading the column as the database holds it. A cast the author writes to `money` SHALL keep the database's own conversion (`queries/casts`).

Scenario data: on Postgres, table `pay(id, amt, grp)` with `amt` a `money` column and rows (1, 10.50, `a`), (2, 1234.25, `a`), (3, 99.00, `b`), ingested.

#### Scenario: Ingestion types money as a decimal

- **WHEN** `pay` is ingested
- **THEN** the field `amt` is typed `Decimal` and keeps the database type `money`

#### Scenario: Values are decimals

- **WHEN** a query lists `pay.id` and `pay.amt`, ordered by `pay.amt`
- **THEN** the values are the decimals `10.50`, `99.00` and `1234.25`, in that order, none of them text

#### Scenario: Aggregates and arithmetic execute

- **WHEN** a query selects `sum(pay.amt)`, `avg(pay.amt)`, `min(pay.amt)` and `sum(pay.amt) * 2`
- **THEN** they are the decimal `1343.75`, the float `447.9166…`, the decimal `10.50` and the decimal `2687.50`

#### Scenario: Filters and groups

- **WHEN** a query filters `pay.amt > 50` and selects `sum(pay.amt)` grouped by `pay.grp`
- **THEN** group `a` is `1234.25` and group `b` is `99.00`

#### Scenario: SLayer SQL over money

- **WHEN** the SLayer SQL statement `SELECT grp, avg(amt) AS a, sum(amt) AS s FROM pay WHERE amt > 50 GROUP BY grp` runs
- **THEN** it executes and `s` is `1234.25` for `a` and `99.00` for `b`

#### Scenario: A field declared Float over money

- **WHEN** the field `amt` is declared `Float` and a query selects `avg(pay.amt)` and `sum(pay.amt)`
- **THEN** both execute and return numbers, never text, equal to `447.9166…` and `1343.75`

#### Scenario: A join on a money key

- **WHEN** a dataset `tiers(amt money, label)` holding (10.50, `low`) and (1234.25, `high`) is related to `pay` on `amt` and a query lists `pay.id` with `pay.tiers.label`
- **THEN** rows 1 and 2 carry `low` and `high` and row 3 carries NULL

#### Scenario: A row-level security predicate on money

- **WHEN** a session policy restricts `pay` to `amt` IN (10.50, 99.00) and a query selects `sum(pay.amt)`
- **THEN** the value is the decimal `109.50`

#### Scenario: A field defined over money

- **WHEN** `pay` has a field `double_amt` whose database SQL is `amt * 2` and whose database type is `money`, and a query selects `sum(pay.double_amt)`
- **THEN** the value is the decimal `2687.50`

#### Scenario: Across a stage boundary

- **WHEN** a first stage selects `sum(pay.amt)` by `pay.id` and a second stage filters that column above `50` and sums it
- **THEN** the second stage's value is the decimal `1333.25`, and the generated SQL casts the money column to `numeric` once

#### Scenario: A query-backed dataset over money

- **WHEN** a query-backed dataset is defined by `SELECT id, amt FROM pay` and a query selects `avg` and `sum` of its `amt`
- **THEN** its `amt` column is typed `Decimal`, both execute, and `sum` is the decimal `1343.75`

#### Scenario: Profile samples are numbers

- **WHEN** `pay` is inspected with its samples
- **THEN** the sample values and the minimum and maximum of `amt` are numbers, and the profiling SQL reads the column as `numeric`

#### Scenario: An author's cast to money

- **WHEN** a dimension on Postgres is `CAST(pay.id AS MONEY)`
- **THEN** the generated SQL casts to `money` and the value is the database's own conversion

## MODIFIED Requirements

### Requirement: A cast's result type is inferred

A cast SHALL type as SLayer's data type for its target: the integer family as INT; floating-point and `REAL` as DOUBLE; `DECIMAL` and `NUMERIC`, with or without a precision and scale, as Decimal (`queries/exact-decimals`); character types as TEXT; `BOOLEAN` as BOOLEAN; `DATE` as DATE; `TIMESTAMP` and `DATETIME` as TIMESTAMP; `TIME`, with or without a precision and without a time zone, as the time of day (`queries/time-of-day`); any other type, a time type with a time zone included, as UNKNOWN. The target SHALL be read as Postgres spells it, and as the target dialect spells it only when Postgres does not know the type (`UBIGINT`, `UInt32`), so a type word means the same on every dialect. A cast to `T[]` SHALL type as a list whose elements have `T`'s type (UNKNOWN elements when `T` maps to UNKNOWN), usable wherever a list column is. The inferred type SHALL drive checking and the query plan's types exactly as a column's declared type does.

#### Scenario: Cast to DATE is a date operand

- **WHEN** a dimension is `date_diff('day', CAST(created_txt AS DATE), DATE '2025-01-01')` over a TEXT column `created_txt`
- **THEN** it binds without a date-operand type error and the query plan reports INT

#### Scenario: Unknown target type

- **WHEN** a dimension is `CAST(payload AS JSON)` on Postgres
- **THEN** it renders and its planned type is UNKNOWN

#### Scenario: Array cast is a list of its element type

- **WHEN** a dimension on Postgres is `contains(CAST(codes AS INT[]), 3)`
- **THEN** it binds, the cast is planned as a list of INT, and the dimension is true for rows whose array holds 3

#### Scenario: Unsigned integer is an integer

- **WHEN** a dimension on MySQL is `CAST(amount AS INT UNSIGNED)`
- **THEN** its planned type is INT

#### Scenario: Vendor type name

- **WHEN** a dimension is `CAST(amount AS UBIGINT)` on DuckDB and `CAST(amount AS UInt32)` on ClickHouse
- **THEN** each one's planned type is INT

#### Scenario: A type word means the same on every dialect

- **WHEN** a dimension on SQL Server is `TRY_CAST(created_txt AS TIMESTAMP)`
- **THEN** its planned type is TIMESTAMP and it converts to SQL Server's timestamp type, not its `ROWVERSION` synonym

#### Scenario: Cast to a decimal type is a Decimal

- **WHEN** dimensions are `CAST(amount AS DECIMAL(10,2))`, `CAST(amount AS NUMERIC)` and `CAST(amount AS DOUBLE)`
- **THEN** the first two are planned as `Decimal` and the third as DOUBLE

#### Scenario: Cast to TIME is a time of day

- **WHEN** dimensions on Postgres are `CAST(opened_txt AS TIME)`, `CAST(opened_txt AS TIME(3))` and `CAST(opened_txt AS TIME WITH TIME ZONE)`
- **THEN** the first two are planned as `Time` and the third as UNKNOWN

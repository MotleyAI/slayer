## MODIFIED Requirements

### Requirement: JSON inputs

`x` SHALL be a TEXT expression or a column of the database's native JSON type (Postgres `json` / `jsonb`, MySQL / DuckDB / BigQuery `JSON`, Snowflake `VARIANT` / `OBJECT` / `ARRAY`, ClickHouse `JSON`, Redshift `SUPER`); ingestion SHALL record such a column's database type so its native form is read. A column whose database type is not recorded SHALL be read as TEXT. On Redshift, `x` SHALL be a `SUPER` column: Redshift navigates no JSON held as text, so a TEXT `x` SHALL be refused at plan time with a typed error naming `json_value` and Redshift, on execution and dry run alike.

#### Scenario: Native JSON column

- **WHEN** a Postgres table has a `jsonb` column `payload`, its model is ingested, and a dimension is `json_value(payload, '$.a')`
- **THEN** the query runs and yields the value at `$.a`

#### Scenario: Snowflake VARIANT

- **WHEN** a Snowflake table has a `VARIANT` column `payload`, its model is ingested, and a dimension is `json_value(payload, '$.a' RETURNING INT)`
- **THEN** the query runs and an unconvertible value yields NULL

#### Scenario: Redshift SUPER

- **WHEN** a Redshift table has a `SUPER` column `payload` holding objects, its model is ingested, and the dimensions are `json_value(payload, '$.a')` and `payload ->> 'a'`
- **THEN** the query runs, and both yield the value at `$.a` as on a Postgres `jsonb` column

#### Scenario: Redshift JSON text is refused

- **WHEN** a Redshift query has the dimension `json_value(t.doc, '$.a')` or `t.doc ->> 'a'` over a `VARCHAR` column `doc`
- **THEN** it fails at plan time with a typed error naming `json_value` and Redshift, and no SQL reaches the database

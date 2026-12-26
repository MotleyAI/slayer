## MODIFIED Requirements

### Requirement: A JSON-typed result cell is the database's JSON text

A result column SHALL be JSON-typed when its type, read from the statement's result, is one of the database's JSON
types (Postgres `json` and `jsonb`; DuckDB's and MotherDuck's `JSON`; Snowflake's `VARIANT` and `OBJECT`; Redshift's
`SUPER`; the database's `JSON` type elsewhere), wrapped (`Nullable(JSON)`) or not, in any spelling case. A list whose
elements are of a JSON type SHALL be a list of JSON-typed elements. A Snowflake `ARRAY`, and a Redshift `SUPER` column
SLayer types as a list, SHALL stay a list.

Every non-NULL cell, and every non-NULL list element, of a JSON type SHALL be read as the JSON text the database
returned for it, verbatim, on every dialect and driver, on every engine SLayer builds, synchronous or asynchronous. A JSON
`null` SHALL be read as the text `null`, distinct from SQL NULL, which SHALL be read as NULL; on Redshift, which
itself stores a top-level JSON `null` as SQL NULL, such a cell SHALL be read as NULL. No JSON-typed value
SHALL be read as a value the driver decoded from that text, nor as text re-written from such a value. Python callers
of SLayer's SQL client SHALL receive each such value as a string holding that text.

A cell whose column type the result does not name as a JSON type SHALL be read as the driver returns it.

A cell read through an engine the caller supplies SHALL be read as that engine's driver returns it.

#### Scenario: A JSON object on DuckDB, MotherDuck and Postgres
- **WHEN** `SELECT '{"a":1}'::JSON` runs on DuckDB and on MotherDuck, and `SELECT '{"a":1}'::json` and
  `SELECT '{"a":1}'::jsonb` run on Postgres through each supported driver
- **THEN** the client returns a string holding the server's JSON text for each cell (`{"a":1}` on DuckDB, MotherDuck
  and Postgres `json`; `{"a": 1}` on Postgres `jsonb`), and MCP `format="json"` carries the object `{"a": 1}`

#### Scenario: JSON null is not SQL NULL
- **WHEN** a JSON-typed column returns a JSON `null` in one row and SQL NULL in another
- **THEN** the client returns the text `null` for the first and NULL for the second; csv / markdown and the CLI
  table show `null` and an empty cell, the Postgres wire sends the text `null` and SQL NULL, and every JSON output
  carries `null` for both

#### Scenario: JSON scalars keep their JSON text
- **WHEN** JSON-typed cells hold the JSON string `"abc"` and the JSON number `12345678901234567890.12`
- **THEN** the client returns the texts `"abc"` (quotes included) and `12345678901234567890.12`; every JSON output
  carries the string `abc` and the number with those exact digits

#### Scenario: Lists of JSON
- **WHEN** a Postgres `jsonb[]` or DuckDB `JSON[]` cell holds the elements `{"b":2}`, JSON `null` and SQL NULL
- **THEN** the client returns a list whose first two elements are the JSON texts `{"b": 2}` (Postgres) or `{"b":2}`
  (DuckDB) and `null`, and whose third is NULL

#### Scenario: Snowflake semi-structured columns
- **WHEN** a Snowflake query returns a `VARIANT`, an `OBJECT` and an `ARRAY` column
- **THEN** the `VARIANT` and `OBJECT` cells are read as their JSON text and the `ARRAY` cell is read as a list

#### Scenario: A column the result does not type as JSON
- **WHEN** a result column's type is not one of the database's JSON types, or the result names no type for it
- **THEN** its cells are read as the driver returns them

#### Scenario: A caller-supplied engine
- **WHEN** SLayer's SQL client runs on an engine the caller passed in, and a result column is of a JSON type
- **THEN** its cells are read as that engine's driver returns them, and the caller's engine is not reconfigured

#### Scenario: Redshift SUPER cells
- **WHEN** a Redshift query returns a `SUPER` column holding `{"a":1}`, the JSON string `"abc"`, a top-level JSON
  `null` and SQL NULL, through each supported driver
- **THEN** the client returns the server's JSON text for the first two cells and NULL for the other two, and MCP
  `format="json"` carries the object `{"a": 1}`, the string `abc`, `null` and `null`

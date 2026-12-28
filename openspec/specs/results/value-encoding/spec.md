# results/value-encoding Specification

## Purpose
Defines how every output path — MCP json / csv / markdown, REST `/query`, the CLI, the Postgres wire and Arrow
Flight — writes each result value, so one value reads the same wherever it is returned.

## Requirements

### Requirement: One encoding of each result value, in a JSON form and a text form

Every result value SHALL have one JSON form and one text form, used by every output path unless its caller opts in
to display formats (Requirement: Display formats are an explicit opt-in). The JSON form SHALL be
used by MCP `format="json"`, REST `/query` and the CLI's json output, and inside every list and JSON text. The text
form SHALL be used by MCP `format="csv"` / `"markdown"`, the CLI's table output, Postgres-wire text-typed columns
and Arrow Flight UTF-8 columns. The forms SHALL be:

| Value | JSON form | Text form |
|---|---|---|
| list | JSON array of its elements' JSON forms | that JSON array's text |
| JSON text (a JSON-typed cell) | the JSON value the text holds, written with the server's text verbatim; text that is not strictly valid JSON is written as a JSON string | the server's JSON text verbatim |
| JSON object (a dict) | JSON object, keys as strings | that JSON object's text |
| UUID | its canonical string | the same string |
| bytes | the string `\x` followed by lowercase hex digits | the same `\x…` text |
| interval | an ISO-8601 duration string (`P1DT2H3M4.5S`; a negative interval prefixed `-`) | the same duration |
| decimal | a JSON number with exactly the decimal's digits, never rounded through a float | the decimal's exact digits |
| non-finite number (NaN, ±Infinity, float or decimal) | `null` | a scalar cell: `NaN` / `Infinity` / `-Infinity`; inside a list or JSON text: `null` |
| date / timestamp | ISO-8601 string (a timestamp with a time zone keeps its offset) | ISO-8601 text |
| text / integer | the JSON string / number | as before |
| boolean | `true` / `false` | `true` / `false`; a Postgres-wire boolean column keeps its native `t` / `f` |
| NULL | `null` | an empty cell in csv / markdown / the CLI table; SQL NULL on the Postgres wire; null on Arrow Flight |

Strictly valid JSON SHALL exclude the non-standard constants `NaN`, `Infinity` and `-Infinity`. Every JSON form SHALL
be valid JSON.

#### Scenario: UUID list
- **WHEN** a query returns `collect(id)` over a UUID column on DuckDB
- **THEN** `format="json"` returns a JSON array of the UUID strings, and csv / markdown, the Postgres wire and Arrow
  Flight return that array's JSON text

#### Scenario: Exact decimals
- **WHEN** a query returns the decimal `12345678901234567890.12` in a cell and inside a list
- **THEN** every JSON output carries the number `12345678901234567890.12` with those exact digits, and every text
  output carries `12345678901234567890.12`

#### Scenario: Non-finite numbers in JSON
- **WHEN** a result holds a NaN cell and a list `[1.5, NaN, Infinity]`
- **THEN** `format="json"` and REST return valid JSON with `null` for each non-finite number, while the Postgres
  wire returns the scalar cell as `NaN`

#### Scenario: Bytes and intervals
- **WHEN** a result holds the bytes `DE AD BE EF` and an interval of 1 day 2 hours
- **THEN** every output path carries `\xdeadbeef` and `P1DT2H`

#### Scenario: JSON objects
- **WHEN** a JSON-typed column (a Postgres `jsonb` among them) returns `{"a": [1, "x"]}`
- **THEN** every JSON output carries that object and every text output (including the Postgres wire and Arrow
  Flight) carries the server's JSON text, never a programming-language representation

#### Scenario: JSON text that is not strictly valid JSON
- **WHEN** a JSON-typed cell's text is `NaN`, empty or otherwise not strictly valid JSON
- **THEN** every JSON output carries it as a JSON string and stays valid JSON, and every text output carries the text
  verbatim

#### Scenario: Same value on every path
- **WHEN** the same result is returned through MCP json, csv and markdown, REST, the CLI, the Postgres wire and Arrow
  Flight, with no display-format opt-in
- **THEN** each value's text is identical across the text-form paths and each value's JSON is identical across the
  JSON-form paths

#### Scenario: A column with a number format keeps the same value on every path
- **WHEN** a result's columns carry number formats (integer, float without precision, currency, percent) and hold
  `275165`, `0.13912`, the decimal `12345678901234567890.12`, the integer `2**70`, NaN, Infinity and NULL, returned
  with no display-format opt-in
- **THEN** each value's text is identical across MCP csv and markdown and the CLI table, and each value's JSON is
  identical across MCP json, REST and the CLI's json output: the exact digits, `NaN` / `Infinity` in text and
  `null` in JSON, and an empty text cell for NULL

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

### Requirement: Display formats are an explicit opt-in

A column's number format (K/M notation, significant figures, a currency symbol, a percent) SHALL be applied to a
result value only when the caller explicitly asks for it: `slayer query --formatted` and the Python response's
markdown rendering with `formatted=True`. MCP tools and `inspect` SHALL NOT offer or apply it: every value they
return is in its text or JSON form, and a markdown result still names each column's format in its attributes notes.
Under the opt-in, each numeric cell whose column has a number format SHALL be written as its display text — in JSON
output as a JSON string of that text — and every other cell in its usual form.

#### Scenario: An exact count in MCP markdown
- **WHEN** MCP `query` is called with `{"metrics": ["count(orders.*)"]}` and no `format`, and the count is `275165`
  with an integer format
- **THEN** the table cell is `275165`, and the attributes notes still list `orders._count: format=(type=integer)`

#### Scenario: Exact currency and float values in MCP markdown
- **WHEN** MCP `query` returns, in markdown, a currency metric of `193647.33` and a float metric without precision
  of `0.13912`
- **THEN** the cells are `193647.33` and `0.13912`, identical to the csv cells

#### Scenario: inspect's data profile is exact
- **WHEN** `inspect` with `compact=false` profiles a dataset whose sample holds a value of `275165` in a field with an
  integer format
- **THEN** the data profile shows `275165`

#### Scenario: Python markdown opts in to display formats
- **WHEN** a response holding a currency metric of `193647.33` is rendered as markdown in Python, once by default and
  once with `formatted=True`
- **THEN** the default cell is `193647.33` and the opted-in cell is `$193.65K`

## MODIFIED Requirements

### Requirement: Every dialect translates a library function or refuses it

Each dialect SHALL run a portable library function — the string, math, `greatest` / `least`, `split_part`, `LIKE` / `ILIKE`, `json_value` and regex functions, their operator and alias spellings, and `TRY_CAST` with the text-to-number coercion that reads through it — only where SLayer holds a translation written for that dialect. On any other dialect the query SHALL fail at plan time, before SQL reaches the database, with a typed error naming the function and the database, on execution and dry run alike; SQL written for another database SHALL never be emitted. Tier-1 dialects translate the whole library (subject to version gates, and MySQL's and MariaDB's refusal of `regexp_count`, which neither has a translation for). Athena translates what Presto does. Spark translates the whole library. Databricks translates what Spark does except `current_time`. Redshift and Oracle translate `like`, `ilike`, `trim`, `ltrim`, `rtrim`, `replace`, `instr` / `strpos`, `greatest` and `least`, and refuse every other library function and `TRY_CAST`. `docs/database-support.md` SHALL list, per dialect, the functions it translates, and SHALL agree with the code.

#### Scenario: Refused on a Tier-2 database

- **WHEN** a query on a Redshift datasource has the dimension `json_value(payload, '$.a')`
- **THEN** it fails at plan time with a typed error naming `json_value` and Redshift, and no SQL is emitted

#### Scenario: Translated on a Tier-2 database

- **WHEN** a query on a Databricks datasource filters `code LIKE 'a\_%'`
- **THEN** the SQL is Databricks SQL and keeps `'a_1'` but not `'ab1'`

#### Scenario: Spellings share the decision

- **WHEN** a query on an Oracle datasource filters `notes ~ 'paid'`, or has the dimension `payload ->> 'a'`
- **THEN** it fails at plan time naming the regex or JSON function and Oracle, as `regexp_like` and `json_value` do

#### Scenario: Coercion needs TRY_CAST

- **WHEN** a query on an Oracle datasource filters `amount_txt > 100` with `amount_txt` a TEXT column
- **THEN** it fails at plan time with a typed error naming the text-to-number comparison and Oracle

#### Scenario: Presto gets Presto SQL

- **WHEN** a query on a Presto or Athena datasource has the dimension `regexp_extract(notes, 'paid(.*)late', 1)` and the dimension `json_value(payload, '$.a.b')`
- **THEN** the SQL uses Presto's own regex and JSON functions, contains no Postgres-only function, and its pattern makes `.` match newlines

#### Scenario: Every dialect and function is decided

- **WHEN** any registered dialect meets any library function
- **THEN** the dialect either emits its own SQL for it or refuses it with the typed error, and the test suite fails on any other outcome

#### Scenario: regexp_count on MySQL

- **WHEN** a query on a MySQL datasource has the dimension `regexp_count(code, 'a')`
- **THEN** it fails at plan time with a typed error naming `regexp_count` and MySQL, on execution and dry run alike

#### Scenario: regexp_count on MariaDB

- **WHEN** a query on a MariaDB datasource has the dimension `regexp_count(code, 'a')`
- **THEN** it fails at plan time with a typed error naming `regexp_count` and MariaDB, on execution and dry run alike

#### Scenario: MariaDB translates the rest of the library

- **WHEN** a query on a MariaDB datasource has the dimensions `regexp_extract(code, '(x)?b', 1)`, `TRY_CAST(code AS INT)` and `json_value(payload, '$.flag')`, and the filter `code ~ 'b'`, over rows holding (`code`, `payload`) `('ab', '{"flag": true}')` and `('12b', '{"flag": false}')`
- **THEN** it runs, keeps both rows and yields `''`, NULL and `'true'` for the first and `''`, NULL and `'false'` for the second

#### Scenario: Presto translates regexp_count

- **WHEN** a query on a Presto or Athena datasource has the dimension `regexp_count(code, 'a')`
- **THEN** the SQL counts the matches with Presto's own regex functions, and the query is not refused

#### Scenario: Spark runs the whole library

- **WHEN** the portable library's cases run on a live Spark 3.5 server and a live Spark 4 server
- **THEN** every function returns the value the library defines, and no function is refused except `regexp_count` of a pattern that can match the empty string

#### Scenario: Coercion runs on Spark

- **WHEN** a query on a Spark datasource filters `amount_txt > 100` with `amount_txt` a TEXT column holding `'250'`, `'7'` and `'n/a'`
- **THEN** it keeps only the `'250'` row and fails no row

#### Scenario: Databricks gets the family's SQL

- **WHEN** a query on a Databricks datasource has the dimensions `regexp_extract(notes, 'paid(.*)late', 1)`, `json_value(payload, '$.a.b')` and `TRY_CAST(amount_txt AS INT)`, and another has the dimension `current_time()`
- **THEN** the first renders Databricks SQL with no plan-time refusal, and the second fails at plan time naming `current_time` and Databricks

## ADDED Requirements

### Requirement: Spark SQL holds under both ANSI settings

On a Spark datasource every construct SLayer emits SHALL return the same value whether the server's `spark.sql.ansi.enabled` is on or off, on Spark 3.5 and on Spark 4. SLayer SHALL set no session option to achieve it and SHALL NOT read the server's version. An author's own `CAST`, and an overflow, SHALL keep the database's behaviour.

#### Scenario: Division by zero under both settings

- **WHEN** the measure `sum(amount) / count(refunds)` runs over a group with no refunds on Spark 3.5 (ANSI off by default) and on Spark 4 (ANSI on by default)
- **THEN** it is NULL on both and neither query fails

#### Scenario: A quote in a string literal

- **WHEN** a filter compares a text column with `'O''Brien'` on Spark 3.5 and on Spark 4
- **THEN** both keep exactly the rows holding `O'Brien`

#### Scenario: TRY_CAST of an unconvertible value

- **WHEN** the dimension `TRY_CAST(code AS INT)` reads `'12'` and `'x'` on Spark 3.5 and on Spark 4
- **THEN** it yields 12 and NULL on both

#### Scenario: An empty or NULL list's length

- **WHEN** the dimension `length(skills)` reads a NULL list on Spark 3.5 and on Spark 4
- **THEN** it is NULL on both

### Requirement: Spark divides and rounds as every Tier-1 dialect does

On Spark, `/`, `round` and `trunc` SHALL follow `Division and rounding follow Ossie's numeric semantics` as every Tier-1 dialect does, on Spark 3.5 and on Spark 4, a non-literal digits argument included, although Spark's own `round` accepts only a constant digit count and Spark has no numeric `trunc`. Databricks SHALL render the same SQL.

#### Scenario: The numeric-semantics cases on Spark
- **WHEN** the library matrix's division and rounding cases run on a live Spark 3.5 server and a live Spark 4 server
- **THEN** every case returns its oracle value

#### Scenario: A digits argument read from a column
- **WHEN** the dimension `round(f, k - 1)` reads a DOUBLE `f` holding `2.5` and an INT `k` holding `1` on Spark 3.5 and on Spark 4
- **THEN** it yields `3` on both and neither query fails

#### Scenario: trunc to digits
- **WHEN** the dimension `trunc(d, 2)` reads a DECIMAL `d` holding `1.239` and `-1.239` on Spark
- **THEN** it yields `1.23` and `-1.23`

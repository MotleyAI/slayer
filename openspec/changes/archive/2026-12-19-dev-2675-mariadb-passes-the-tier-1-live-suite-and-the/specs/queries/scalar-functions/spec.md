## MODIFIED Requirements

### Requirement: Every dialect translates a library function or refuses it

Each dialect SHALL run a portable library function — the string, math, `greatest` / `least`, `split_part`, `LIKE` / `ILIKE`, `json_value` and regex functions, their operator and alias spellings, and `TRY_CAST` with the text-to-number coercion that reads through it — only where SLayer holds a translation written for that dialect. On any other dialect the query SHALL fail at plan time, before SQL reaches the database, with a typed error naming the function and the database, on execution and dry run alike; SQL written for another database SHALL never be emitted. Tier-1 dialects translate the whole library (subject to version gates, and MySQL's and MariaDB's refusal of `regexp_count`, which neither has a translation for). Presto and Athena translate what Trino does except functions Presto lacks. Redshift, Databricks, Spark and Oracle translate `like`, `ilike`, `trim`, `ltrim`, `rtrim`, `replace`, `instr` / `strpos`, `greatest` and `least`, and refuse every other library function and `TRY_CAST`. `docs/database-support.md` SHALL list, per dialect, the functions it translates, and SHALL agree with the code.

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

- **WHEN** a query on a Spark datasource filters `amount_txt > 100` with `amount_txt` a TEXT column
- **THEN** it fails at plan time with a typed error naming the text-to-number comparison and Spark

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

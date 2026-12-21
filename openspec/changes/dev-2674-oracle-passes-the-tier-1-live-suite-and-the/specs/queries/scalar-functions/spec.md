## MODIFIED Requirements

### Requirement: One meaning on every Tier-1 dialect

Every Mode-B scalar function SHALL return the same value for the same inputs on every Tier-1 dialect, save the values "Oracle has no empty string" gives on Oracle. Where the databases disagree on an edge case — NULL arguments, out-of-range positions, empty strings, negative counts — the meaning SHALL be the value Postgres returns. Every function in the library SHALL be verified by execution on every Tier-1 dialect, on each release of a database the live suite runs.

#### Scenario: Every library function is covered on every dialect

- **WHEN** a scalar function is in the Mode-B library
- **THEN** the per-dialect test matrix holds executed cases for it on every Tier-1 dialect, and a function without cases fails the test suite

#### Scenario: Postgres edge case is the meaning

- **WHEN** a dimension is `left(code, -2)` over a row holding `'ABCDE'`
- **THEN** it yields `'ABC'` on every Tier-1 dialect

#### Scenario: Presto keeps the meaning where its functions differ

- **WHEN** the dimensions `regexp_count(code, 'a')`, `concat_ws('-', word, NULL, code)`, `log(2, 8)`, `round(1250, -2)`, `trunc(2.5, 38)` and `try_cast(2.5 AS INT)` run on Presto
- **THEN** they yield the values Postgres returns, though Presto has no `regexp_count`, `concat_ws` or two-argument `log`, rounds no integer to negative digits, and cannot parse the BIGINT minimum as a literal
#### Scenario: Unicode code points on Oracle

- **WHEN** dimensions are `ascii(name)` over a row holding `'€é'` and `chr(128512)` on Oracle 18c, 21c and 23ai
- **THEN** they yield `8364` and the one character U+1F600, as on Postgres

### Requirement: Every dialect translates a library function or refuses it

Each dialect SHALL run a portable library function — the string, math, `greatest` / `least`, `split_part`, `LIKE` / `ILIKE`, `json_value` and regex functions, their operator and alias spellings, and `TRY_CAST` with the text-to-number coercion that reads through it — only where SLayer holds a translation written for that dialect. On any other dialect the query SHALL fail at plan time, before SQL reaches the database, with a typed error naming the function and the database, on execution and dry run alike; SQL written for another database SHALL never be emitted. Tier-1 dialects translate the whole library (subject to version gates, and the refusal of `regexp_count`, which MySQL and MariaDB have no translation for and Oracle has none for over a pattern that can match the empty string). Athena translates what Presto does. Spark translates the whole library. Databricks translates what Spark does except `current_time`. Redshift translates `like`, `ilike`, `trim`, `ltrim`, `rtrim`, `replace`, `instr` / `strpos`, `greatest` and `least`, and refuses every other library function and `TRY_CAST`. `docs/database-support.md` SHALL list, per dialect, the functions it translates, and SHALL agree with the code.

#### Scenario: Refused on a Tier-2 database

- **WHEN** a query on a Redshift datasource has the dimension `json_value(payload, '$.a')`
- **THEN** it fails at plan time with a typed error naming `json_value` and Redshift, and no SQL is emitted

#### Scenario: Translated on a Tier-2 database

- **WHEN** a query on a Databricks datasource filters `code LIKE 'a\_%'`
- **THEN** the SQL is Databricks SQL and keeps `'a_1'` but not `'ab1'`

#### Scenario: Spellings share the decision

- **WHEN** a query on a Redshift datasource filters `notes ~ 'paid'`, or has the dimension `payload ->> 'a'`
- **THEN** it fails at plan time naming the regex or JSON function and Redshift, as `regexp_like` and `json_value` do

#### Scenario: Coercion needs TRY_CAST

- **WHEN** a query on a Redshift datasource filters `amount_txt > 100` with `amount_txt` a TEXT column
- **THEN** it fails at plan time with a typed error naming the text-to-number comparison and Redshift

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
#### Scenario: Oracle runs the library

- **WHEN** a query on an Oracle datasource has the dimensions `regexp_extract(notes, 'paid(.*)late', 1)`, `json_value(payload, '$.a.b')`, `split_part(path, '/', 2)` and `TRY_CAST(code AS INT)`, on Oracle 18c, 21c and 23ai
- **THEN** each yields the value it yields on Postgres

## ADDED Requirements

### Requirement: Oracle has no empty string

Oracle stores and computes no empty text value: it reads `''` as NULL. On Oracle a `''` input SHALL be NULL, and a function or operator whose Postgres value is `''` SHALL yield NULL; every other value SHALL be the value Postgres returns for the same inputs, each `''` input read as NULL. `||` and `concat` SHALL yield NULL when any operand is NULL, and `concat_ws` SHALL skip NULL arguments, and comparisons with `''` SHALL follow NULL's three-valued logic. `docs/database-support.md` SHALL state this rule.

#### Scenario: Concatenation

- **WHEN** dimensions are `'a' || NULL`, `concat('a', NULL, 'b')` and `concat_ws('-', 'a', NULL, 'b')` on Oracle
- **THEN** they yield NULL, NULL and `'a-b'`, as on every Tier-1 database

#### Scenario: An empty result is NULL

- **WHEN** dimensions are `replace('aaa', 'a', '')`, `split_part('a/b', '/', 9)` and `length(replace('aaa', 'a', ''))` on Oracle
- **THEN** each yields NULL, where Postgres yields `''`, `''` and 0

#### Scenario: Empty and NULL group together

- **WHEN** a query groups by `code` on Oracle over rows whose `code` was written as `''`, as NULL and as `'x'`
- **THEN** it returns two groups: NULL with two rows and `'x'` with one

#### Scenario: Comparing with the empty string

- **WHEN** a query on Oracle filters `code = ''`
- **THEN** it returns no row

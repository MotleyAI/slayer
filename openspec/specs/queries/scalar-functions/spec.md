# queries/scalar-functions Specification

## Purpose
Defines the Mode-B scalar function library: the rules that give every function one meaning on every Tier-1 dialect, and the string, math and `greatest` / `least` functions.

## Requirements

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

### Requirement: Out-of-domain arguments yield NULL

A function argument outside the function's domain — `asin` / `acos` beyond ±1, `div` by zero, a `chr` code point that is a surrogate or above `0x10FFFF`, `ln` / `log10` / `log2` / one-argument `log` of a value ≤ 0, two-argument `log(b, x)` with `x` ≤ 0 or a base `b` ≤ 0 or equal to 1, `sqrt` of a negative value, `pow` / `power` of a negative base to a non-integer exponent or of 0 to a negative exponent — SHALL yield NULL on every dialect that translates the function, as `/` by zero does. When the out-of-domain arguments are literals, the query SHALL be rejected at plan time with a typed error naming the function and the argument. A result too large to represent (overflow, e.g. `exp(1000)`) is outside this rule: it SHALL be the database's own behaviour, and that is documented.

#### Scenario: Column argument out of domain

- **WHEN** a dimension is `asin(ratio)` over rows holding `0.5` and `2`
- **THEN** they yield `asin(0.5)` and NULL on every Tier-1 dialect

#### Scenario: Literal argument out of domain

- **WHEN** a dimension is `asin(2)`, `ln(0)`, `sqrt(-1)`, `log(1, x)` or `pow(-8, 0.5)`
- **THEN** the query fails at plan time with a typed error naming the function and its argument

#### Scenario: Division by zero

- **WHEN** a dimension is `div(amount, qty)` over a row where `qty` is 0
- **THEN** it yields NULL on every Tier-1 dialect

#### Scenario: Logarithm and square root of a column

- **WHEN** dimensions are `ln(x)`, `log10(x)`, `log2(x)`, `log(x)`, `log(2, x)` and `sqrt(x)` over rows holding `1`, `0` and `-1`
- **THEN** the row holding `1` yields `0`, `0`, `0`, `0`, `0` and `1`, and the rows holding `0` and `-1` yield NULL for every logarithm, and `-1` yields NULL for `sqrt` — on every Tier-1 dialect, never an error

#### Scenario: Power of a column

- **WHEN** a dimension is `pow(b, e)` over rows `(-8, 0.5)`, `(-8, 3)`, `(0, -1)` and `(4, 0.5)`
- **THEN** they yield NULL, `-512`, NULL and `2` on every Tier-1 dialect

### Requirement: Version-gated functions fail closed

A function that needs a newer server than the connected one SHALL be rejected at plan time with a typed error naming the function and the required version, when the server version is known. When the version is unknown, the SQL SHALL be emitted and the database decides. `greatest` / `least` require SQL Server 2022 or later; regex functions require SQL Server 2025 or later. On MySQL, the regex functions and operators — and `TRY_CAST` to a number, with the text-to-number coercion that reads through it — require 8.0 or later, and `json_value` requires 8.0.21 or later. On PostgreSQL, `regexp_count` requires 15 or later.

#### Scenario: Old SQL Server

- **WHEN** a dimension is `greatest(a, b)` against a SQL Server reporting version 2019
- **THEN** the query fails at plan time naming `greatest` and SQL Server 2022

#### Scenario: Unknown version

- **WHEN** the same query is rendered without a server profile
- **THEN** the SQL is emitted

#### Scenario: Old MySQL

- **WHEN** a dimension is `json_value(payload, '$.a')` against a MySQL server reporting version 8.0.20
- **THEN** the query fails at plan time naming `json_value` and MySQL 8.0.21, and on 8.0.21 it runs

#### Scenario: Old PostgreSQL

- **WHEN** a dimension is `regexp_count(code, 'a')` against a PostgreSQL server reporting version 14, on execution and on dry run
- **THEN** the query fails at plan time naming `regexp_count` and PostgreSQL 15, and on 15 it runs

#### Scenario: regexp_count on SQL Server

- **WHEN** a dimension is `regexp_count(code, 'a')` against a SQL Server reporting version 2022, and against one reporting 2025
- **THEN** the first fails at plan time naming `regexp_count` and SQL Server 2025, and the second runs

### Requirement: String functions

The library SHALL provide, with Postgres meanings:

- `left(s, n)` / `right(s, n)` — the first / last `n` characters; a negative `n` drops the last / first `|n|` characters.
- `starts_with(s, p)` / `ends_with(s, p)` / `contains(s, p)` — BOOLEAN; `p` is plain text, never a pattern, matched case- and accent-sensitively whatever the column's collation.
- `strpos(s, p)` — the 1-based position of the first `p` in `s`, 0 when absent, matched like `contains`; the same function as `instr` and `POSITION(p IN s)`.
- `lpad(s, n[, fill])` / `rpad(s, n[, fill])` — pad to `n` characters with `fill` (default one space), truncating `s` when it is longer than `n`.
- `reverse(s)` — the characters of `s` in reverse order.
- `repeat(s, n)` — `s` repeated `n` times; empty for `n ≤ 0`.
- `split_part(s, delimiter, n)` — the `n`-th field, the delimiter matched case- and accent-sensitively whatever the column's collation; `n` SHALL be a non-zero integer literal, negative counting from the end; a field beyond the last yields `''`.
- `replace(s, from, to)` — every `from` in `s` replaced by `to`, matched case- and accent-sensitively whatever the column's collation.
- `concat_ws(separator, a, …)` — the non-NULL arguments joined by the separator.
- `chr(n)` — the character with a Unicode code point from `1` through `0x10FFFF`, excluding surrogates; `ascii(s)` — the code point of the first character of `s`.

Lengths, positions and counts SHALL be in characters, not bytes.

#### Scenario: Plain-text containment

- **WHEN** a filter is `contains(code, '5%')` over rows holding `'15%'` and `'150'`
- **THEN** it keeps `'15%'` only

#### Scenario: Case-sensitive whatever the collation

- **WHEN** a filter is `starts_with(name, 'ad')` over a row holding `'Ada'` on MySQL with a case-insensitive collation
- **THEN** it drops the row

#### Scenario: Non-ASCII characters

- **WHEN** dimensions are `reverse(name)`, `ascii(name)` and `left(name, 1)` over a row holding `'€é'`
- **THEN** they yield `'é€'`, `8364` and `'€'` on every Tier-1 dialect

#### Scenario: Astral code point

- **WHEN** a dimension is `chr(128512)`
- **THEN** it yields the one character U+1F600 on every Tier-1 dialect

#### Scenario: split_part index

- **WHEN** dimensions are `split_part(path, '/', 2)`, `split_part(path, '/', -1)` and `split_part(path, '/', 9)` over a row holding `'a/b/c'`
- **THEN** they yield `'b'`, `'c'` and `''`

#### Scenario: split_part non-literal or zero index

- **WHEN** a dimension is `split_part(path, '/', depth)` or `split_part(path, '/', 0)`
- **THEN** the query fails at plan time with a typed error

#### Scenario: lpad truncates

- **WHEN** a dimension is `lpad(code, 3, '0')` over rows holding `'7'` and `'12345'`
- **THEN** they yield `'007'` and `'123'`

#### Scenario: concat_ws skips NULLs

- **WHEN** a dimension is `concat_ws('-', a, b, c)` over a row where `b` is NULL, `a` is `'x'` and `c` is `'z'`
- **THEN** it yields `'x-z'`

### Requirement: Math functions

The library SHALL provide `div(a, b)` — the quotient truncated toward zero, INT when both operands are INT, else DOUBLE; `pi()`; `sin`, `cos`, `tan`, `asin`, `acos`, `atan` (radians); `atan2(y, x)`; `cbrt(x)`, the real cube root keeping the sign of `x`; `radians(x)` and `degrees(x)`, DOUBLE, converting degrees to radians and radians to degrees; and `trunc(x)` and `trunc(x, d)`, `x` truncated toward zero to `d` fractional digits (0 when omitted), a negative `d` truncating to the left of the decimal point. `truncate` SHALL be a spelling of `trunc` at both argument counts. `trunc(x, d)` SHALL have the result type `round(x, d)` has.

#### Scenario: div truncates toward zero

- **WHEN** dimensions are `div(7, 2)`, `div(-7, 2)`, `div(7, -2)` and `div(-7, -2)`
- **THEN** they yield `3`, `-3`, `-3` and `3` on every Tier-1 dialect

#### Scenario: cbrt of a negative number

- **WHEN** a dimension is `cbrt(x)` over a row holding `-8`
- **THEN** it yields `-2`

#### Scenario: The floor-division hint names a working function

- **WHEN** a query uses `a // b` and then follows the error's hint with `div(a, b)`
- **THEN** the second query runs

#### Scenario: trunc to digits

- **WHEN** dimensions are `trunc(x, 1)`, `TRUNCATE(x, 1)`, `trunc(x, 0)` and `trunc(x, -1)` over rows holding `2.789`, `-2.789` and `1234.5`
- **THEN** they yield `2.7`, `2.7`, `2` and `0` for `2.789`, `-2.7`, `-2.7`, `-2` and `0` for `-2.789`, and `1234.5`, `1234.5`, `1234` and `1230` for `1234.5`, on every Tier-1 dialect, SQLite included

#### Scenario: radians and degrees

- **WHEN** dimensions are `radians(180)` and `degrees(pi())`
- **THEN** they yield π and 180 within floating-point tolerance on every Tier-1 dialect

### Requirement: greatest and least are NULL when any argument is NULL

`greatest(a, b, …)` and `least(a, b, …)` SHALL return NULL when any argument is NULL, and otherwise the greatest / least argument, as Ossie defines them (SQL:2023 feature T054), on every dialect that translates them and in every position: a dimension, a metric's argument, a filter, a field definition and a SLayer SQL statement. A stored expression SHALL take this meaning without being rewritten. The result's logical type SHALL be the one its arguments derive, unchanged by the NULL rule.

#### Scenario: NULL in any position

- **WHEN** dimensions are `greatest(a, b, c)` and `least(a, b, c)` over rows `(NULL, 2, 1)`, `(3, NULL, 1)`, `(1, 2, NULL)`, `(NULL, NULL, NULL)` and `(1, 2, 3)`
- **THEN** they yield NULL for the first four rows and `3` and `1` for the last, on every Tier-1 dialect

#### Scenario: A NULL result is not counted

- **WHEN** a metric is `count(greatest(a, b))` over four rows of which two have `b` NULL
- **THEN** it yields `2` on every Tier-1 dialect

#### Scenario: Every dialect propagates NULL

- **WHEN** `greatest(a, b)` and `least(a, b)` with `b` NULL are rendered for each dialect SLayer registers
- **THEN** each executes to NULL where the database runs in-process or in the gate, and each emitted SQL returns NULL for a NULL argument on its database

#### Scenario: The NULL rule keeps the result type

- **WHEN** `greatest` and `least` take two DECIMAL, two DOUBLE, two DATE, a DATE and a TIMESTAMP, two times of day, and a TEXT and an INT argument
- **THEN** each result has the logical type and non-NULL value it had before this rule, and a NULL argument makes it NULL

### Requirement: Functions outside the library are rejected

`initcap`, `random`, format-string parsers (`to_date(x, fmt)`, `to_timestamp(x, fmt)`, `strftime`), JSON builders and JSON table functions SHALL NOT be Mode-B functions; a call SHALL fail with the existing unknown-function error. A `TO_DATE` or `TO_TIMESTAMP` of a string literal with an ISO format is read as a literal (`queries/date-functions` › TO_DATE and TO_TIMESTAMP parse ISO strings) and is no format-string parser.

#### Scenario: initcap

- **WHEN** a dimension is `initcap(name)`
- **THEN** the query fails as an unknown function

#### Scenario: A format string over a column

- **WHEN** a dimension is `to_date(code, 'YYYY')`
- **THEN** the query fails as an unknown function

### Requirement: Every dialect translates a library function or refuses it

Each dialect SHALL run a portable library function — the string, math, `greatest` / `least`, `split_part`, `LIKE` / `ILIKE`, `json_value` and regex functions, their operator and alias spellings, and `TRY_CAST` with the text-to-number coercion that reads through it — only where SLayer holds a translation written for that dialect. On any other dialect the query SHALL fail at plan time, before SQL reaches the database, with a typed error naming the function and the database, on execution and dry run alike; SQL written for another database SHALL never be emitted. Tier-1 dialects translate the whole library (subject to version gates, the refusal of `regexp_count`, which MySQL and MariaDB have no translation for and Oracle has none for over a pattern that can match the empty string, and Redshift's refusal of the functions Redshift cannot compute with the library's meaning, which `docs/database-support.md` lists). Athena translates what Presto does. Spark translates the whole library. Databricks translates what Spark does except `current_time`. `docs/database-support.md` SHALL list, per dialect, the functions it translates, and SHALL agree with the code.

#### Scenario: Refused on a Tier-2 database

- **WHEN** a query on an Oracle datasource has the dimension `json_value(payload, '$.a')`
- **THEN** it fails at plan time with a typed error naming `json_value` and Oracle, and no SQL is emitted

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

#### Scenario: Redshift reads text as a number through TRY_CAST

- **WHEN** a query on a Redshift datasource filters `amount_txt > 100` with `amount_txt` a TEXT column holding `'150'`, `'50'` and `'n/a'`
- **THEN** the SQL is Redshift SQL and keeps only the `'150'` row

### Requirement: Division and rounding follow Ossie's numeric semantics

On every Tier-1 dialect, `/` SHALL be true division: the quotient keeps its fractional part whatever the operand types, two INT operands included. Two-argument `round(x, d)` over an exact-numeric (DECIMAL) `x` SHALL break an exact tie away from zero. For a floating-point `x`, a value exactly halfway as stored SHALL round away from zero too; a value that is not exactly halfway in binary (such as `2.675`) SHALL round to the nearer result as the database computes it, which is best effort near a tie, and this is documented. A negative `d` SHALL round to the left of the decimal point on every Tier-1 dialect: `round(x, -k)` is the multiple of 10 to the power `k` nearest `x`, with the same tie rule. One-argument `round(x)` SHALL mean `round(x, 0)`, with the result type `round(x)` has. The digits argument `d` of `round(x, d)` and `trunc(x, d)` SHALL be an integer: a literal that is not a whole number SHALL be rejected at plan time with a typed error naming the function and the argument, and a non-literal `d` SHALL be of an integer type, else rejected the same way.

#### Scenario: Integer operands divide exactly

- **WHEN** a dimension is `i / 2` over INT rows holding `5`, `-5` and `4`
- **THEN** it yields `2.5`, `-2.5` and `2` on every Tier-1 dialect

#### Scenario: Decimal ties round away from zero

- **WHEN** dimensions are `round(d, 0)` and `round(e, 2)` over DECIMAL columns, `d` holding `2.5` and `-2.5` and `e` holding `0.125` and `-0.125`
- **THEN** they yield `3`, `-3`, `0.13` and `-0.13` on every Tier-1 dialect

#### Scenario: Floating-point ties round away from zero

- **WHEN** dimensions are `round(f, 0)` and `round(g, 2)` over DOUBLE columns, `f` holding `2.5` and `-2.5` and `g` holding `0.125` and `-0.125`
- **THEN** they yield `3`, `-3`, `0.13` and `-0.13` on every Tier-1 dialect, MySQL and ClickHouse included

#### Scenario: A tie of a true quotient rounds away from zero

- **WHEN** a dimension is `round(sal / 100, 0)` and another `round(-sal / 100, 0)` over a DECIMAL `sal` holding `1250.00`
- **THEN** they yield `13` and `-13` on every Tier-1 dialect

#### Scenario: A value just below a tie rounds toward it

- **WHEN** a dimension is `round(f, 0)` over DOUBLE rows holding `0.49999999999999994` and `2.4999999999999996`
- **THEN** it yields `0` and `2` on every Tier-1 dialect

#### Scenario: One-argument round is round to zero digits

- **WHEN** a dimension is `round(f)` over DOUBLE rows holding `2.5` and `-2.5`, and `round(i)` over an INT row holding `7`
- **THEN** they yield `3`, `-3` and `7` on every Tier-1 dialect, each with the result type `round` gave it before this rule

#### Scenario: Negative digits round left of the decimal point

- **WHEN** dimensions are `round(i, -2)` over INT rows holding `1250`, `-1250` and `1249`, and `round(d, -1)` over a DECIMAL row holding `1234.5678`
- **THEN** they yield `1300`, `-1300`, `1200` and `1230` on every Tier-1 dialect, SQLite included

#### Scenario: Digits must be whole

- **WHEN** a dimension is `round(x, 1.5)`, `trunc(x, 1.5)`, `round(x, ratio)` or `trunc(x, ratio)` with `ratio` a DOUBLE column
- **THEN** each query fails at plan time with a typed error naming the function and its digits argument

#### Scenario: Integer column digits

- **WHEN** a dimension is `trunc(x, n)` with `n` an INT column, over a row holding `x` = `2.789` and `n` = `2`
- **THEN** it yields `2.78` on every Tier-1 dialect

### Requirement: Ossie conditional spellings

`IF(c, a, b)` SHALL mean `iif(c, a, b)`, as `IFF` does; `NVL(a, b)` SHALL mean `ifnull(a, b)`; and `NVL2(e, a, b)` SHALL mean `iif(e IS NOT NULL, a, b)` — each matched case-insensitively, with its twin's value, result key and SQL. `zeroifnull(x)` SHALL yield `x`, or 0 when `x` is NULL, and `nullifzero(x)` SHALL yield `x`, or NULL when `x` is 0; both read their argument as a number, so a TEXT argument SHALL keep the numeric-function type error whose remedy names `TRY_CAST`, raised when the definition is saved where the argument's type is known. A call with another argument count SHALL be rejected naming the function. Inside a model that declares a custom aggregation of one of these names, a call SHALL be that aggregation.

#### Scenario: Conditionals evaluate

- **WHEN** dimensions are `IF(amount > 20, 1, 0)`, `NVL(shipped_at, created_at)`, `NVL2(shipped_at, 'y', 'n')`, `ZEROIFNULL(sla_days)` and `NULLIFZERO(sla_days)` over rows holding `amount` 30, `shipped_at` NULL and `sla_days` NULL, and over rows holding `amount` 10, `shipped_at` set and `sla_days` 0
- **THEN** the first rows yield `1`, `created_at`, `'n'`, `0` and NULL, and the second `0`, `shipped_at`, `'y'`, `0` and NULL, on every Tier-1 dialect

#### Scenario: Twins share the key

- **WHEN** one query has the dimension `IF(amount > 20, 1, 0)` and another `iif(amount > 20, 1, 0)`
- **THEN** both have the same result key and SQL

#### Scenario: ZEROIFNULL over TEXT

- **WHEN** a dataset field's expression is `ZEROIFNULL(status)` with `status` a TEXT column, and a query's dimension is `NULLIFZERO(status)`
- **THEN** saving the field fails with the numeric-function type error naming `TRY_CAST`, and the query fails at plan time with the same error

#### Scenario: Custom aggregation named nvl

- **WHEN** a model declares a custom aggregation `nvl` and a measure uses `nvl(amount)`, and another model declares a custom aggregation `if`
- **THEN** the measure renders the model's `nvl` aggregation, and `if(amount)` in the second model renders its `if` aggregation

### Requirement: Ossie string-search spellings

`STARTSWITH(s, p)` and `ENDSWITH(s, p)` SHALL mean `starts_with(s, p)` and `ends_with(s, p)`, and `CHARINDEX(sub, s)` SHALL mean `instr(s, sub)`, the 1-based position of `sub` in `s` or 0 — each matched case-insensitively, with its twin's value, result key and SQL. `CHARINDEX` with three arguments (a start position) SHALL be rejected naming the function and its argument count.

#### Scenario: Search spellings evaluate

- **WHEN** dimensions are `STARTSWITH(status, 'pe')`, `ENDSWITH(status, 'ing')`, `CHARINDEX('d', status)` and `CHARINDEX('z', status)` over a row holding `'pending'`
- **THEN** they yield true, true, `4` and `0` on every Tier-1 dialect

#### Scenario: CHARINDEX with a start position

- **WHEN** a dimension is `CHARINDEX('d', status, 2)`
- **THEN** the query is rejected naming `CHARINDEX` and its argument count

### Requirement: The strict binding admits exactly the Ossie functions that run

Under `conformance="ossie"`, a scalar function call SHALL be admitted exactly when Ossie Layer 1 defines that spelling at that argument count and SLayer evaluates it with Ossie's meaning. Among the functions this capability adds, that is `IF`, `IFF`, `NVL`, `NVL2`, `ZEROIFNULL`, `NULLIFZERO`, `STARTSWITH`, `ENDSWITH`, `CHARINDEX` (2), `TRUNC` and `TRUNCATE` (2), `TO_DATE` and `TO_TIMESTAMP` (1), `RADIANS`, `DEGREES`, `REGEXP_COUNT` (2), `EXTRACT` / `DATE_PART` with `DAYOFWEEK` and `MILLISECOND`, and `TIMESTAMP_NTZ` literals. Every other call SHALL raise `E_INVALID_QUERY` and answer under `slayer` where it is SLayer syntax.

#### Scenario: New Ossie functions are admitted

- **WHEN** strict queries' filters use each of `IF(orders.amount > 20, 1, 0) = 1`, `NVL(orders.note, 'x') = 'x'`, `TRUNC(orders.amount, 1) > 0`, `TO_DATE('2024-01-15') < orders.order_date`, `EXTRACT(MILLISECOND FROM orders.created_at) = 0` and `orders.created_at > TIMESTAMP_NTZ '2024-01-01 00:00:00'`
- **THEN** each answers with the rows Ossie defines

#### Scenario: Non-Ossie arities and spellings are refused

- **WHEN** strict queries' filters use `TRUNC(orders.amount) = 0`, `TRUNCATE(orders.amount) = 0`, `TRUNCATE(orders.amount, 1, 2) = 0`, `CHARINDEX('d', orders.status, 2) = 0`, `REGEXP_COUNT(orders.status, 'n', 'i') = 2`, `starts_with(orders.status, 'p')` and `DAYOFWEEK(orders.created_at) = 1`
- **THEN** each fails with `E_INVALID_QUERY`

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

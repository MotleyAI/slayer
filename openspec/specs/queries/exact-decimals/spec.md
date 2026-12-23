# queries/exact-decimals Specification

## Purpose
Defines how a value typed `Decimal` is typed, computed and returned, so that Ossie's exact base-10 number evaluates in decimal arithmetic on every Tier-1 dialect, whether or not its field names a database type.

## Requirements

### Requirement: A Decimal value is never computed through a float

A value typed `Decimal` SHALL NOT be cast to a floating-point type at any position: a projection, a filter, an order key, a group key, a join key, a stage boundary, a ranked value or a window. A field declared `Decimal` SHALL be read as its column holds it, with or without a `db_type`, and SHALL NOT be cast to a floating-point type; a stage column and a query-backed dataset's column typed `Decimal` SHALL be carried as they are. The result SHALL be the exact decimal value, returned as a decimal; its scale SHALL be the database's own, so two decimals are equal when their values are, whatever their trailing zeros. A field declared `Decimal` over a column that is not an exact numeric SHALL return the values the column holds.

Scenario data for this capability (executed on SQLite, DuckDB and Postgres unless a scenario says otherwise): table `big(id, amount, small, ratio, qty)` with `amount` a `DECIMAL(38,10)` (SQLite: a `TEXT` column), `small` a `DECIMAL(7,2)` (SQLite: `TEXT`), `ratio` a double and `qty` an integer. Rows: (`A`, 12345678901234567.0000000001, 10.00, 0.1, 3), (`B`, 0.1000000002, 3.33, 0.2, 4), (`C`, 0.2000000003, 1.01, 0.3, 5). Dataset `big` is a plain Ossie document: `amount` and `small` are `Decimal`, `ratio` is `Float`, `qty` is `Integer`, and no field names a `db_type`.

#### Scenario: A sum keeps every digit
- **WHEN** a query selects `sum(big.amount)`
- **THEN** the value is the decimal `12345678901234567.3000000006`, and the generated SQL casts neither the column nor the aggregate to a floating-point type

#### Scenario: A saved metric with a declared Decimal
- **WHEN** `big` has the metric `total = SUM(amount)` with `datatype: Decimal` and a query selects `big.total`
- **THEN** the value is the decimal `12345678901234567.3000000006`

#### Scenario: Every position keeps the decimal
- **WHEN** queries list `big.small` as a dimension, filter `big.small > 2.5`, order by `big.small`, group by `big.small`, take `first(big.small)` ordered by `big.id`, and read `sum(big.small)` from a first stage in a second stage
- **THEN** each value is a decimal, the filter keeps rows `A` and `B`, the order is 1.01, 3.33, 10.00, and the second stage reads the column as `Decimal` with the value `14.34`

#### Scenario: A query-backed dataset keeps the decimal
- **WHEN** a saved query-backed dataset projects `sum(big.amount)` and a query reads that column
- **THEN** the column is typed `Decimal` and its value is `12345678901234567.3000000006`

#### Scenario: A Decimal field over a double column
- **WHEN** a field declared `Decimal` reads the double column `ratio` on DuckDB and a query selects its `sum`
- **THEN** the statement runs with no cast of the column, and the value is the one the database computes over the stored doubles

### Requirement: Decimal typing

A value's type SHALL be derived as follows, the same on every dialect:

- `+`, `-`, `*` and `%` over `Integer`, `Boolean` and `Decimal` operands with a `Decimal` among them SHALL be `Decimal`; with a `Float` operand the result SHALL be `Float`.
- `/` SHALL be `Float`, whatever its operands, save the rounded quotient of "A rounded quotient of exact numbers is computed in decimal".
- `sum`, `min`, `max`, `first`, `last` and `percentile_disc` over a `Decimal` SHALL be `Decimal`, as an aggregate, partitioned, and under a window; so SHALL `cumsum` and `change` over a `Decimal`.
- `abs`, `ceil`, `floor` and `mod` whose first operand is `Decimal`, and `round` and `trunc` whose first operand is `Decimal` and whose digits are absent, an integer literal, or an integer literal cast to an integer type, SHALL be `Decimal`; with any other digits, `round` and `trunc` SHALL be `Float`.
- `avg`, `weighted_avg`, `median`, an interpolating `percentile`, `change_pct`, `stddev_samp`, `stddev_pop`, `var_samp`, `var_pop`, `corr`, `covar_samp` and `covar_pop` SHALL be `Float`, also over a `Decimal`.
- `collect` over a `Decimal` SHALL be a list of `Decimal`.
- A value-returning conditional SHALL join its branches as `queries/mixed-type-coercion` states: `Integer` and `Decimal` to `Decimal`, any number beside a `Float` to `Float`.
- Text meeting a `Decimal` SHALL be read as `queries/mixed-type-coercion` reads text against a number, and the result SHALL be `Float`.

#### Scenario: Exact arithmetic
- **WHEN** a query selects `sum(big.small) * 2`, `sum(big.small) + sum(big.qty)`, `sum(big.small) % 3`, `sum(big.small) * sum(big.small)` and `-sum(big.small)`
- **THEN** each is typed `Decimal`, with the values `28.68`, `26.34`, `2.34`, `205.6356` and `-14.34`

#### Scenario: Exact aggregates
- **WHEN** a query selects `min(big.amount)`, `max(big.amount)`, `percentile_disc(big.small, p=0.5)`, `first(big.small)` and `last(big.small)` ordered by `big.id`, and `cumsum(sum(big.small))` and `change(sum(big.small))` by `big.id`
- **THEN** each is typed `Decimal`; the first five are `0.1000000002`, `12345678901234567.0000000001`, `3.33`, `10.00` and `1.01`; the running sums are `10.00`, `13.33`, `14.34`

#### Scenario: Float results
- **WHEN** a query selects `avg(big.small)`, `sum(big.small) / 3`, `median(big.small)`, `stddev_samp(big.small)`, `sum(big.small) + sum(big.ratio)` and `change_pct(sum(big.small))`
- **THEN** each is typed `Float`, and `avg(big.small)` and `sum(big.small) / 3` are `4.78`

#### Scenario: Scalar functions keep the decimal
- **WHEN** dimensions are `abs(-big.small)`, `round(big.small, 1)`, `trunc(big.small, 1)`, `ceil(big.small)`, `floor(big.small)` and `mod(big.small, 3)`
- **THEN** each is typed `Decimal`; for row `B` they are `3.33`, `3.3`, `3.3`, `4`, `3` and `0.33`

#### Scenario: Conditionals and lists
- **WHEN** dimensions are `coalesce(big.small, 0)`, `iif(big.qty > 3, big.small, big.qty)` and `greatest(big.small, big.ratio)`, and a metric is `collect(big.small)` (on DuckDB and Postgres; SQLite has no lists)
- **THEN** the first two are `Decimal`, the third is `Float`, and the list is typed a list of `Decimal` holding `1.01`, `3.33`, `10.00` in that order

### Requirement: A fractional literal is a Decimal

A numeric literal whose value is not a whole number SHALL be `Decimal`. A whole-number literal SHALL be `Integer`, however it is spelled (`1`, `1.0`, `1e3`). On a dialect whose bare fractional literal is floating point (ClickHouse, BigQuery), the literal SHALL be rendered as an exact decimal wherever it takes part in a `Decimal` operation.

#### Scenario: A constant factor stays exact
- **WHEN** dimensions are `big.small * 1.5`, `big.qty * 1.5` and `big.ratio * 1.5`
- **THEN** the first two are `Decimal` and the third `Float`; for row `B` they are `4.995`, `6.0` and a float

#### Scenario: Whole-number literals stay integers
- **WHEN** dimensions are `big.qty * 1.0`, `big.qty + 1e3` and `big.qty * 2.5e-1`
- **THEN** the first two are `Integer` and the third `Decimal`

#### Scenario: A fractional literal elsewhere keeps working
- **WHEN** a query filters `big.ratio > 0.15`, filters `big.qty > 3.5`, takes `percentile(big.ratio, p=0.5)`, and reads a list literal holding fractional numbers
- **THEN** each behaves as it did before this capability: the filters keep rows `B` and `C`, and `B` and `C`, the percentile is `0.2`, and the list is accepted or refused as before

#### Scenario: Exact literals on ClickHouse and BigQuery
- **WHEN** `big.small * 1.5` is rendered for ClickHouse and for BigQuery
- **THEN** the literal is written as an exact decimal on both, and the product is a decimal

### Requirement: A declared Decimal over a non-decimal value casts to a fixed decimal

A declared datatype of `Decimal` (a query metric entry's `datatype`, else the saved metric's) over a value whose inferred type is not `Decimal` SHALL cast the value to a decimal of precision 38 and scale 9, rounding half away from zero, on every Tier-1 dialect. Over a value already typed `Decimal` it SHALL NOT coerce (`queries/column-metadata`). A value that does not fit SHALL fail with the database's error.

#### Scenario: A float average declared Decimal
- **WHEN** a query selects `{"metric": "avg(big.small)", "alias": "a", "datatype": "Decimal"}` and `{"metric": "sum(big.ratio)", "alias": "r", "datatype": "Decimal"}`
- **THEN** both columns are typed `Decimal`, with the values `4.78` and `0.6`, each a decimal with nine fractional digits where the database reports a scale

#### Scenario: A decimal sum declared Decimal is not cast
- **WHEN** a query selects `{"metric": "sum(big.amount)", "alias": "s", "datatype": "Decimal"}`
- **THEN** the generated SQL casts nothing and the value is `12345678901234567.3000000006`

#### Scenario: The cast on every dialect
- **WHEN** `{"metric": "avg(big.small)", "alias": "a", "datatype": "Decimal"}` is rendered for each Tier-1 dialect
- **THEN** each rendering casts to that dialect's decimal of precision 38 and scale 9 (BigQuery: `NUMERIC`), and ClickHouse's rounds the value to nine fractional digits before the cast, so the double `0.29` becomes `0.290000000`

### Requirement: A rounded quotient of exact numbers is computed in decimal

`round(a / b, n)` and `trunc(a / b, n)`, where `a` and `b` are each `Decimal` or `Integer` with at least one `Decimal`, and `n` is an integer literal no greater than 9, SHALL be `Decimal`: the quotient SHALL be computed in decimal arithmetic and rounded once, half away from zero for `round` and toward zero for `trunc`, to `n` fractional digits; a negative `n` SHALL round to the left of the decimal point. On SQLite the result SHALL be the true quotient rounded once. On DuckDB it SHALL be the true quotient rounded once when each operand has at most 10 fractional digits; an operand with more SHALL first be rounded to 10. On every other Tier-1 dialect the quotient SHALL be carried to at least `n + 10` fractional digits before the rounding. With `n` greater than 9, or not a literal, the quotient SHALL be `Float` and the function SHALL behave as `queries/scalar-functions` states.

#### Scenario: A ratio rounded in decimal
- **WHEN** a query selects `round(sum(big.small) / sum(big.qty), 2)`, `trunc(sum(big.small) / sum(big.qty), 2)` and `round(sum(big.small) / 3, 6)`
- **THEN** each is typed `Decimal`, with the values `1.20`, `1.19` and `4.780000`

#### Scenario: Ties and near-ties
- **WHEN** dimensions are `round(CAST(1 AS DECIMAL(10,0)) / 8, 2)`, `round(CAST(-1 AS DECIMAL(10,0)) / 8, 2)` and `round(CAST(124999999 AS DECIMAL(10,0)) / 1000000000, 2)`
- **THEN** they are `0.13`, `-0.13` and `0.12`

#### Scenario: A large quotient keeps its digits
- **WHEN** a query selects `round(sum(big.amount) / 3, 6)` and `round(sum(big.amount) / 3, -1)`
- **THEN** the values are `4115226300411522.433333` and `4115226300411520`

#### Scenario: Beyond nine digits the quotient is a float
- **WHEN** a query selects `round(sum(big.small) / 3, 10)` and `round(sum(big.small) / 3, big_n)` with `big_n` an integer column
- **THEN** each is typed `Float`

#### Scenario: The quotient on every dialect
- **WHEN** `round(sum(big.small) / sum(big.qty), 2)` is rendered for each Tier-1 dialect
- **THEN** each rendering divides in that dialect's decimal arithmetic with the dividend carried to at least 12 fractional digits, and none divides two floats

### Requirement: Exactness holds within the database's decimal precision

A `Decimal` result SHALL be exact as long as it fits the database's decimal type. An overflow the database reports SHALL reach the caller as its error. On ClickHouse, a `Decimal` product SHALL be computed with its operands widened to the widest decimal, and a `Decimal` `%` SHALL be computed with a divisor of the dividend's scale, so that neither returns a wrong number silently. The documentation SHALL state that Trino, SQL Server and Oracle cut fractional digits from a result whose precision would pass 38 digits.

#### Scenario: A ClickHouse product does not wrap
- **WHEN** `big.amount * big.amount` runs on ClickHouse for row `A`
- **THEN** the value is `152415787532388345526596758146624.78024691340000000001`

#### Scenario: A ClickHouse modulo across scales
- **WHEN** `sum(big.small) % 3` and `big.small % 3` run on ClickHouse
- **THEN** the values are `2.34` and, for row `A`, `1.00`

#### Scenario: An overflow is an error
- **WHEN** `big.amount * big.amount` runs on DuckDB for row `A`
- **THEN** the query fails with the database's overflow error, and no value is returned

### Requirement: SQLite computes decimals in decimal arithmetic

On SQLite, which has no decimal type, a `Decimal` value SHALL be carried as decimal text and computed exactly by functions SLayer provides on the connection. This SHALL hold at every position a number can reach: arithmetic and unary minus; `abs`, `ceil`, `floor`, `round`, `trunc` and `mod`; `sum`, `min` and `max` as aggregates, partitioned, and under a window frame; comparisons, `IN`, `BETWEEN` and null-safe equality, in filters, `HAVING`, join conditions and grain join-backs; `ORDER BY`, `GROUP BY`, `DISTINCT`, `count_distinct` and the ranking of `first` / `last`; and the casts and rounded quotient of this capability. Two decimals of equal value SHALL be one group, one distinct value and equal join keys, whatever their trailing zeros, and a `Decimal` SHALL equal an `Integer` of the same value. A `Decimal` entering an operation typed `Float` SHALL be read as a floating-point number there. A `Decimal` that a custom aggregation's expression reads as `{value}` SHALL be read as a floating-point number, since the expression is the author's SQL; a custom aggregation typed `Decimal` SHALL return its value as a decimal. A `Decimal` column SHALL be returned as a decimal value, never as text or a float. A field over a `TEXT` column SHALL be exact from the stored text; a field over a column of numeric affinity SHALL be exact from the value SQLite stored. Text that is not a number SHALL read as NULL.

#### Scenario: A TEXT column is exact end to end
- **WHEN** `sum(big.amount)` runs on SQLite
- **THEN** the value is the decimal `12345678901234567.3000000006`

#### Scenario: A numeric-affinity column is exact from the stored value
- **WHEN** a SQLite column declared `DECIMAL(38,10)` was given `12345678901234567.0000000001`, which SQLite stored as the integer `12345678901234568`, and `0.5`, and a `Decimal` field's `sum` is queried
- **THEN** the value is the decimal `12345678901234568.5`

#### Scenario: Comparison and membership
- **WHEN** queries on SQLite filter `big.small > 2.5`, `big.small = 10`, `big.small IN (3.33, 1.01)`, `big.small BETWEEN 1.5 AND 10`, and keep groups `HAVING sum(big.small) > 14`
- **THEN** they keep rows `A` and `B`; `A`; `B` and `C`; `A` and `B`; and the one group whose sum is `14.34`

#### Scenario: Ordering is numeric
- **WHEN** a query on SQLite lists `big.small` ordered ascending
- **THEN** the order is `1.01`, `3.33`, `10.00`, not the text order

#### Scenario: Equal values are one group and one key
- **WHEN** a SQLite `TEXT` column holds `1.0`, `1.00` and `2`, a query groups by its `Decimal` field, counts its distinct values, and joins it to an integer key holding `1` and `2`
- **THEN** there are two groups, the distinct count is 2, and every row joins

#### Scenario: Windows and ranked values
- **WHEN** queries on SQLite select `cumsum(sum(big.small))` by `big.id`, `sum(big.small)` over a two-row trailing window, `max(big.small, partition_by=big.qty)`, and `first(big.qty)` ordered by `big.small`
- **THEN** the running sums are `10.00`, `13.33`, `14.34`, the windowed sums `10.00`, `13.33`, `4.34`, each partition's maximum is its own `small`, and `first` is `5`

#### Scenario: Float operations read the decimal as a number
- **WHEN** queries on SQLite select `avg(big.small)`, `median(big.small)`, `stddev_samp(big.small)`, `percentile(big.small, p=0.5)` and `sum(big.small) / 3`
- **THEN** each is a float equal to the value DuckDB returns for the same query

#### Scenario: A custom aggregation reads the decimal as a number
- **WHEN** on SQLite `big` defines the aggregations `share_above` as `AVG(CASE WHEN {value} > {threshold} THEN 1.0 ELSE 0 END)` and `geomean` as `EXP(AVG(LN({value})))`, and a query selects `share_above(big.small, threshold=2.5)` and `geomean(big.small)`
- **THEN** each is a float equal to the value DuckDB returns for the same query

#### Scenario: Text that is not a number
- **WHEN** a SQLite `TEXT` column holds `12.5`, `abc` and an empty string, and a `Decimal` field's `sum` and `count` are queried
- **THEN** the sum is `12.5` and the count is 1

#### Scenario: The time spine and paging are unaffected
- **WHEN** a SQLite dataset with a `Decimal` field and a time dimension is queried by month with the spine, the field's `sum`, and `limit: 2, offset: 1`
- **THEN** the spine's empty months carry NULL, the populated ones their exact decimal sums, and the page holds the second and third months

### Requirement: Wire surfaces carry a Decimal column as a decimal

REST, MCP, the CLI and GraphQL SHALL write a `Decimal` value as `results/value-encoding` and `graphql/schema` state. The Postgres wire SHALL describe a `Decimal` column as `numeric` and send every digit, in the catalog (`information_schema.columns`, `pg_attribute`) and in a row description alike. Arrow Flight SQL SHALL describe a `Decimal` column as a 128-bit decimal of precision 38 and scale 9 with the type name `DECIMAL`, in `GetTables` and in a statement's schema; a value with more than nine fractional digits SHALL be rounded half away from zero to nine on that wire, and a value with more than 29 integer digits SHALL fail the statement with a typed error naming the column. A NULL SHALL stay NULL, and a list of decimals SHALL travel as its JSON array text with every digit. A `Float` column SHALL keep its current wire types.

#### Scenario: The Postgres wire sends every digit
- **WHEN** a client selects `sum(amount)` of `big` over the Postgres wire
- **THEN** the row description types the column `numeric` (1700) and the value text is `12345678901234567.3000000006`

#### Scenario: The catalog agrees with the row description
- **WHEN** a client reads `information_schema.columns` and the Flight `GetTables` schema for `big`
- **THEN** `amount` and `small` are `numeric` on the Postgres wire and a 128-bit decimal of scale 9 named `DECIMAL` on Flight, and `ratio` keeps its float types

#### Scenario: Flight rounds at nine digits
- **WHEN** a client selects `sum(amount)` and `sum(small)` of `big` over Arrow Flight
- **THEN** the columns are 128-bit decimals of scale 9 with the values `12345678901234567.300000001` and `14.340000000`

#### Scenario: NULLs and lists
- **WHEN** a client selects a `Decimal` column holding NULL and `collect(small)` over both wires
- **THEN** the NULL is NULL on both, and the list is the JSON array text `[1.01,3.33,10.00]` with each element's digits

### Requirement: Decimals are exact on Spark and Databricks

On Spark, a value typed `Decimal` SHALL be typed, computed and returned as this capability requires of every Tier-1 dialect, on Spark 3.5 and on Spark 4, with no session option. A rounded quotient of exact numbers SHALL be carried to at least `n + 10` fractional digits before the one rounding whenever the operands' integer digits and those `n + 10` digits fit 38 digits, although Spark's own decimal division keeps as few as 6 fractional digits when the result's precision would pass 38; beyond 38 digits Spark SHALL cut fractional digits as Trino and SQL Server do, and the documentation SHALL state it. An overflow SHALL keep the database's behaviour: NULL where ANSI mode is off (Spark 3.5's default), the database's error where it is on. Databricks SHALL render the same SQL.

#### Scenario: The decimal scenarios on Spark
- **WHEN** the exact-decimal scenarios every Tier-1 suite runs run on a live Spark 3.5 server and a live Spark 4 server
- **THEN** every check returns its oracle value, each `Decimal` cell as an exact decimal

#### Scenario: A quotient over a fractional divisor
- **WHEN** `round(CAST(big.small AS DECIMAL(12,2)) / CAST(big.qty AS DECIMAL(7,2)), 2)` is rendered for Spark
- **THEN** the quotient is carried to at least 12 fractional digits before it is rounded once, half away from zero

#### Scenario: A quotient past 38 digits
- **WHEN** `round(sum(big.amount) / sum(big.small), 2)` runs on Spark, `amount` a `DECIMAL(38,10)` and `small` a `DECIMAL(7,2)` column
- **THEN** it returns the oracle's value as an exact decimal, the quotient's fractional digits cut as Spark's decimal division cuts them

#### Scenario: Databricks renders the Spark SQL
- **WHEN** `round(sum(big.small) / sum(big.qty), 2)` is rendered for Databricks
- **THEN** it renders the SQL Spark runs

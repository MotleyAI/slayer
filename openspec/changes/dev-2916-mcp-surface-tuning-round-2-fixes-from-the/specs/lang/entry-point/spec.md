## ADDED Requirements

### Requirement: A statement's errors and warnings use no internal term
No error and no warning of a statement SHALL contain "Mode A", "Mode B" or a hyphenated form of either; an expression
of a statement that cannot be read SHALL be reported as an expression of the statement, quoted as written. A native
query's errors SHALL be exactly today's. The refusal of an unknown `date_trunc` unit in a statement SHALL list the
built-in units and, by name, every granularity the statement's datasource defines; with none defined, or no datasource
resolved, it SHALL list the built-in units only.

#### Scenario: An unknown unit over a datasource with its own granularity
- **WHEN** a datasource defines the granularity `quarter_hour` and `SELECT date_trunc('15 minutes', order_date) AS b, COUNT(*) AS n FROM orders GROUP BY 1` runs
- **THEN** it fails naming `'15 minutes'`, lists `quarter_hour` among the units, and contains no "Mode"

#### Scenario: An unknown unit with no datasource granularity
- **WHEN** the same statement runs over a datasource that defines none
- **THEN** it fails listing the built-in units and contains no "Mode"

#### Scenario: Every unreadable expression
- **WHEN** a statement holds, in turn, an empty parenthesis, an unbalanced one, a reserved function, a function outside the allowed set, a wrong `date_trunc` shape and a malformed interval
- **THEN** each fails with an error that contains neither "Mode A" nor "Mode B" in any spelling

#### Scenario: A native query's error is unchanged
- **WHEN** a native query's dimension is `date_trunc('15 minutes', orders.order_date)`
- **THEN** its error is exactly today's

### Requirement: A statement's warnings name a statement part
Every warning of a statement that carries a place — a normalization, broadcast, associated, unrelated-dataset,
degenerate re-aggregation, pushed semi-join, whole-periods, absent-value or repeated-rows warning — SHALL name it as a
part of the statement: the select item as written when exactly one select item carries the warned metric or
expression, else the CTE by its name or the subquery by its alias when the warned query is one, else the statement. Its
metric SHALL be named as the statement names it. Neither its place nor its sentence SHALL name a stage by its index, a
query object's key or a name SLayer minted. A native query's warnings SHALL be exactly today's.

#### Scenario: An associated warning
- **WHEN** `SELECT tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1` runs
- **THEN** its associated warning names `n` and a part of the statement, and neither `stages[` nor a minted name

#### Scenario: A warning inside a CTE
- **WHEN** `WITH t AS (SELECT tags.value AS tag, COUNT(*) AS n FROM customers GROUP BY 1) SELECT tag, n FROM t` runs
- **THEN** its associated warning names the CTE `t`

#### Scenario: Two select items of one metric
- **WHEN** a statement returns the warned metric under two select items
- **THEN** the warning names the statement, not one of the items

#### Scenario: A warning with no metric
- **WHEN** `SELECT name FROM customers WHERE tags.value = 'b'` runs
- **THEN** its pushed semi-join warning names the condition as written and no `stages[`

#### Scenario: Every located kind
- **WHEN** each warning kind that carries a place is restated for a statement
- **THEN** its place is a statement part or the statement

#### Scenario: A native query's warning is unchanged
- **WHEN** the native query those statements convert to runs
- **THEN** its warnings name `stages[0]`, as before this change

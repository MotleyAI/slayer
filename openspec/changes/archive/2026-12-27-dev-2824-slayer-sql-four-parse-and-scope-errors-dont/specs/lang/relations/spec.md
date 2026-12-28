## ADDED Requirements

### Requirement: A name that names nothing suggests the closest visible name
A relation name or a column name that names nothing SHALL fail with its typed error carrying a guess: the one
candidate closest to the written name, compared ignoring letter case and whatever its quoting, at one similarity
cutoff, shown as `Did you mean '<candidate>'?` with the candidate in its declared spelling, written as a statement
writes it (double-quoted when it is not a regular identifier). A name with no candidate at or above the cutoff SHALL get
no guess. The candidates SHALL be the names the written position could resolve to for this caller: for a relation,
names of its shape — a bare name among the datasets in scope, the statement's CTE names and the time spine; a
`<model>.<dataset>` name among the `<model>.<dataset>` names; for a column, the columns of `FROM` (of the qualifying
relation, when qualified; every column no `USING` or `NATURAL` key consumed, in a join), plus the select aliases and
model-scoped metrics where `lang/conformance` lets the clause resolve them. A dataset of a model invisible to the caller
(`models/model-access`) and a dataset outside the statement's `data_source` SHALL never be a candidate. A hidden
dataset, field or measure MAY be the guess, and SHALL NOT be one of the names the error lists. An unknown
`<model>.<dataset>` SHALL list that model's datasets; an unknown bare relation name SHALL list the datasets in scope
when they are at most 20, and none otherwise; an unknown column SHALL list its relation's columns. Every SQL door
SHALL report the same error.

#### Scenario: A misspelled bare relation
- **WHEN** a store holds a few datasets, among them `orders` with fields `order_total` and `ordered_at`, and `SELECT SUM(order_total) FROM ordrs` runs
- **THEN** it fails with the typed relation error naming `ordrs`, suggesting `Did you mean 'orders'?` and listing the datasets

#### Scenario: A misspelled model
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_modl.emp` runs
- **THEN** it fails with the typed relation error naming `scott_modl.emp` and suggesting `Did you mean 'scott_model.emp'?`

#### Scenario: A misspelled column
- **WHEN** `SELECT SUM(order_totl) FROM orders` runs
- **THEN** it fails with the typed column error naming `order_totl`, listing the relation's columns and suggesting `Did you mean 'order_total'?`

#### Scenario: No close match, no guess
- **WHEN** `SELECT 1 AS x FROM zzzz` and `SELECT qqqq FROM orders` run
- **THEN** each fails with its typed error and no `Did you mean`

#### Scenario: A quoted name of another case
- **WHEN** only `orders` is stored and `SELECT COUNT(*) AS n FROM "ORDERS"` runs
- **THEN** it fails with the typed relation error suggesting `Did you mean 'orders'?`

#### Scenario: A CTE and the time spine are guessed
- **WHEN** `WITH totals AS (SELECT 1 AS x) SELECT x FROM totls` and `SELECT timestamp FROM time_spin` run
- **THEN** the first suggests `Did you mean 'totals'?` and the second `Did you mean 'time_spine'?`

#### Scenario: A qualified and a joined column miss
- **WHEN** `SELECT o.order_totl FROM orders o` and `SELECT dnam FROM scott_model.emp e JOIN scott_model.dept d USING (deptno)` run
- **THEN** the first suggests `Did you mean 'order_total'?` and the second `Did you mean 'dname'?`

#### Scenario: A select alias is guessed where the clause reads aliases
- **WHEN** `SELECT deptno, AGG(emp_count) AS headcount FROM scott_model.emp GROUP BY deptno ORDER BY headcont` runs
- **THEN** it fails with the typed column error suggesting `Did you mean 'headcount'?`

#### Scenario: A hidden name is guessed, never listed
- **WHEN** `orders` is hidden and holds the hidden field `cost` and the hidden measure `internal_margin`, and `SELECT 1 AS x FROM ordrs`, `SELECT SUM(cots) FROM orders` and `SELECT AGG(internal_margn) FROM orders` run
- **THEN** each suggests the hidden name, and no error lists `orders`, `cost` or `internal_margin`

#### Scenario: A name the caller cannot see is never suggested
- **WHEN** a caller with tags `{fin}` runs `SELECT 1 AS x FROM hrr` in a store holding `hr` tagged `{hr}`
- **THEN** the error neither suggests nor lists `hr`, exactly as for a store without `hr`, while a bypass caller is suggested `hr`

#### Scenario: A dataset of another datasource is never suggested
- **WHEN** `orders` exists only in datasource `other` and `SELECT 1 AS x FROM ordrs` runs with `data_source` naming another datasource
- **THEN** the error neither suggests nor lists `orders`

#### Scenario: Many datasets are not listed
- **WHEN** the datasets in scope are more than 20, among them `orders`, and `SELECT 1 AS x FROM ordrs` runs
- **THEN** the error suggests `Did you mean 'orders'?` and lists no dataset

#### Scenario: Every door reports the guess
- **WHEN** `SELECT SUM(order_total) FROM ordrs` runs through MCP, REST, the CLI, the Python client, the Postgres wire and Flight SQL
- **THEN** each reports the typed relation error with `Did you mean 'orders'?`

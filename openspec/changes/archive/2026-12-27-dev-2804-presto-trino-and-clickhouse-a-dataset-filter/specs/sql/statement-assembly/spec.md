## ADDED Requirements

### Requirement: A restriction across a to-many relationship runs on every database

A filter that restricts rows by rows related across a to-many relationship — a dataset's filter reading a joined
dataset, or a query filter pushed as a semi-join — SHALL return, on every Tier-1 database, the rows for which the
filter holds on some row of the row's join product over the relationships it reads, each hop joined with its declared
join type (LEFT by default, so a hop with no related row contributes NULL columns). A source row SHALL be returned
exactly as many times as the source holds it, and a row whose join key is NULL SHALL be kept exactly when the filter
holds on its join product.

SLayer SHALL emit the restriction in a form the database runs, chosen by where that database lets a correlated
subquery read the outer row:

- **Nowhere** (ClickHouse): every such restriction SHALL be a keyed join, and the statement SHALL hold no correlated
  subquery.
- **A subquery's `WHERE` only** (Trino, Presto, Spark, Snowflake, Redshift, BigQuery, and every database that
  declares nothing): the restriction SHALL be a correlated `EXISTS` whose outer references all sit in its `WHERE` when the
  filter rejects a row with no related row and reads no value joined to the outer row inside the subquery; every
  other restriction SHALL be a keyed join.
- **A join's `ON`** (MariaDB, Oracle): the restriction SHALL be a correlated `EXISTS` whose outer references sit in
  its `WHERE` or in the `ON` of its joins, never inside a derived table.
- **A derived table** (Postgres, MySQL, SQL Server, SQLite, DuckDB, MotherDuck): the statement SHALL be the one
  emitted before this change.

A **keyed join** SHALL be a relation over a second read of the restricted rows' source joined to the related rows,
holding the distinct values of every source column the restriction reads for which the filter holds, joined to the
restricted rows on all of those columns with NULL matching NULL. Every form a database can run SHALL return the same
rows.

Scenarios use `customers(id, tier)` with rows `(1, gold)`, `(2, silver)`, `(3, silver)`, `(4, silver)`, and
`orders(id, customer_id, status, amount)` with rows `(10, 2, ok, 5)`, `(11, 2, bad, 0)`, `(12, 3, bad, 7)`,
`customers` joining `orders` one-to-many on `id → customer_id`. "Every Tier-1 server" is Postgres, MySQL, MariaDB,
SQL Server, Oracle, ClickHouse, Trino, Presto, Spark 3.5 and 4.3, BigQuery, Snowflake, Redshift and MotherDuck.

#### Scenario: A dataset filter across a to-many hop
- **WHEN** a dataset `buying_customers` over `customers` has the filter `orders.amount > 0`, and a query counts
  `buying_customers.*` on every Tier-1 server
- **THEN** it returns 2: customers `2` and `3`

#### Scenario: A dataset filter that holds on a row with no related row
- **WHEN** a dataset `idle_customers` over `customers` has the filter `orders.id is null`, and a query lists its
  `id` on every Tier-1 server
- **THEN** it returns `1` and `4`

#### Scenario: A filter that holds on a null-extended related row
- **WHEN** a query rooted at `customers` filters on `tier = 'gold' or orders.status = 'ok'` and counts customers, on
  every Tier-1 server
- **THEN** it returns 2: the gold customer with no orders and the silver customer with an `ok` order

#### Scenario: NULL keys, equal keys and repeated rows
- **WHEN** a keyless `accounts(code, tier)` holds `(NULL, gold)`, `(NULL, silver)`, `(5, gold)`, `(5, silver)` and
  `(6, silver)` twice, `entries(account_code, status)` holds `(5, bad)`, `accounts` joins `entries` on
  `code → account_code`, and queries rooted at `accounts` list `code` and `tier` under the filter
  `tier = 'gold' or entries.status = 'ok'`, and under the filter `entries.account_code is null`, on every Tier-1
  server and under every form SQLite and DuckDB can run
- **THEN** the first returns `(NULL, gold)` and `(5, gold)`, never `(5, silver)` or `(NULL, silver)`; the second
  returns `(NULL, gold)`, `(NULL, silver)` and `(6, silver)` twice

#### Scenario: Every form returns the same rows
- **WHEN** a restriction of each kind — a dataset filter's association, a null-rejecting and a null-extended query
  filter, a filter across two hops, a filter reading two first-level relationships, a filter on a list in a related
  dataset, a filter reading a value attached to the outer row, and one restricting each kind of body a semi-join can
  restrict (a base query, a windowed and a ranked aggregate's producer, an association producer, a gated one-row
  base) — runs on SQLite and on DuckDB under each form the database can run, the keyed join among them
- **THEN** every form returns the rows the database's own form returns

#### Scenario: A database that reads the outer row only in a subquery's WHERE
- **WHEN** the null-extended filter above, and a filter comparing a related row's value with a value attached to the
  outer row, are rendered for Trino, Presto, Spark, Snowflake, Redshift and BigQuery
- **THEN** each statement holds no reference to an outer row outside a subquery's `WHERE`
- **AND** the filter `orders.status = 'ok'` on the same query is still a correlated `EXISTS`

#### Scenario: A database that declares nothing
- **WHEN** the null-extended filter above is rendered for a dialect that does not declare where a correlated subquery
  may read the outer row
- **THEN** the statement is the one a `WHERE`-only database gets

#### Scenario: ClickHouse holds no correlated subquery
- **WHEN** the dataset filters and the query filters above, the filter `orders.status = 'ok'`, and a query under a
  join-based session policy are rendered for ClickHouse
- **THEN** no statement holds a correlated subquery or an `allow_experimental_correlated_subqueries` setting

#### Scenario: ClickHouse needs no server version, setting or privilege
- **WHEN** the dataset filter `orders.amount > 0` and the null-extended query filter above run on a ClickHouse 24.8
  server, and for a `readonly = 1` user on a current server
- **THEN** each returns the rows the scenarios above state, and no server profile is read to decide it

#### Scenario: A filter pushed inside an expanded query-backed stage on ClickHouse
- **WHEN** a ClickHouse query reads a query-backed dataset whose expanded stage pushes a filter across a to-many
  relationship
- **THEN** it runs and returns the restricted rows

#### Scenario: ClickHouse Distributed tables
- **WHEN** `customers` and `orders` are ClickHouse `Distributed` tables with related rows on different shards, and
  the dataset filter and the null-extended query filter above run under `distributed_product_mode = 'deny'`
- **THEN** each returns the rows the scenarios above state

#### Scenario: Statements that ran before are unchanged
- **WHEN** a restriction of each kind listed under "Every form returns the same rows" is rendered for Postgres,
  MySQL, SQL Server, SQLite and DuckDB
- **THEN** each statement is identical to the one emitted before this change

#### Scenario: Oracle keeps the rows with no related row
- **WHEN** the null-extended filter above runs on Oracle 18, 21 and 23
- **THEN** it returns 2, and its statement holds no outer reference inside a derived table

## MODIFIED Requirements

### Requirement: Statements are composed as a syntax tree and rendered once

Every generated statement, including its CTEs, stages, producers, outer projection and
filters, SHALL be composed as a syntax tree and rendered to SQL text once, after its last
rewrite. SQL text that has already been emitted for a statement SHALL NOT be parsed back
for any purpose — to compose a larger statement, to apply a session policy, to decide a
database refusal, to read the response's result columns, to find the tables a cached result
depends on, or to probe column types; each of these reads or rewrites the statement's
syntax tree. Only the validators that exist to check the emitted text read it. A
dialect-specific clause (a function name, pagination syntax, identifier quoting) chosen
during composition SHALL therefore reach the emitted SQL unchanged.

#### Scenario: A statement is never rendered while it is being composed

- **WHEN** any query in the test suite is compiled on any dialect
- **THEN** no statement-level SQL node is rendered to text before the final render
- **AND** a deliberate render-then-reparse inside composition (verbatim or with the text
  edited in between) fails the harness law

#### Scenario: T-SQL composition needs no re-parse

- **WHEN** a transform-chain query with a limit is compiled for T-SQL
- **THEN** the emitted SQL is produced without parsing any previously emitted SQL
- **AND** a composition failure raises an error instead of falling back to a different
  statement shape

#### Scenario: No execution parses a statement it rendered

- **WHEN** any engine operation in the test suite runs — execute, dry run, explain,
  cache evict or refresh, column-type probe, join-cardinality detection, model save
- **THEN** no SQL text equal to a statement rendered during that operation is parsed,
  except by the emitted-text validators
- **AND** a deliberate re-parse of the rendered statement, directly in the execution
  pipeline or several calls below it, fails the harness law

#### Scenario: Result columns and cache tables match the rendered statement

- **WHEN** a query is executed on any dialect, including one whose result names are
  length-fitted or mangled on emission
- **THEN** the response's result columns are the statement's canonical result keys in
  projection order
- **AND** the tables recorded for cache invalidation are exactly the physical tables the
  executed (policy-scoped) statement reads

#### Scenario: A list read beside a restriction runs on ClickHouse
- **WHEN** a ClickHouse query both unnests a list and filters across a to-many relationship in the same SELECT, on a
  server from 25.4 up to (excluding) 25.8
- **THEN** it is not refused: it runs and returns the restricted rows, its statement holding no correlated subquery

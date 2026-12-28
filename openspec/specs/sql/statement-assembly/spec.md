# sql/statement-assembly Specification

## Purpose
Defines how a generated SQL statement is composed and rendered: composition as a syntax
tree with a single render to text, one top-level `WITH` on every dialect, where post-phase
filters apply, and how a query-backed model's backing statement is wrapped.

## Requirements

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

### Requirement: One top-level WITH on every dialect

A generated statement SHALL carry all of its CTEs in a single top-level `WITH`. No `WITH`
SHALL appear inside a derived table or a CTE body, on any dialect. The public projection,
`ORDER BY` and pagination SHALL apply to the outermost `SELECT`; pagination SHALL use the
dialect's own syntax (T-SQL `TOP` / `OFFSET … FETCH NEXT`, with `ORDER BY (SELECT NULL)`
supplied when an offset has no ordering).

#### Scenario: Paginated transform chain on every dialect

- **WHEN** a query with a transform (e.g. `cumsum(sum(amount))`), an `order` and a `limit`
  is compiled on each supported dialect
- **THEN** the statement begins with the chain's `WITH` and no derived table contains a
  `WITH`
- **AND** only the public fields are projected, ordered and limited in the dialect's
  pagination syntax
- **AND** executing it on SQLite and DuckDB returns the same rows as before this change

#### Scenario: T-SQL offset without an ordering

- **WHEN** a transform-chain query with an `offset` and no `order` is compiled for T-SQL
- **THEN** the outer `SELECT` carries `ORDER BY (SELECT NULL)` followed by
  `OFFSET … ROWS FETCH NEXT … ROWS ONLY`

#### Scenario: Ordering by a field that is not projected

- **WHEN** a transform-chain query orders by a field that is not in its public projection
- **THEN** the outer `ORDER BY` resolves that field against the columns the chain carries
- **AND** the field is not added to the result rows

### Requirement: Post-phase filters apply at the chain's final select

A filter evaluated after transforms (a post-phase filter) SHALL be applied as the `WHERE`
of the transform chain's final `SELECT` over the last chain step, combined with `AND`
as syntax-tree nodes. It SHALL NOT be applied in the base aggregation, so it never
removes rows before a transform is computed. Every column it references SHALL be one the
last chain step carries.

#### Scenario: Filter on a transform result keeps the transform's input rows

- **WHEN** a query computes `cumsum(sum(amount))` by month and filters on that cumulative
  value being greater than 50
- **THEN** the filter appears in the final select over the last chain step, not in the
  base CTE
- **AND** the cumulative values of the surviving rows equal those of the unfiltered query

#### Scenario: Filter over a non-projected composite dimension

- **WHEN** a post-phase filter references a computed dimension by its expression
- **THEN** the filter resolves against a column carried by the last chain step
- **AND** executing on DuckDB returns only the matching rows

#### Scenario: Mixed AND / OR filter conjuncts keep their grouping

- **WHEN** a query has several filters in the same phase, one of which is an `OR`
- **THEN** each conjunct keeps its grouping when combined with `AND`
- **AND** executing on DuckDB returns the rows satisfying every filter

### Requirement: Query-backed model wraps compose over the unrewritten statement

The backing SQL of a query-backed model SHALL be built by wrapping the stage statement's
syntax tree in the flat-rename projection before any identifier fitting or dialect alias
mangling, then rendered and fitted once. The persisted backing SQL's column names SHALL be
the fitted flat names that the model's columns reference.

#### Scenario: Over-limit dotted names on a mangling dialect

- **WHEN** a query-backed model whose output names are dotted and exceed the dialect's
  identifier limit is expanded for BigQuery or T-SQL
- **THEN** the backing SQL's output columns equal the model columns' fitted names
- **AND** the same model expanded for DuckDB executes and returns rows keyed by its
  column names

### Requirement: A cast to INT is 64-bit

Wherever generated SQL casts a value to SLayer's INT type, the cast target SHALL be the dialect's 64-bit integer type, so an integer value that fits in 64 bits is returned unchanged. A value already cast to that target SHALL NOT be cast again.

#### Scenario: Large integers survive a derived INT column
- **WHEN** a model's derived INT column computes values above 2³¹ on Postgres and DuckDB and a query selects it
- **THEN** the generated SQL casts it to the 64-bit integer type and the values are returned unchanged

#### Scenario: No double cast
- **WHEN** a derived INT column's expression is itself a cast to the 64-bit integer type
- **THEN** the generated SQL casts it once

### Requirement: A column reference renders the same in every clause

Within one relational scope, every reference that reads the same physical column of a dataset field — a host
field or a joined dataset's field across any relationship path — SHALL render as the same identifier in every
clause that reads it: the projection, `GROUP BY`, `ORDER BY`, `WHERE`, `HAVING`, aggregate arguments, ranking
and partition expressions, time truncation, a semi-join `EXISTS`, and the inner reads of an untrusted to-one
hop's distinct projection. That identifier SHALL be quoted exactly as the dialect quotes any other emitted
column identifier, so a mixed-case column reaches the same physical column on a case-folding dialect; a value
the distinct projection carries out under the field's own name SHALL be projected and read back under that
same quoted identifier. Other result aliases and columns read back from a materialised stage or CTE are outside
this requirement. A plain field reference whose relationship path or leaf does not resolve to a declared field
SHALL fail closed with the typed unknown-reference error in every clause, filters and ordering included, and no
SQL SHALL be emitted.

Each scenario that names no relationship shape holds both for untrusted relationships (read through the
distinct projection) and for trusted ones (a flat join).

#### Scenario: A joined mixed-case dimension filtered on itself

- **WHEN** `orders` (`orderNumber`) relates to `accounts` (`extRef`) and a query with population `orders` has
  dimensions `orderNumber` and `accounts.extRef` and the filter `accounts.extRef = 'a'`, on Postgres or
  Snowflake
- **THEN** every read of `extRef` is quoted under one qualifier in the projection, `GROUP BY` and `WHERE`, and
  on an untrusted relationship the distinct projection reads the quoted column from the `accounts` table and
  projects it under the same quoted name

#### Scenario: A joined mixed-case dimension grouped under a measure

- **WHEN** a query with population `orders` has the dimension `accounts.extRef` and the measure
  `{"formula": "count(*)"}`, with no filter, on Postgres or Snowflake
- **THEN** `extRef` is quoted in the projection and `GROUP BY`, and inside the distinct projection on an
  untrusted relationship

#### Scenario: A joined mixed-case field as an aggregate argument and in a post-aggregation filter

- **WHEN** a query with population `orders` has the dimension `orderNumber`, the measures
  `max(accounts.signedUpAt)` and `count(distinct accounts.extRef)`, and a filter on that count
- **THEN** every read of `signedUpAt` and `extRef` is quoted, inside the aggregates and in the `HAVING` that
  filters on them

#### Scenario: A two-hop mixed-case field

- **WHEN** `accounts` relates to `regions` (`regionName`) and a query with population `orders` groups by
  `accounts.regions.regionName`
- **THEN** `regionName` is quoted and qualified by the alias under which the `regions` table is read

#### Scenario: The same mixed-case leaf on two hops

- **WHEN** `accounts` and `regions` both declare `displayName` and a query with population `orders` groups by
  `accounts.displayName` and `accounts.regions.displayName` over untrusted relationships
- **THEN** both reads are quoted, each qualified by the alias of the table it reads, inside the nested distinct
  projections

#### Scenario: A two-hop field under a fitted or colliding relationship alias

- **WHEN** a two-hop path's alias is shortened to the dialect's identifier limit, or disambiguated against a
  dataset literally named `<a>__<b>`
- **THEN** the mixed-case field's qualifier equals the alias under which its table is read, and the field is
  quoted

#### Scenario: A filter on a two-hop path whose alias collides with a dataset name

- **WHEN** `orders` relates to `stores` → `regions` and to a dataset literally named `stores__regions`, and a
  query filters on `stores.regions.population = 1`
- **THEN** every read of `population` is qualified by the alias under which the `regions` table is read

#### Scenario: A joined mixed-case time dimension

- **WHEN** a query with population `orders` has the time dimension `month(accounts.signedUpAt)`, directly and
  as the time axis of a duration window and of a collapsed window grain
- **THEN** `signedUpAt` is quoted inside every truncation and window-source expression that reads it

#### Scenario: A ranked aggregate partitioned or ordered by a joined mixed-case field

- **WHEN** a `first` / `last` measure is partitioned by `accounts.extRef`, and separately ranked by the joined
  mixed-case time field `accounts.signedUpAt`
- **THEN** the joined field is quoted inside the ranked subquery

#### Scenario: Ordering by a joined mixed-case field

- **WHEN** a query orders by `accounts.extRef` while projecting it, while grouping without projecting it, and
  in an ungrouped query that neither projects nor materialises it
- **THEN** every source-column read of `extRef` is quoted

#### Scenario: A mixed-case field inside a semi-join

- **WHEN** a query with population `accounts` filters through its to-many relationship to `orders` on
  `orders.orderNumber = 'n1'`, lowered to an `EXISTS`
- **THEN** `orderNumber` is quoted inside the `EXISTS`

#### Scenario: Lowercase fields are unchanged

- **WHEN** every field name is lowercase
- **THEN** the emitted SQL is byte-identical to the SQL emitted before this requirement

#### Scenario: Joined mixed-case fields execute on Postgres

- **WHEN** Postgres tables are created with quoted camelCase names and the first two scenarios' queries execute
  against them
- **THEN** both return the hand-computed rows

#### Scenario: An unresolvable plain field fails closed

- **WHEN** a plain field reference reaching SQL emission names a leaf its terminal dataset does not declare, or
  a relationship path that does not resolve, in a projection, a filter, an ordering, or a semi-join node
- **THEN** generation fails with the typed unknown-reference error and no SQL is emitted

### Requirement: A producer is emitted once per statement

A producer — an aggregate that needs its own rows, compiled as one planned body over one set of rows — SHALL be
emitted once per statement and read from every plan that reads it, wherever that plan is rooted. Its identity SHALL
NOT depend on how the field filters it inherits were written — a `date_range`, one filter string joining conjuncts
with `AND`, or separate filters — nor on which plan handed them to it. A row restriction written on an aggregate
(`FILTER (WHERE c)`) SHALL stay that aggregate's own, never merged with an equal query filter. Sharing a producer
SHALL NOT change any result.

#### Scenario: Read by the outer plan and by a producer inside it

- **WHEN** a query with population `customers`, dimension `customers.region`, metric `count(customers.*)` and filter
  `orders.amount > avg(orders.amount, partition_by=CASE WHEN sum(orders.amount, partition_by=orders.status) > 250 THEN 1 ELSE 0 END)`
  is compiled on SQLite and on DuckDB
- **THEN** the statement holds exactly one CTE computing `sum(orders.amount)` by `orders.status`
- **AND** both the outer plan's filter and the `avg` producer read that CTE
- **AND** executing it returns the same rows as before this change

#### Scenario: Keyed through a dimension alias

- **WHEN** a query with dimensions `customers.region` and `band` =
  `CASE WHEN sum(orders.amount, partition_by=customers.region) > 250 THEN 1 ELSE 0 END`, metrics
  `orders.total_revenue` and `returns.total_returns`, and filter `orders.amount > avg(orders.amount, partition_by=band)`
  is compiled on SQLite and on DuckDB
- **THEN** the statement holds exactly one CTE computing `sum(orders.amount)` by `customers.region`
- **AND** executing it returns the same rows as before this change

#### Scenario: A partitioned aggregate in a dimension beside a cross-dataset metric

- **WHEN** over the shop seed (`orders`, `customers`, model metric `revenue_per_customer`) a query without a population
  has dimension `iif(sum(orders.amount, partition_by=orders.status) > 100, 'h', 'l')`, time dimension
  `orders.created_at` by day with `date_range` `["2024-02"]`, metric `revenue_per_customer`, and an `inner`
  extension relationship from `orders.customer_id` to `customers.id`, compiled on SQLite and on DuckDB
- **THEN** the statement holds exactly one CTE computing `sum(orders.amount)` by `orders.status`, and no two CTEs
  with the same definition
- **AND** executing it returns `h`, 2024-02-14, 120 and `l`, 2024-02-02, 12

#### Scenario: The range written three ways

- **WHEN** the same query runs without the extension relationship, with its range written as the `date_range`, as
  the one filter string `orders.created_at >= '2024-02-01' and orders.created_at < '2024-03-01'`, and as those two
  bounds in separate filters
- **THEN** each statement holds exactly one CTE computing `sum(orders.amount)` by `orders.status`
- **AND** the three return the same rows

#### Scenario: Read through another producer route

- **WHEN** `sum(orders.amount, partition_by=orders.status)` is read by a dimension and also by an order key, by a
  windowed metric, or by a time-shifted metric of the same filtered query
- **THEN** each statement holds exactly one CTE computing it over one set of rows

#### Scenario: A FILTER restriction equal to a query filter

- **WHEN** a query filters `orders.status = 'paid'` and measures an aggregate carrying
  `FILTER (WHERE orders.status = 'paid')` beside a partitioned aggregate without one
- **THEN** the restricted aggregate keeps its restriction, the other reads every row the query filter keeps, and
  every value equals the one before this change

### Requirement: Each distinct relation is emitted once per statement
A generated statement SHALL hold no two CTEs with the same definition — the same body, column list and quoting, once
the CTEs each reads are themselves shared. Definitions SHALL be compared as the built statement holds them — the
statement handed to rendering, the type probe and EXPLAIN — so every rewrite of a CTE body made while building it
precedes the comparison. Every place that needs such a relation SHALL read the one CTE emitted for it:
the other CTEs and the final select alike. A relation's references SHALL be rebound by SQL scoping, so a derived table,
alias or nested definition that shadows a CTE name is never redirected. A recursive CTE is never shared. A stage
relation survives in place of a non-stage twin. Sharing SHALL NOT change any executed value, response warning,
reported stage or result key.

#### Scenario: Two producers over the same rows share their row relation
- **WHEN** a query by `account_snapshots.customer_id` selects `avg` and `count` of a `last` and `sum` of a `first`, each partitioned by `account_id` and `customer_id`
- **THEN** the emitted SQL holds one relation grouping `account_snapshots` by `account_id` and `customer_id`, read by both pick producers, and every value is unchanged

#### Scenario: Nested producers share their row supply
- **WHEN** a nested second-order metric over two datasets' constituents supplies its constituents' cells
- **THEN** the emitted SQL holds one cell-union relation and one host-row relation for that grain, and every value is unchanged

#### Scenario: A spine stage's row-supply branch shares the stage's host rows
- **WHEN** a downstream stage filters over a spine stage whose rows are supplied by its population's in-frame cells
- **THEN** the emitted SQL holds one relation of the host's grouped rows over the spine, and every value is unchanged

#### Scenario: The unit row is emitted once
- **WHEN** a dimensionless query nests a producer that is itself dimensionless
- **THEN** the emitted SQL holds one unit-row relation

#### Scenario: A shift with no frame to move reads the base relation
- **WHEN** a self-joined `time_shift` runs with no frame bound to move
- **THEN** the emitted SQL holds no shifted relation equal to the base relation; the self-join reads the base relation on both sides, and every value is unchanged

#### Scenario: Equal definitions from separate sources share one relation
- **WHEN** one query-backed model is read by two stages, or two stages have equal definitions
- **THEN** the emitted SQL holds one relation per distinct definition, and the result rows and keys are unchanged

#### Scenario: A chain of equal relations collapses bottom-up
- **WHEN** two relations are equal and two others are equal once each reads its own one of the first pair
- **THEN** the emitted SQL holds one of each pair, the survivor of the second reading the survivor of the first

#### Scenario: Equal bodies under different column lists stay separate
- **WHEN** two CTEs have equal bodies but different column lists
- **THEN** both are emitted

#### Scenario: A shadowing name is never redirected
- **WHEN** a CTE body uses a derived table, alias or nested definition spelled like a shared CTE's dropped twin
- **THEN** that local name keeps its binding, and the statement parses and runs on every Tier-1 dialect

#### Scenario: The final select reads a shared relation
- **WHEN** the final select reads a relation whose equal twin was emitted earlier
- **THEN** the final select reads the twin, and no dropped name is bound anywhere in the statement

#### Scenario: Relations equal only once an untrusted hop is read through its distinct projection
- **WHEN** two CTEs of one statement differ only in how they spell a restriction to rows matched across an untrusted
  hop, and reading that hop through its distinct projection gives both the same body
- **THEN** the built statement holds one of them, read by every place that read either

### Requirement: A MariaDB server returns what a MySQL server returns

On a `mariadb` datasource every query SHALL return the rows the same query returns on a MySQL 8.0 server holding the
same data, by logical type, or SHALL fail at plan time where MySQL does, naming MariaDB; SQL that MariaDB rejects or
evaluates differently SHALL never be emitted. This SHALL hold on MariaDB 10.6 and later. SLayer SHALL read a MariaDB
server's version only to decide set operations: `INTERSECT` and `EXCEPT`, `ALL` included, SHALL run natively from
10.5 and SHALL be computed by SLayer's emulation on an older server or one whose version cannot be read.

Scenarios use `orders(id, region, amount DECIMAL(10, 2), customer_id, status)` with rows `(1, EU, 10, 2, ok)`,
`(2, EU, 20, 3, bad)`, `(3, EU, 30, 3, bad)`, `(4, US, NULL, 3, bad)`, and `customers(id, tier)` with rows
`(1, gold)`, `(2, silver)`, `(3, silver)`, `orders` joining `customers` many-to-one on `customer_id`.

#### Scenario: An offset function with a default
- **WHEN** a raw-row query on MariaDB lists `orders.id`, `LAG(orders.amount, 1, 0) OVER (ORDER BY orders.id)` and
  `LEAD(orders.amount, 2, -1) OVER (ORDER BY orders.id)`
- **THEN** orders `1` to `4` carry `0, 10, 20, 30` and `30, NULL, -1, -1`

#### Scenario: An aggregate ordered with its NULL placement
- **WHEN** a query on MariaDB groups by `orders.region` with the metric `sum(orders.amount)` ordered ascending, and
  NULL placed last
- **THEN** it returns `EU, 60` then `US, NULL`

#### Scenario: Exact variance over an exact numeric
- **WHEN** a query on MariaDB has the metrics `stddev_pop(orders.amount)` and `var_pop(orders.amount)`, and a raw-row
  query lists `VAR_POP(orders.amount) OVER (PARTITION BY orders.region)`
- **THEN** they are `8.16496580927726` and `66.66666666666667` within 1e-12, on the EU rows of the window too, never
  values rounded to six decimal places

#### Scenario: A spine of more than a thousand buckets
- **WHEN** a spine query on MariaDB at day granularity spans 1,500 days
- **THEN** it returns 1,500 rows

#### Scenario: Set operations by server version
- **WHEN** an `INTERSECT ALL` statement is planned for MariaDB servers reporting 10.4, 10.5 and an unreadable version
- **THEN** the 10.5 server gets the native operator and the others SLayer's emulation, all returning the same rows

### Requirement: An emitted identifier is one the database reads

Every identifier in SQL that SLayer emits for a database that declares the names it reads unquoted — a column, a
qualifier, a table, derived-table or CTE alias, or a CTE name, whether SLayer minted it or a user wrote it — SHALL be
one that database reads. A name that database cannot read unquoted SHALL be emitted quoted, exactly as written, at every occurrence in the statement, so its
definition and every read of it name the same object. This holds on every render path: the query statement and
every statement SLayer runs besides it (type probes, validation wraps, column-type probes, row and distinct counts).

Oracle declares its rule: a name is read unquoted only when it starts with a letter of any script and continues with
letters, digits, `_`, `$` or `#`; every other name SHALL be quoted on Oracle. A database that declares no rule keeps
sqlglot's quoting. A name a database reads unquoted SHALL be emitted as it is today, and no dialect's emitted SQL SHALL change other than by quoting a name that database cannot read unquoted, or as the requirement "A SELECT without a FROM reads the database's one-row table" states.

#### Scenario: A grouped query ordered by a window runs on Oracle

- **WHEN** a query with population `orders` groups by `status` and orders by a window over its measure, on Oracle
- **THEN** every SLayer-minted identifier starting with `_` in the emitted SQL (the `_cm_<dataset>_windows` CTE name,
  the `_stage_inner` and `_outer` aliases, the `__slayer_id_<i>` and `__slayer_w_<i>` columns) is quoted at every
  occurrence
- **AND** the statement runs on Oracle 23 Free and 21 XE and returns the expected rows in the expected order

#### Scenario: A semi-join under a filter runs on Oracle

- **WHEN** a query with population `orders` filters on a field of a related dataset through a semi-join, on Oracle
- **THEN** no identifier in the emitted SQL is unquoted unless Oracle reads it unquoted
- **AND** the statement runs on Oracle 23 Free and 21 XE and returns the expected rows

#### Scenario: A multi-stage query runs on Oracle

- **WHEN** a query reads a previous stage's results (a `__slayer_stage_<name>` relation), on Oracle
- **THEN** the stage relation's name and every minted alias and column reading it are quoted at every occurrence
- **AND** the statement runs on Oracle 23 Free and 21 XE and returns the expected rows

#### Scenario: A first/last ranked pick runs on Oracle

- **WHEN** a query has a `first` or `last` aggregation compiled as a ranked subquery, on Oracle
- **THEN** the ranked subquery's minted aliases and columns are quoted at every occurrence
- **AND** the statement runs on Oracle 23 Free and 21 XE and returns the expected value

#### Scenario: A statement run besides the query quotes its minted names

- **WHEN** SLayer renders, for Oracle, a statement other than the query statement whose syntax holds a minted name
  starting with `_` (a type probe over a sample, a validation wrap)
- **THEN** that name is quoted at every occurrence

#### Scenario: Every name Oracle cannot read unquoted is quoted as written

- **WHEN** a statement for Oracle holds identifiers named `_x`, `__X`, `$x`, `#x` and `1x`, each as a column, a
  qualifier, a table alias, a derived-table alias and a CTE name
- **THEN** each is emitted quoted, with its case and characters exactly as written, at every occurrence

#### Scenario: A name Oracle reads unquoted is emitted as today

- **WHEN** a statement for Oracle holds identifiers named `a`, `Ab`, `x$y`, `x#y` and `ünï`, and an already-quoted
  `"_x"`
- **THEN** each is emitted exactly as it is today: the plain names unquoted, the quoted one quoted

#### Scenario: Other dialects are unchanged

- **WHEN** the same statements, with names starting with `_`, are rendered for every other dialect SLayer targets
- **THEN** the emitted SQL is byte-identical to what it is without this requirement

### Requirement: A SELECT without a FROM reads the database's one-row table

A `SELECT` SLayer emits with no `FROM` clause, for a database that requires one, SHALL read a one-row table whose only
column is a name SLayer mints, distinct from every name in the statement, on every render path, so a name it reads
from an enclosing query keeps its binding. Oracle requires one before 23ai, so on Oracle every such `SELECT` SHALL read
`FROM (SELECT 1 AS "__slayer_one" FROM SYS.DUAL)`, qualified so that no CTE or table named `dual` captures it, the
column taking the minting door's numeric suffix when the statement already holds that name, at any depth (the statement, a CTE body, a set operation's branch, a subquery). A `SELECT`
with a `FROM`, and every other database's SQL, SHALL be unchanged.

#### Scenario: A semi-join query's placeholder runs on Oracle 21

- **WHEN** a query with population `orders` whose only metric is on a related dataset, filtered through a semi-join, is
  emitted for Oracle
- **THEN** its `_base` placeholder reads that one-row source on `SYS.DUAL`
- **AND** the statement runs on Oracle 21 XE and returns the expected rows

#### Scenario: Every SELECT without a FROM reads dual on Oracle

- **WHEN** a statement for Oracle holds a `SELECT` with no `FROM` as the statement, a CTE body, a set operation's branch
  and a scalar subquery
- **THEN** each reads that one-row source on `SYS.DUAL`, and a `SELECT` with a `FROM` is unchanged

#### Scenario: A CTE named dual does not capture the one-row source on Oracle

- **WHEN** a statement for Oracle holds a CTE named `dual` and a `SELECT` with no `FROM`
- **THEN** that `SELECT` reads its one-row source on `SYS.DUAL`

#### Scenario: An outer column keeps its binding on Oracle

- **WHEN** a from-less scalar subquery reads an unqualified `dummy`, or a quoted `"1"`, from its enclosing query,
  emitted for Oracle
- **THEN** it returns the enclosing query's value, on Oracle 23 and 21 XE

#### Scenario: The one-row column avoids the statement's names

- **WHEN** the statement already holds `__slayer_one`
- **THEN** the column reads `__slayer_one_1`

#### Scenario: Other dialects keep a SELECT without a FROM

- **WHEN** the same statements are rendered for every other dialect SLayer targets
- **THEN** the emitted SQL is byte-identical to what it is without this requirement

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

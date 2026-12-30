# database/execution Specification

## Purpose
Governs how rendered SQL reaches the database: the client hands every statement
to the driver verbatim, so no character sequence in model or query SQL is
reinterpreted on the way to the database.

## Requirements

### Requirement: Rendered SQL executes verbatim
The client SHALL pass every rendered statement to the database driver unchanged
and with no parameter set: a `:word` sequence SHALL never be read as a bind
parameter, and a `%` SHALL never be read as a format directive. This SHALL hold
on every execution path — asynchronous and synchronous query execution and the
column-type probe — and SHALL NOT be relaxed to carry a statement timeout: a
timeout travels beside the statement, never inside it.

#### Scenario: Regex group inside a string literal
- **WHEN** a query's rendered SQL contains the string literal
  `'(?i)(?:too complicated|too complex)'`
- **THEN** the query executes on both the asynchronous and the synchronous
  path and returns rows carrying that literal unchanged

#### Scenario: Percent sign in a literal
- **WHEN** rendered SQL contains a `%` inside a literal — a `LIKE '%x%'`
  pattern or a `'%Y-%m'` format string — on a driver whose placeholders use `%`
- **THEN** the database receives a single `%` and the query returns the rows
  the pattern selects

#### Scenario: Type probe on the same SQL
- **WHEN** the column-type probe runs over SQL containing the literal `'(?:x)'`
- **THEN** it infers the column types without a bind-parameter error

#### Scenario: Ad-hoc regex column end to end
- **WHEN** a query extends its model with a column whose SQL contains
  `(?i)(?:too complicated|too complex)` and runs through the query engine
- **THEN** the query succeeds and the column's values reflect that expression

#### Scenario: ClickHouse statement reaches the server byte-identical
- **WHEN** a query with a statement timeout runs on a ClickHouse datasource and
  its SQL uses ClickHouse-specific spellings (`toStartOfMonth(d)`, `x::Int32`,
  a trailing `-- comment`)
- **THEN** the statement text the server logs is byte-identical to the SQL the
  client was given

### Requirement: One execution door
The client SHALL execute every statement — rendered queries and its own session
statements (timeouts, read-only transactions) alike — through one verbatim
driver-level path; no statement SHALL pass through a text-compilation layer
that parses placeholders.

#### Scenario: Module guard
- **WHEN** the client module's source is inspected
- **THEN** it constructs no text clause and issues no driver-level execute
  outside the single verbatim helper pair

### Requirement: Engines have one disposing owner
Every database engine SHALL be disposed by exactly one owner. The shared engine factory SHALL
dispose every engine it evicts or drops — resetting its cache SHALL always dispose the engines it
held. A query engine SHALL dispose the private in-memory engines of its clients when it is closed;
closing SHALL be idempotent and SHALL leave the query engine usable. The per-call teardown of
loop-bound asynchronous engines SHALL NOT dispose synchronous engines. A query engine that becomes
unreachable without being closed SHALL still have its private in-memory engines disposed when it
is collected.

Disposing a synchronous engine SHALL close every connection that engine opened: an idle
connection at once, a connection in use when it is returned, and a connection the engine opens
after its disposal when that connection is returned. A connection in use SHALL keep working
until it is returned; disposal SHALL neither wait for it nor interrupt it. An engine used after
its disposal SHALL still execute statements.
A client holding a factory engine that has since been disposed SHALL use the factory's current
engine for its next statement.

#### Scenario: Cache reset disposes every held engine
- **WHEN** the engine factory cache is reset while it holds engines
- **THEN** each held engine is disposed exactly once and the cache is empty

#### Scenario: Closing a query engine disposes only its private engines
- **WHEN** a query engine that executed against an in-memory SQLite datasource and a file-backed
  datasource is closed
- **THEN** the in-memory client's private engine is disposed, the factory-owned file engine is
  not, and a second close is a no-op

#### Scenario: A closed query engine is reusable
- **WHEN** a closed query engine executes a query again
- **THEN** the query succeeds, and an in-memory SQLite datasource starts from an empty database

#### Scenario: Per-call async teardown spares synchronous engines
- **WHEN** a query engine's per-call teardown runs after a synchronous execution
- **THEN** the client's synchronous engine is the same object afterwards and its data is intact

#### Scenario: An unreferenced query engine leaks nothing
- **WHEN** a query engine holding a private in-memory engine becomes unreachable without `close()`
  and the garbage collector runs on CPython 3.13 or newer
- **THEN** no `unclosed database` ResourceWarning is emitted

#### Scenario: A connection in use across a cache reset is closed when returned
- **WHEN** a connection of a factory engine is in use, the factory cache is reset, the connection
  then executes a statement and is returned
- **THEN** the statement succeeds and the database connection is closed once it is returned

#### Scenario: A connection in use across an invalidation is closed when returned
- **WHEN** a connection of a factory engine is in use, that datasource's engine is invalidated,
  and the connection is then returned
- **THEN** the database connection is closed once it is returned

#### Scenario: A connection in use across an eviction is closed when returned
- **WHEN** a connection of a factory engine is in use, the engine is evicted because the cache
  is over its limit, and the connection is then returned
- **THEN** the database connection is closed once it is returned

#### Scenario: A private in-memory engine's connection in use across close is closed when returned
- **WHEN** a connection of a client's private in-memory engine is in use, the client is closed,
  and the connection is then returned
- **THEN** the database connection is closed once it is returned

#### Scenario: A blocking call abandoned by cancellation leaves no open connection
- **WHEN** a blocking statement is cancelled while its worker still holds a connection, the
  datasource's engine is invalidated before the worker finishes, and the worker then finishes
- **THEN** no connection of that engine is open

#### Scenario: An engine used after its disposal leaves no open connection
- **WHEN** an engine obtained from the factory executes a statement after the factory cache was
  reset
- **THEN** the statement succeeds and no connection of that engine is open afterwards

#### Scenario: A client re-resolves a retired factory engine
- **WHEN** a client that obtained its engine from the factory executes two statements after the
  factory cache was reset
- **THEN** both succeed on the factory's current engine, and the second reuses the first's
  connection

#### Scenario: A server session is closed on a late return
- **WHEN** a connection of a synchronous Postgres engine is in use, the engine is disposed, and
  the connection is then returned
- **THEN** the server has no session left from that engine

### Requirement: In-memory SQLite is one database per owner and per datasource
Within one owner — a query engine's client, or the shared engine factory — statements over an
in-memory SQLite datasource SHALL see one database regardless of the thread that executes them,
and closing that database from any thread SHALL succeed. In the shared engine factory, two
in-memory SQLite datasources with different names SHALL never share a database.

#### Scenario: Cross-thread coherence through the factory
- **WHEN** a table is created and populated through the factory's engine for an in-memory
  datasource on one thread and a statement over that datasource then runs on a worker thread
- **THEN** the worker-thread statement sees the table and its rows

#### Scenario: Per-datasource isolation in the factory
- **WHEN** two in-memory SQLite datasources with different names are used through the factory in
  one process
- **THEN** a table created through one is not visible through the other

#### Scenario: Reset closes an in-memory engine used from several threads
- **WHEN** an in-memory factory engine was used from more than one thread and the cache is reset
- **THEN** no connection-close error is logged and no `unclosed database` warning is emitted

### Requirement: Statement timeout is applied per dialect
Every query execution and column-type probe SHALL run under the caller's
statement timeout, applied the way the datasource's database accepts it and on
the synchronous and asynchronous paths alike. A timeout set by a statement SHALL
be set once per connection and re-set only when the value a call needs differs
from the value in force on that connection, except on a datasource marked
`transaction_pooler`, where it is set in each statement's transaction. Datasources whose type is absent
or unrecognised SHALL be treated like Postgres. A database with no timeout
mechanism SHALL run the statement with no timeout and no warning. Where a
timeout cannot be applied and the database is not best-effort, the statement
SHALL fail with the database's error rather than run unbounded.

A `motherduck` datasource's server accepts a timeout statement and does not
enforce it, and an `oracle` datasource's server has no statement timeout a
session can set. On both the client SHALL send no timeout statement and SHALL itself
cancel the statement at the server when the timeout elapses. The call SHALL then
fail with a SLayer client error that names the datasource and the timeout, SHALL
NOT be retried, and SHALL leave its connection usable for the next statement. A
cancel the server does not acknowledge within the datasource's connect limit
SHALL fail the call with the same error and discard the connection; an Oracle
server before 21c acknowledges no cancel, so there every timed-out statement
discards its connection. A statement
that ends before its timeout SHALL NOT be cancelled, and no later statement on
that connection SHALL be cancelled on its account. A statement whose caller
stopped waiting SHALL still be cancelled when its timeout elapses.

#### Scenario: MySQL
- **WHEN** a query runs with a 120-second timeout on a `mysql` datasource
- **THEN** the session's `max_execution_time` is 120000 milliseconds before
  the query runs

#### Scenario: MariaDB
- **WHEN** a query runs with a 120-second timeout on a `mariadb` datasource
- **THEN** the session's `max_statement_time` is 120 seconds before the query
  runs, and no `max_execution_time` statement is sent

#### Scenario: Postgres and untyped datasources
- **WHEN** a query runs with a 120-second timeout on a `postgres` datasource,
  a datasource with no type, or one with an unrecognised type
- **THEN** the session's `statement_timeout` is 120000 milliseconds before the
  query runs

#### Scenario: Snowflake
- **WHEN** a query runs with a 120-second timeout on a `snowflake` datasource
- **THEN** the session's `STATEMENT_TIMEOUT_IN_SECONDS` is 120 before the
  query runs

#### Scenario: Redshift
- **WHEN** a query runs with a 120-second timeout on a `redshift` datasource, through each supported driver
- **THEN** the session's `statement_timeout` is 120000 milliseconds before the query runs

#### Scenario: Redshift timeout is enforced
- **WHEN** a query that runs longer than 2 seconds runs with a 1-second timeout on a `redshift` datasource
- **THEN** the query fails with Redshift's statement-cancelled error, and the next query on that connection
  returns its rows

#### Scenario: A rejected Redshift timeout fails the query
- **WHEN** a `redshift` datasource rejects the timeout statement
- **THEN** the query is not run, the database's error is raised, and no `statement_timeout_skipped` warning is
  given

#### Scenario: The timeout is set once per connection
- **WHEN** three queries with a 120-second timeout run one after another on
  one pooled `postgres`, `mysql`, `snowflake` or `redshift` connection
- **THEN** the timeout statement is sent before the first query only

#### Scenario: A changed timeout is re-set once
- **WHEN** a 60-second column-type probe runs between two 120-second queries
  on one pooled connection
- **THEN** one timeout statement precedes the probe and one precedes the second
  query, and each runs under its own timeout

#### Scenario: A replaced connection sets its timeout afresh
- **WHEN** a pooled connection whose timeout was set is invalidated and a new
  connection serves the next query
- **THEN** the timeout statement is sent on the new connection before that
  query

#### Scenario: ClickHouse timeout is enforced
- **WHEN** `SELECT sleep(3)` runs with a 1-second timeout on a ClickHouse
  datasource whose user may change settings
- **THEN** the query fails with ClickHouse's `TIMEOUT_EXCEEDED` error

#### Scenario: ClickHouse SQL's own setting wins
- **WHEN** a query whose SQL ends in `SETTINGS max_execution_time = 5` runs
  with a 1-second timeout on ClickHouse and sleeps for 2 seconds
- **THEN** the query succeeds

#### Scenario: ClickHouse setting does not outlive its call
- **WHEN** a timed query has run on a pooled ClickHouse connection and a later
  statement runs on the same connection outside the client's timed paths
- **THEN** that statement's `max_execution_time` is the connection's prior
  value, including when the timed query raised

#### Scenario: Trino
- **WHEN** a query runs with a 120-second timeout on a `trino` datasource
- **THEN** the query runs with the session property `query_max_run_time` set to
  120 seconds, and no `SET SESSION` statement is sent

#### Scenario: Trino timeout is enforced
- **WHEN** a query that runs longer than 2 seconds runs with a 1-second timeout
  on a `trino` datasource
- **THEN** the query fails with Trino's `EXCEEDED_TIME_LIMIT` error

#### Scenario: Trino setting does not outlive its call
- **WHEN** a timed query has run on a pooled Trino connection and a later
  statement runs on the same connection outside the client's timed paths
- **THEN** that statement's `query_max_run_time` is the connection's prior
  value — unset if it had none, the configured value if the datasource set one —
  including when the timed query raised

#### Scenario: Type probe is timed on every dialect
- **WHEN** the column-type probe runs on a datasource whose database has a
  timeout mechanism
- **THEN** a 60-second timeout is in force for the probe, and on databases
  that guard the probe with a read-only transaction the guard is still in
  force

#### Scenario: Untyped datasource probe keeps the read-only guard
- **WHEN** the column-type probe runs on a datasource with no type
- **THEN** it runs inside a read-only transaction, as on Postgres

#### Scenario: A failed probe leaves no transaction open
- **WHEN** the column-type probe's SQL fails on a Postgres datasource
- **THEN** its read-only transaction is rolled back, and the next query on that
  connection runs outside any transaction under its own timeout

#### Scenario: Database without a timeout mechanism
- **WHEN** a query runs on a DuckDB datasource
- **THEN** no timeout statement is sent and the response carries no timeout
  warning

#### Scenario: Rejected timeout on a fail-closed database
- **WHEN** a MySQL datasource rejects the timeout statement
- **THEN** the query is not run and the database's error is raised

#### Scenario: A rejected best-effort timeout is not re-sent
- **WHEN** a Postgres-typed datasource rejects the timeout statement and two
  more queries then run on the same connection
- **THEN** the rejected statement is not sent again on that connection, and
  each query's response carries the `statement_timeout_skipped` warning with
  reason `timeout_rejected`

#### Scenario: MotherDuck sends no timeout statement
- **WHEN** a query runs with a 120-second timeout on a `motherduck` datasource
- **THEN** the server receives no timeout statement and the response carries no timeout warning

#### Scenario: MotherDuck timeout is enforced by the client
- **WHEN** a statement that runs longer than 1 second runs with a 1-second timeout on a `motherduck`
  datasource
- **THEN** the statement is cancelled at the server after about 1 second, the call fails with a SLayer
  client error naming the datasource and the 1-second timeout, and the next query on that datasource
  returns its rows

#### Scenario: A timed-out MotherDuck statement is not retried
- **WHEN** a statement on a `motherduck` datasource is cancelled by its timeout
- **THEN** the statement was sent once

#### Scenario: A finished statement's timer cancels nothing
- **WHEN** a statement with a 1-second timeout returns at once and a second statement, with a longer
  timeout, runs on the same pooled connection for more than 1 second
- **THEN** the second statement is not cancelled

#### Scenario: An unacknowledged cancel discards the connection
- **WHEN** a `motherduck` statement's timeout elapses and the server does not acknowledge the cancel
  within the connect limit
- **THEN** the call fails with the timeout error and that connection serves no further statement

#### Scenario: An abandoned MotherDuck statement still times out
- **WHEN** the task awaiting a `motherduck` statement is cancelled while the statement runs
- **THEN** the task raises the cancellation at once, and the statement is cancelled at the server when
  its timeout elapses

#### Scenario: The MotherDuck type probe is timed and guarded
- **WHEN** the column-type probe runs on a `motherduck` datasource
- **THEN** it runs inside a read-only transaction under a 60-second client-side timeout

#### Scenario: Oracle timeout is enforced by the client
- **WHEN** a statement that runs longer than 1 second runs with a 1-second timeout on an `oracle`
  datasource on 21c and on 23ai, through the synchronous and the asynchronous path
- **THEN** the server receives no timeout statement, the statement is cancelled at the server after
  about 1 second, the call fails with a SLayer client error naming the datasource and the 1-second
  timeout, and the next query on that connection returns its rows

#### Scenario: Oracle 18c discards a timed-out connection
- **WHEN** the same statement runs with a 1-second timeout on an `oracle` datasource on 18c
- **THEN** the call fails with the same error within the connect limit of its timeout, that connection
  serves no further statement, and the next query on that datasource returns its rows

### Requirement: A skipped timeout is reported
Whenever a query runs without the statement timeout its caller asked for, the
client SHALL report it as a structured `statement_timeout_skipped` warning naming
the datasource, the timeout, and the reason, surfaced as a Python warning and —
for a query answered through the query engine — on the response's `warnings`.

#### Scenario: ClickHouse readonly user
- **WHEN** queries run on a ClickHouse datasource whose user has `readonly = 1`
- **THEN** each query succeeds without SLayer's timeout, the user's read-only
  level is checked once for the engine, and each response carries a
  `statement_timeout_skipped` warning with reason `readonly_user` whose message
  names the `readonly = 2` remedy

#### Scenario: ClickHouse readonly level 2
- **WHEN** a query runs on a ClickHouse datasource whose user has `readonly = 2`
- **THEN** the timeout is applied and no timeout warning is reported

#### Scenario: Postgres rejects the timeout
- **WHEN** a Postgres-typed datasource rejects the timeout statement
- **THEN** the failed statement does not abort the query, the query returns
  its rows, and the response carries a `statement_timeout_skipped` warning with
  reason `timeout_rejected`

#### Scenario: Probe without a timeout
- **WHEN** the column-type probe runs without its timeout for either reason
- **THEN** the probe still infers the column types and a Python warning with
  the same payload is emitted

### Requirement: Structured-config connection URLs are stable
A datasource configured by fields rather than a `connection_string` SHALL produce a connection URL
whose scheme names the type's default driver where the type declares one; a datasource type that no
registered dialect declares SHALL keep `<type>://` as its URL scheme.

#### Scenario: Known types keep their scheme
- **WHEN** structured postgres, mysql, mariadb, clickhouse and sqlserver datasources build their URLs
- **THEN** the schemes are `postgresql+psycopg`, `mysql+pymysql`, `mysql+pymysql`,
  `clickhouse+http` and `mssql+pyodbc`

#### Scenario: Unknown type keeps its own scheme
- **WHEN** a structured datasource of an unregistered type `foo` builds its URL
- **THEN** the URL scheme is `foo`, not the Postgres fallback dialect's scheme

### Requirement: Trino authenticates over HTTPS
A `trino` datasource whose connection URL carries credentials the Trino driver authenticates
with — a password, an `access_token`, a `cert` together with a `key`, or `externalAuthentication`
— SHALL connect over HTTPS on any port. An `http_scheme` query parameter of `https` or `http` SHALL
take precedence over that rule and SHALL NOT reach the driver as a URL parameter; any other value
SHALL fail when the engine is built, with an error naming the value. A URL with neither credentials
nor `http_scheme` SHALL keep the driver's default scheme. Every other URL component and query
parameter SHALL reach the driver unchanged.

#### Scenario: Password on a non-443 port
- **WHEN** a `trino` datasource with a username and password on port 8443 is used
- **THEN** the connection uses HTTPS

#### Scenario: Each credential kind selects HTTPS
- **WHEN** a `trino` connection string carries an `access_token`, both `cert` and `key`, or
  `externalAuthentication`
- **THEN** the connection uses HTTPS

#### Scenario: Incomplete certificate pair is not a credential
- **WHEN** a `trino` connection string carries `cert` but no `key`, and no other credential
- **THEN** the driver's default scheme is used

#### Scenario: Explicit scheme wins
- **WHEN** a `trino` connection string with a password carries `http_scheme=http` and
  `allow_insecure_auth=true`
- **THEN** the connection uses HTTP, `allow_insecure_auth` reaches the driver, and `http_scheme`
  does not reach it as a URL parameter

#### Scenario: Explicit HTTPS without credentials
- **WHEN** a `trino` connection string without credentials carries `http_scheme=https`
- **THEN** the connection uses HTTPS

#### Scenario: Unknown scheme fails
- **WHEN** a `trino` connection string carries `http_scheme=ftp`
- **THEN** building the engine fails with an error naming `ftp`

#### Scenario: No credentials keeps the driver default
- **WHEN** a `trino` datasource without credentials or `http_scheme` is used on port 8080
- **THEN** the connection uses the driver's default scheme, HTTP

#### Scenario: Reserved characters survive
- **WHEN** a `trino` datasource's password contains `@`, `/` and `+`
- **THEN** the driver receives the password unchanged

### Requirement: Every live database access goes through an engine-owned client

Every read of or statement against a user datasource — query and explain statements, column-type probes, cache refresh scans, join-cardinality profiling, server-profile probes, schema-drift listing and reflection, row-level-security column checks, ingestion, legacy type refinement, the MCP datasource tools and the dbt/OSI importers' table introspection — SHALL go through a client obtained from a query engine. The free ingestion, drift-validation and importer functions SHALL read through the client their caller passes, and every SLayer surface SHALL pass them one obtained from a query engine. A query engine SHALL build its clients only through its client factory when one is given, else as the default client, and SHALL reuse one client per datasource name and connection identity. No call order SHALL let a client from any other source serve a later access. Without a client factory, observable behaviour SHALL be unchanged.

#### Scenario: Query statements reach the factory client
- **WHEN** an engine built with a client factory executes a query and an explain query
- **THEN** the query's statement reaches the factory client's statement execution and the explain's statements reach its explain operation, each verbatim, and no direct database connection is opened

#### Scenario: Engine-internal statements reach the factory client
- **WHEN** that engine runs a column-type probe, a cache refresh scan, join-cardinality profiling, and a query on a ClickHouse datasource that needs the server profile
- **THEN** every statement and the profile request reach the factory's client

#### Scenario: A gateway with no direct access serves every feature
- **WHEN** every direct connection path is made to fail, and an engine whose factory returns a gateway client answering statements and metadata from a fixture runs: ingestion of a datasource, model validation, a query under a column-scoped session policy, the load of a model stored below version 8, the MCP create-datasource and describe-datasource tools, and dbt and OSI imports that introspect tables
- **THEN** each succeeds with the results the default client gives over the same fixture

#### Scenario: Validation before the first query cannot bypass the factory
- **WHEN** an engine with a client factory validates the models of a datasource that has a SQL-backed model, and then executes a query on that datasource
- **THEN** the query runs on the factory's client

#### Scenario: One client per datasource and connection identity
- **WHEN** an engine with a client factory runs several queries on one datasource, and one query on each of two datasources with different names that share one connection URL
- **THEN** the factory is called once for the first datasource and once for each of the other two

#### Scenario: A factory need not extend the default client
- **WHEN** the factory returns an object that implements the client contract without extending the default client
- **THEN** queries and metadata reads run through it

#### Scenario: Only the default client touches the database driver
- **WHEN** the package source is inspected
- **THEN** database engines, inspectors and driver connections for user datasources are created or used only inside the default client and the connection and dialect code it owns; SLayer's own storage databases, facade-local catalogs and demo data generation are exempt

### Requirement: The query engine owns the clients it builds

A query engine SHALL be the only party that closes the clients it built; code that borrows a client SHALL NOT close it. Closing a query engine, synchronously or asynchronously, SHALL close every client it built, including factory clients, and SHALL release the connections those clients own (a synchronous close those on the bridge loop, an asynchronous close those on its own loop); pooled connections of the shared engine cache stay open for other clients. The clients SHALL remain usable afterwards. Every synchronous entry point SHALL run its whole workflow in one bridged event loop and, at its end, SHALL release the idle connections that hold a local database file, also when the workflow raises or is cancelled; connections to networked databases SHALL stay open for later calls.

#### Scenario: Join profiling leaves the shared client open
- **WHEN** join-cardinality profiling runs and a query on the same datasource follows on the same engine
- **THEN** profiling never closes the client, and the query reuses it

#### Scenario: Closing the engine reaches factory clients
- **WHEN** an engine whose factory built two clients is closed asynchronously, then synchronously, and then executes a query
- **THEN** both clients were closed each time, and the query succeeds on a usable client

#### Scenario: A multi-step CLI command uses one event loop
- **WHEN** `slayer validate-datasets --cardinality` runs on a Postgres datasource reached through an asynchronous driver
- **THEN** drift validation and join profiling both complete, and no join is reported as failed to scan

#### Scenario: Synchronous calls repeat safely
- **WHEN** a synchronous client method is called three times in a row, once from inside a running event loop, and once with a workflow that raises
- **THEN** each call returns or raises its own result, and after each the idle connections holding a local database file are released

#### Scenario: Closing an engine releases its synchronous connections
- **WHEN** a query engine that served synchronous calls on a Postgres datasource whose driver is
  psycopg (the default) is closed
- **THEN** no connection it opened remains open on the server

### Requirement: Live database access never blocks the event loop

Live database access reached from asynchronous code SHALL run without blocking the event loop.

#### Scenario: Legacy refinement keeps the loop responsive
- **WHEN** a model stored below version 8 is loaded on a non-SQLite datasource whose client answers metadata slowly, and separately on a SQLite datasource whose integer-affinity probe is slow
- **THEN** a concurrent task keeps advancing while each load runs

#### Scenario: MCP datasource tools keep the loop responsive
- **WHEN** the MCP create-datasource, describe-datasource and empty-result ingest tools run against a slow client
- **THEN** a concurrent task keeps advancing while each runs

### Requirement: Entry points accept the client factory

`SlayerQueryEngine`, `SlayerClient` in local mode, the REST and MCP server builders, and the Postgres-facade and Flight engine builders SHALL accept a client factory and SHALL pass it to every query engine they build. `SlayerClient` in remote mode SHALL reject a client factory with a `ValueError`. CLI commands SHALL use the default client.

#### Scenario: The local Python client passes the factory through
- **WHEN** `SlayerClient` is built with storage and a client factory and runs a query
- **THEN** the query runs on the factory's client

#### Scenario: Remote mode rejects a factory
- **WHEN** `SlayerClient` is built with a URL and a client factory
- **THEN** construction raises a `ValueError`

#### Scenario: Server builders pass the factory to every engine
- **WHEN** the REST, MCP, Postgres-facade and Flight builders are given a client factory and serve a query and a datasource-describing request
- **THEN** every engine they build uses the factory's clients

### Requirement: A client connects through one driver
A datasource's default SQL client SHALL connect through exactly one database driver: the driver of
the engine its caller supplied, else the driver its connection URL names, else — for a URL that
names none — the type's default driver. The client SHALL NOT rewrite a connection URL to another
driver; the URL's query parameters SHALL reach that driver unchanged.

When the driver can run asynchronously, the client SHALL run statements asynchronously on it and
SHALL serve every metadata read — connectivity checks, reflection, object listings, keys, comments,
the server profile and column-type probes — over the same driver, without building any other
engine. When the driver cannot run asynchronously, the client SHALL run statements and metadata
reads on that driver synchronously without blocking the event loop. On an event loop the driver's
asynchronous mode cannot run on (psycopg on Windows' default proactor event loop), the client SHALL
use the same driver synchronously, from the same URL, without blocking the event loop.

#### Scenario: Each named Postgres driver serves every operation
- **WHEN** a postgres datasource's URL is `postgresql+psycopg2://u@h/d?sslmode=disable`,
  `postgresql+asyncpg://u@h/d?ssl=disable`, `postgresql+psycopg://u@h/d?sslmode=disable` or
  `postgresql+pg8000://u@h/d`, and its client pings, reflects and lists a table, probes a
  statement's column types and executes a statement
- **THEN** each operation succeeds, and every connection the client opens uses the named driver with
  the URL's query parameters unchanged

#### Scenario: A URL naming no driver connects with psycopg
- **WHEN** a postgres datasource's URL is `postgresql://u@h/d?sslmode=disable&connect_timeout=5` and
  its client runs the same operations
- **THEN** each succeeds over psycopg, asynchronously, with `sslmode=disable` and `connect_timeout=5`
  reaching the driver unchanged

#### Scenario: A sync-only driver builds no asynchronous engine
- **WHEN** a client whose URL names `psycopg2`, `pg8000`, `pymysql` or `mysqldb`, or a mysql
  datasource whose URL names no driver, runs statements and metadata reads from asynchronous code
- **THEN** every one runs on that driver synchronously without blocking the event loop, and no
  asynchronous engine is built

#### Scenario: An async-capable driver builds no second engine
- **WHEN** a client whose URL names `psycopg`, `asyncpg` or `aiomysql` runs every statement and
  metadata operation
- **THEN** no synchronous engine is built for that datasource

#### Scenario: A named asynchronous MySQL driver serves metadata
- **WHEN** a mysql datasource's URL is `mysql+aiomysql://…` and its client pings, reflects a table,
  probes a statement's column types and executes a statement
- **THEN** each succeeds over aiomysql

#### Scenario: A loop the driver refuses runs it synchronously
- **WHEN** a client whose driver is psycopg is used from an event loop psycopg's asynchronous mode
  refuses
- **THEN** statements and metadata reads run on psycopg synchronously from the same URL, and the
  event loop is not blocked

#### Scenario: A caller's engine is the only driver
- **WHEN** a client wraps an engine its caller supplied and runs statements and metadata reads
- **THEN** every one runs on that engine, and no other engine is built

#### Scenario: An async SQLite driver is refused
- **WHEN** a SQLite datasource's URL names `aiosqlite`
- **THEN** connecting raises an error naming the built-in `sqlite://` driver, and no engine is built

### Requirement: Async engines are held per event loop
A client's asynchronous engine SHALL belong to the event loop that built it: a client used from
several event loops SHALL hold one engine per loop and SHALL never use an engine or its connections
from another loop. Releasing a client's loop-bound resources SHALL release only the running loop's
engine. An engine whose event loop has closed SHALL be dropped without connection I/O from another
loop. One client SHALL serve several event loops on several threads at once.

#### Scenario: A synchronous bridge after asynchronous use
- **WHEN** asynchronous code on a running event loop executes a statement through an engine-owned
  client of a Postgres datasource, and the query engine's synchronous entry point then runs a
  statement on the same datasource from inside that loop
- **THEN** both return the same rows, no warning about an unclosed connection or transport is
  emitted, and the client keeps serving statements on the caller's loop afterwards

#### Scenario: Releasing one loop keeps the other
- **WHEN** a client has served statements on two event loops and its loop-bound resources are
  released on one of them
- **THEN** the other loop's statements keep succeeding on that loop's engine

#### Scenario: A closed loop's engine is dropped
- **WHEN** a client served statements on an event loop that has since closed, and is then used on a
  new event loop
- **THEN** the statement succeeds, and none of the closed loop's connections is used from the new loop

#### Scenario: Two loops on two threads at once
- **WHEN** one client serves statements from two event loops running on two threads at the same time
- **THEN** every statement succeeds

#### Scenario: MySQL follows the same rule
- **WHEN** the synchronous-bridge scenario runs on a mysql datasource whose URL names `aiomysql`
- **THEN** it has the same outcome

### Requirement: A connection URL that names no driver uses the type's default driver
For a datasource type that declares a default driver (postgres/postgresql: psycopg; mysql/mariadb:
pymysql; clickhouse: http; sqlserver/mssql/tsql: pyodbc; oracle: oracledb; athena: rest; redshift:
redshift_connector), a connection URL — the datasource's
`connection_string`, or the URL built from its structured fields — whose backend is one the type
serves (postgres/postgresql: `postgresql`; mysql/mariadb: `mysql` and `mariadb`; clickhouse:
`clickhouse`; sqlserver/mssql/tsql: `mssql`; oracle: `oracle`; athena: `awsathena`; redshift: `redshift`) and
which names no driver SHALL connect with the type's
default driver on the URL's own backend, whatever the installed SQLAlchemy's own default driver for
that backend is. Credentials, host, port, database and query parameters SHALL be preserved.

A URL that names a driver, whose backend the type does not serve, or that cannot be parsed as a
URL, and every URL of a type without a declared default driver, SHALL be used exactly as given. A
stored `connection_string` SHALL NOT be rewritten.

#### Scenario: Bare Postgres URL uses psycopg
- **WHEN** a postgres datasource's `connection_string` is
  `postgresql://u:p%40ss@h:5432/d?sslmode=require`
- **THEN** it connects as `postgresql+psycopg://u:p%40ss@h:5432/d?sslmode=require`

#### Scenario: Bare MySQL and MariaDB URLs use pymysql
- **WHEN** a mysql datasource's `connection_string` is `mysql://u:p%40ss@h/d?charset=utf8mb4`, or a
  mariadb datasource's is `mariadb://u@h/d`
- **THEN** they connect as `mysql+pymysql://u:p%40ss@h/d?charset=utf8mb4` and
  `mariadb+pymysql://u@h/d` respectively

#### Scenario: ClickHouse and SQL Server URLs use their default driver
- **WHEN** a clickhouse datasource's `connection_string` is `clickhouse://u@h/d`, or a sqlserver
  datasource's is `mssql://u@h/d`
- **THEN** they connect as `clickhouse+http://u@h/d` and `mssql+pyodbc://u@h/d` respectively

#### Scenario: A named driver is kept
- **WHEN** a postgres datasource's `connection_string` is `postgresql+psycopg2://u@h/d` or
  `postgresql+asyncpg://u@h/d`, or a mysql datasource's is `mysql+mysqldb://u@h/d`
- **THEN** the connection URL is exactly the `connection_string`

#### Scenario: Types without a default driver are untouched
- **WHEN** a sqlite, duckdb, snowflake, trino or unregistered-type datasource connects,
  including a sqlite `:memory:` datasource
- **THEN** its connection URL is exactly as given or as built today

#### Scenario: A foreign backend is untouched
- **WHEN** a postgres datasource's `connection_string` is `mysql://u@h/d`
- **THEN** the connection URL is exactly the `connection_string`

#### Scenario: Resolution does not depend on SQLAlchemy's defaults
- **WHEN** a datasource of any type that declares a default driver connects with a URL naming no
  driver, or with structured fields
- **THEN** SQLAlchemy resolves that URL to the type's declared default driver

#### Scenario: Stored configuration is not rewritten
- **WHEN** a datasource with `connection_string` `postgresql://u@h/d` is used and then read back
- **THEN** its `connection_string` is still `postgresql://u@h/d`

#### Scenario: Bare Oracle and Athena URLs use their default driver
- **WHEN** an oracle datasource's `connection_string` is `oracle://u:p@h:1521/?service_name=s`, or an
  athena datasource's is
  `awsathena://K:S@athena.us-east-1.amazonaws.com:443/d?s3_staging_dir=s3%3A%2F%2Fb%2F`
- **THEN** they connect as `oracle+oracledb://u:p@h:1521/?service_name=s` and
  `awsathena+rest://K:S@athena.us-east-1.amazonaws.com:443/d?s3_staging_dir=s3%3A%2F%2Fb%2F`
  respectively

#### Scenario: A bare Redshift URL uses redshift_connector
- **WHEN** a redshift datasource's `connection_string` is `redshift://u:p%40ss@h:5439/d`
- **THEN** it connects as `redshift+redshift_connector://u:p%40ss@h:5439/d`

### Requirement: Cancelling a client's blocking database call returns at once

When the default SQL client runs a blocking database call (a statement, a metadata read or a ping)
over a datasource's own connection settings, cancelling the task that awaits it SHALL raise the
cancellation in that task at once, without waiting for the call to finish, and the event loop SHALL
keep running meanwhile. The abandoned call SHALL finish on its own, and its later result or error
SHALL NOT reach the caller or the event loop's exception handler, also when the loop has closed
before the call finishes. Cancelling a statement SHALL start no further retry attempt. An
uncancelled call SHALL return its own result or raise its own error, and SHALL leave no worker
thread running.

#### Scenario: A timeout bounds a blocking metadata read
- **WHEN** a client lists the objects of a SQLite datasource whose file another connection holds
  under an exclusive lock, bounded by `asyncio.wait_for` with a 0.2 s timeout
- **THEN** the caller gets `TimeoutError` long before the database's own busy timeout, and a
  concurrent task keeps advancing while the call is pending

#### Scenario: A timeout bounds a blocking statement
- **WHEN** a client executes a statement on a SQLite datasource whose file another connection holds
  under an exclusive lock, bounded by `asyncio.wait_for` with a 0.2 s timeout
- **THEN** the caller gets `TimeoutError` long before the database's own busy timeout, and a
  concurrent task keeps advancing while the call is pending

#### Scenario: A cancelled call raises the cancellation
- **WHEN** the task awaiting a blocking call is cancelled, either while the call runs or before it
  has started
- **THEN** the task raises `CancelledError` at once, never the call's later result or error, and a
  call cancelled before it started never runs

#### Scenario: The abandoned call's outcome is dropped
- **WHEN** a cancelled call later fails or returns, while its event loop still runs or after the
  loop has closed
- **THEN** nothing is reported to the loop's exception handler, and the call's worker thread ends

#### Scenario: Closing the client right after a cancellation
- **WHEN** a client is closed immediately after one of its blocking calls was cancelled, while that
  call still blocks
- **THEN** closing returns without waiting for the call or raising, and the abandoned call ends on
  its own

#### Scenario: Cancelling a retried statement starts no further attempt
- **WHEN** a statement is cancelled while an attempt runs or while it waits to retry
- **THEN** the caller gets the cancellation and no further attempt starts

#### Scenario: An uncancelled call is unchanged
- **WHEN** a blocking call runs to completion without cancellation, returning a result or raising
  an error
- **THEN** the caller gets that result or that same error, and the call's worker thread has ended
  when the call returns

### Requirement: A warm statement costs one request
On a warm connection — open, initialised, idle for less than 60 seconds, and with the statement
timeout the call needs already in force — the client SHALL send the database exactly one request per
statement it executes: no liveness check, no transaction begin or end, and no session or timeout
statement. This SHALL hold on the asynchronous path, on the synchronous path, and for synchronous
calls bridged onto an asynchronous driver, on every Tier-1 networked database. A datasource opted
into a transaction-mode pooler is the one exception.

#### Scenario: Postgres warm statements
- **WHEN** three statements run in a row on a `postgres` datasource through an asynchronous driver
  in one event loop, through synchronous calls on psycopg, and through synchronous calls on psycopg2
- **THEN** on each path the server logs exactly one statement for each statement after the first

#### Scenario: Every Tier-1 networked database
- **WHEN** three statements run in a row on a `mysql`, `sqlserver`, `clickhouse`, `trino`,
  `bigquery`, `snowflake` or `redshift` datasource, a `redshift` one through each supported driver
- **THEN** the database receives exactly one request for each statement after the first

#### Scenario: Snowflake session overrides are set once per connection
- **WHEN** a Snowflake datasource configures a role, warehouse, database and schema, and several
  statements run on one pooled connection
- **THEN** the `USE` statements are sent once, when the connection opens, and every statement runs
  with the configured role, warehouse, database and schema

### Requirement: Synchronous calls reuse connections
Synchronous entry points SHALL run their workflows on one long-lived event loop per process, so a
connection opened during one synchronous call SHALL serve later synchronous calls on the same
datasource. The end of a synchronous workflow — a query engine's synchronous call, or the default
client's synchronous statement execution on whichever driver path it takes — SHALL release the idle
connections that hold a local database file, and SHALL NOT close an in-memory database. A forked child
process SHALL use its own event loop and connections and SHALL neither use nor close its parent's.
A synchronous call made from code already running on that event loop SHALL complete without
deadlock. Context variables set by the caller SHALL be visible inside the workflow. Interrupting a
synchronous call SHALL cancel its work and SHALL return to the caller once that work's cleanup has
run or a bounded wait has passed; a statement already running on a driver thread finishes there and
then returns its connection to the pool.

#### Scenario: No reconnect across synchronous calls
- **WHEN** a client executes three statements synchronously on a `postgres` datasource whose driver
  is psycopg
- **THEN** the server logs one connection and no repeated session initialisation

#### Scenario: Synchronous workflows keep networked connections
- **WHEN** two synchronous query-engine workflows run one after the other on a networked datasource
- **THEN** the second runs on the connection the first opened

#### Scenario: A local database file is released after a synchronous workflow
- **WHEN** a synchronous workflow over a file-backed DuckDB datasource finishes
- **THEN** another process can open that database file for writing

#### Scenario: The default client's synchronous call releases a local database file
- **WHEN** the default client executes a statement synchronously on a file-backed DuckDB datasource
  and the call returns
- **THEN** the same process can open that database file with a different configuration, and the
  client's next synchronous statement on it succeeds

#### Scenario: An in-memory database survives synchronous workflows
- **WHEN** a synchronous workflow creates a table in an in-memory SQLite datasource and a second
  synchronous workflow on the same engine reads it
- **THEN** the second workflow sees the table and its rows

#### Scenario: A forked child uses its own connections
- **WHEN** a process that has run synchronous calls forks, and both the child and the parent then
  run a synchronous call on the same datasource
- **THEN** both calls succeed, the child's runs on a connection it opened, and the parent's
  connections stay usable

#### Scenario: A synchronous call from inside the bridge loop
- **WHEN** a workflow running on the long-lived event loop calls a synchronous entry point
- **THEN** that call completes and returns its result

#### Scenario: Context variables reach the workflow
- **WHEN** a caller sets a context variable and then makes a synchronous call
- **THEN** the workflow reads the caller's value

#### Scenario: An interrupted synchronous call cleans up
- **WHEN** a synchronous call is interrupted while its statement runs, and another synchronous call
  follows
- **THEN** the interruption reaches the caller, every connection is back in its pool once the
  interrupted statement ends, and the following call succeeds

#### Scenario: Process exit leaves nothing open
- **WHEN** a process that has run synchronous calls on networked and file-backed datasources ends
- **THEN** every connection it opened is closed and no resource warning is emitted

### Requirement: Idle connections are checked before reuse
A pooled connection idle for longer than 60 seconds SHALL be checked for liveness before it serves a
statement, and one that fails the check SHALL be replaced by a new connection before the statement
runs. A connection idle for less than 60 seconds, and a newly opened connection, SHALL NOT be
checked.

#### Scenario: A dead idle connection is replaced
- **WHEN** the server has closed a pooled connection that has been idle for more than 60 seconds,
  and a statement runs
- **THEN** the statement succeeds on a new connection and no error reaches the caller

#### Scenario: A recently used connection is not checked
- **WHEN** a statement runs on a connection idle for less than 60 seconds
- **THEN** no liveness check is sent

#### Scenario: A new connection is not checked
- **WHEN** a statement runs on a connection the pool has just opened, including one that replaced a
  connection which failed its check
- **THEN** no liveness check is sent on it

### Requirement: A transaction-mode pooler is an explicit opt-in
A datasource configuration SHALL accept a `transaction_pooler` flag, false by default. When it is
true on a `postgres` or `postgresql` datasource, every statement SHALL run inside its own transaction
under a transaction-local statement timeout, so no setting SLayer makes outlives the statement.
Saving a datasource that sets the flag with any other type, or with no type, SHALL be refused with
an error naming the type; connecting such a datasource whose resolved driver is not a PostgreSQL
driver SHALL fail with the same error. Stored datasources without the flag SHALL load unchanged.

#### Scenario: A pooler datasource keeps the timeout transaction-local
- **WHEN** a query runs with a 120-second timeout on a `postgres` datasource whose
  `transaction_pooler` is true
- **THEN** a transaction-local `statement_timeout` of 120000 milliseconds is in force for the
  query, and after it the session's `statement_timeout` is unchanged

#### Scenario: The flag is refused on other types
- **WHEN** a `mysql` datasource, and a datasource with no type, are saved with `transaction_pooler`
  true
- **THEN** each save is refused with an error naming the type, and nothing is stored

#### Scenario: Stored datasources load without the flag
- **WHEN** a datasource stored before this change is loaded
- **THEN** its `transaction_pooler` is false and it is not rewritten

### Requirement: A database connection serves one thread at a time
Every database connection SLayer opens SHALL be used by one thread at a time. Concurrent calls over an
in-memory SQLite datasource SHALL wait for its one connection rather than share it, and SHALL still see
one database; a nested request for that connection from the thread already holding it SHALL fail at
once with an error naming the nesting rather than wait. Every engine SLayer builds, for every
datasource type and for its async engines, SHALL hand each connection to one caller at a time.

#### Scenario: Concurrent calls over an in-memory SQLite datasource
- **WHEN** many statements over one in-memory SQLite datasource are awaited concurrently, each slow
  enough that they would overlap
- **THEN** no two threads use its connection at once, and each statement returns its own rows

#### Scenario: Concurrent calls over a file-backed SQLite datasource
- **WHEN** many statements over one file-backed SQLite datasource are awaited concurrently, each slow
  enough that they would overlap
- **THEN** no connection is used by two threads at once, and each statement returns its own rows

#### Scenario: A nested in-memory checkout fails at once
- **WHEN** a thread holding the in-memory SQLite datasource's connection asks its engine for a
  connection again
- **THEN** the request fails at once with an error naming the nested use

#### Scenario: Every engine hands a connection to one caller at a time
- **WHEN** SLayer builds the synchronous engine, and the async engine where the type has one, for each
  Tier 1 database it supports
- **THEN** each engine's pool hands each connection to one caller at a time

### Requirement: A missing driver raises a typed error with an install hint
When connecting to a datasource needs a Python driver module or SQLAlchemy dialect plugin that is
not installed — whether the client runs it synchronously or asynchronously, or it is a dialect's own
lazily imported driver — SLayer SHALL raise a missing-driver error that is both a SLayer error and
an import error. Its message SHALL name the datasource, its type, and the missing module (or, for a
missing dialect plugin, the URL scheme whose plugin could not be loaded), and SHALL carry an install
hint:
- when the connection URL selects the type's default driver and the type has a SLayer extra, the hint
  SHALL be `pip install 'motley-slayer[<extra>]'` with that type's extra (postgres/postgresql, mysql,
  mariadb, clickhouse, sqlserver/mssql/tsql, snowflake, bigquery, trino, databricks, oracle,
  athena, presto, spark, redshift);
- when the URL selects SLayer's default driver for a type without an extra, the hint SHALL tell the
  user to install the named module or plugin and point to the datasource documentation;
- when the URL names any other driver — including psycopg2, asyncpg and aiomysql, which no SLayer
  extra installs — the hint SHALL tell the user to install the driver named in their
  `connection_string`, and SHALL NOT recommend a SLayer extra.

A SLayer extra SHALL install only its type's default driver and what that driver needs to sign in. A missing driver SHALL NOT be replaced
by another driver. An import failure that is not attributable to the datasource's driver or dialect
plugin SHALL propagate unchanged.

#### Scenario: Missing default Postgres driver names the extra
- **WHEN** a postgres datasource with a structured config is used and `psycopg` is not importable
- **THEN** a missing-driver error is raised naming the datasource, type `postgres`, module
  `psycopg`, and `pip install 'motley-slayer[postgres]'`

#### Scenario: Every extra-backed type names its own extra
- **WHEN** the default driver or dialect plugin of each of mysql, mariadb, clickhouse, sqlserver,
  snowflake, bigquery, trino, databricks, oracle, athena, presto, spark and redshift is not importable
  and an engine is built for that type
- **THEN** each raises a missing-driver error carrying that type's `motley-slayer[<extra>]` hint

#### Scenario: Missing dialect plugin names the scheme
- **WHEN** a clickhouse datasource is used and the ClickHouse SQLAlchemy plugin is not installed
- **THEN** the missing-driver error names the `clickhouse+http` scheme and
  `pip install 'motley-slayer[clickhouse]'`

#### Scenario: A missing non-default driver is not attributed to the extra
- **WHEN** a postgres datasource whose URL names `asyncpg` or `psycopg2`, or a mysql datasource whose
  URL names `aiomysql`, executes a statement and that driver is not importable
- **THEN** a missing-driver error naming the driver tells the user to install the driver named in
  their `connection_string`, does not mention a `motley-slayer[...]` extra, and the statement is not
  run through any other driver

#### Scenario: Custom driver is not misattributed to the extra
- **WHEN** a postgres datasource's `connection_string` is `postgresql+pg8000://…` and `pg8000` is
  not importable
- **THEN** the missing-driver error names `pg8000`, tells the user to install the driver named in
  their `connection_string`, and does not mention `motley-slayer[postgres]`

#### Scenario: Extras install only the default driver
- **WHEN** the `postgres`, `mysql` and `all` extras are read from the package metadata
- **THEN** `postgres` installs psycopg and `mysql` installs pymysql, and no extra installs psycopg2,
  asyncpg or aiomysql

#### Scenario: Tier-2 type gets a generic hint
- **WHEN** a redshift datasource whose URL names no driver is used and its SQLAlchemy dialect plugin
  or `redshift_connector` is not installed, and another whose URL names `redshift+psycopg2` is used
  and `psycopg2` is not installed
- **THEN** the first missing-driver error names the `redshift+redshift_connector` scheme and
  `pip install 'motley-slayer[redshift]'`; the second names `psycopg2`, tells the user to install the
  driver named in their `connection_string`, and does not mention a `motley-slayer[...]` extra

#### Scenario: Lazily imported vendor driver
- **WHEN** a Snowflake datasource configured by `connection_name`, or a BigQuery datasource
  configured with `oauth_credentials_json`, is used and its vendor client library is not importable
- **THEN** a missing-driver error carrying that type's extra hint is raised

#### Scenario: Unrelated import failure propagates
- **WHEN** engine construction fails with an import error for a module that is not the
  datasource's driver or dialect plugin
- **THEN** that original import error propagates unchanged

#### Scenario: Surfaces carry the hint
- **WHEN** a missing-driver error reaches a handler that reports SLayer errors
- **THEN** the reported message contains the install hint

#### Scenario: A raw Hive URL for Spark is refused
- **WHEN** a spark datasource's `connection_string` is `hive://u@h:10000/d`
- **THEN** it is refused with a typed error naming the datasource, at save and when its engine is built

#### Scenario: Every dialect's extra exists
- **WHEN** the extras are read from the package metadata
- **THEN** every extra a datasource type names exists, and `all` installs each of them

### Requirement: A caller's engine serves synchronous calls on the caller's thread
A client wrapping an engine its caller supplied SHALL run that engine's blocking work, during a synchronous SLayer call, on the thread that made the call.

#### Scenario: A caller's in-memory engine serves a synchronous call
- **WHEN** a caller creates an in-memory SQLite engine, creates and fills a table on it, and runs a statement through a client wrapping it from a synchronous SLayer call
- **THEN** the statement reads that table's rows, and the engine's connections are checked out on the caller's thread

### Requirement: Datasource connections are read-only where the backend allows
Every connection SLayer opens to a datasource SHALL refuse writes at the database wherever the
datasource's backend is live-tested and has a read-only mode, as follows.
- A file-backed DuckDB database SHALL be opened read-only.
- A file-backed SQLite connection SHALL refuse writes to its main, attached and temporary databases.
- A Postgres connection SHALL make every transaction read-only by default from connection start on
  psycopg, psycopg2, asyncpg and pg8000.
- On a Postgres datasource marked `transaction_pooler`, every transaction SHALL instead begin
  read-only, with no session setting.
- A MySQL or MariaDB session SHALL be read-only from connection start.
- A ClickHouse request SHALL carry `readonly = 2` when the user's own `readonly` level is 0. The
  level SHALL be read once per engine. A user at level 1 or 2 SHALL be sent no `readonly` setting.
- An Oracle session SHALL be read-only from connection start where the server has a session
  read-only mode (23ai and later). On an earlier server every transaction SHALL instead begin
  read-only; there a DDL statement, which Oracle commits implicitly, ends that transaction and is
  not refused by the database, nor is a later write in the same transaction.
- On a `motherduck` datasource, whose server has no session read-only mode, every statement SHALL
  run in a transaction that begins read-only.
- A Redshift session SHALL be read-only from connection start, before any other statement the
  connection runs, on `redshift_connector` and `psycopg2`.

These guarantees SHALL hold:
- on the synchronous and asynchronous paths;
- on engines a dialect builds itself;
- on every new pooled connection, including after a reconnect;
- for statements and metadata reads alike.

None of these mechanisms SHALL add a request per statement, save the read-only start of a
transaction on an Oracle server without a session read-only mode and on a `motherduck` datasource; a Postgres transaction's
read-only start SHALL replace its ordinary start.

A write sent through an engine SLayer built SHALL fail with the database's own error, save the
writes on an Oracle server before 23ai named above. Settings
SLayer adds SHALL merge with the connection URL's own: every other value the URL carries SHALL
reach the driver unchanged. A database that rejects the read-only setting SHALL fail the
connection with its own error.

Some cases are refused or exempt:
- A MySQL or MariaDB connection URL that sets its own `init_command` SHALL be refused when the
  engine is built, with a typed error naming the datasource.
- A ClickHouse connection URL naming a driver other than `clickhouse+http` SHALL be refused when
  the engine is built, with an unsupported-driver error whose hint names `clickhouse+http`.
- A Postgres connection URL naming a driver other than psycopg, psycopg2, asyncpg or pg8000 SHALL
  be refused when the engine is built, with an unsupported-driver error whose hint names
  `postgresql+psycopg`.
- A `motherduck` connection URL naming a driver other than psycopg SHALL be refused when the
  datasource is saved and when it connects, with a typed error naming the datasource.
- A `redshift` connection URL naming a driver other than `redshift_connector` or `psycopg2`, or whose
  backend is not `redshift`, SHALL be refused when the engine is built, with an unsupported-driver
  error whose hint names `redshift+redshift_connector`.
- In-memory SQLite and DuckDB databases SHALL stay writable.
- An engine a caller supplies SHALL NOT be modified.
- Datasources of the other types SHALL get no read-only setting. These are SQL Server, Snowflake,
  BigQuery, Trino, Presto, Athena, Databricks and Spark.

#### Scenario: A write through a DuckDB engine fails
- **WHEN** an `INSERT` runs through the engine SLayer builds for a file-backed DuckDB datasource
- **THEN** it fails with DuckDB's read-only error and the file's data is unchanged

#### Scenario: A SQLite connection refuses writes to every database it holds
- **WHEN** a connection of the engine SLayer builds for a file-backed SQLite datasource attaches a
  second database file, then writes to the main database, the attached one and a new temporary table
- **THEN** each write fails with SQLite's read-only error, both files are unchanged, and the
  dialect's functions still evaluate on that connection

#### Scenario: Postgres refuses writes on every driver and path
- **WHEN** an `INSERT` runs through the synchronous engine SLayer builds for a Postgres datasource
  whose URL names psycopg, psycopg2 or pg8000, and through the asynchronous engine for psycopg and
  asyncpg
- **THEN** each fails with Postgres's read-only-transaction error, including on a connection in
  autocommit, and `default_transaction_read_only` is `on` on each connection

#### Scenario: Postgres read-only costs no request
- **WHEN** three queries run on one pooled connection of a Postgres datasource
- **THEN** the server receives the same statements it received for those queries before this
  change

#### Scenario: A Postgres URL's own options are kept
- **WHEN** a Postgres datasource's URL passes `options=-c search_path=other` and a query runs
- **THEN** the connection's `search_path` is `other` and `default_transaction_read_only` is `on`

#### Scenario: Pooler transactions begin read-only
- **WHEN** queries and a write run on a Postgres datasource marked `transaction_pooler`, through
  psycopg, psycopg2, pg8000 and asyncpg
- **THEN** every transaction the server logs begins read-only, the write fails with the
  read-only-transaction error, no session-level setting is sent, and the server receives no
  statement beyond those it received for the same calls before this change

#### Scenario: MySQL and MariaDB refuse writes
- **WHEN** an `INSERT` runs through the engine SLayer builds for a MySQL and for a MariaDB datasource
- **THEN** each fails with the database's read-only-transaction error, and queries keep running
  under their statement timeout

#### Scenario: A MySQL URL with its own init command is refused
- **WHEN** a MySQL datasource's URL sets `init_command` and an engine is built for it
- **THEN** a typed error naming the datasource is raised and no connection is opened

#### Scenario: An unrestricted ClickHouse user is made read-only
- **WHEN** a ClickHouse datasource whose user has `readonly = 0` runs an `INSERT` through the engine
  SLayer builds, after a query has run on the same engine
- **THEN** the `INSERT` fails with ClickHouse's read-only error, the query ran under its statement
  timeout, and the user's level was read once for the engine

#### Scenario: A ClickHouse metadata read on a fresh engine is read-only
- **WHEN** the first use of a fresh engine for a ClickHouse datasource whose user has `readonly = 0`
  is a metadata read, and an `INSERT` follows on the same engine
- **THEN** the metadata read succeeds and the `INSERT` fails with ClickHouse's read-only error

#### Scenario: Restricted ClickHouse users are left alone
- **WHEN** queries run on ClickHouse datasources whose users have `readonly = 1` and `readonly = 2`
- **THEN** no `readonly` setting is sent, both succeed, the `readonly = 1` user's responses carry
  the `readonly_user` timeout warning as before, and the `readonly = 2` user's queries run under
  their timeout

#### Scenario: Another ClickHouse driver is refused
- **WHEN** a ClickHouse datasource's URL names `clickhouse+native` or `clickhouse+asynch` and an
  engine is built for it
- **THEN** an unsupported-driver error is raised whose hint names `clickhouse+http`

#### Scenario: Another Postgres driver is refused
- **WHEN** an engine is built for a Postgres datasource whose URL names `psycopg2cffi`
- **THEN** an unsupported-driver error is raised whose hint names `postgresql+psycopg`

#### Scenario: Every engine builder applies it
- **WHEN** SLayer builds, for a file-backed DuckDB, a file-backed SQLite and a Postgres datasource,
  the shared factory's engine, the client's asynchronous engine where the driver has one, and a
  replacement connection after the first is invalidated
- **THEN** a write through each engine and through the replacement connection fails

#### Scenario: In-memory databases stay writable
- **WHEN** an in-memory SQLite and an in-memory DuckDB datasource create and fill a table through
  their client and then read it
- **THEN** the read returns the rows written

#### Scenario: A caller's engine is not modified
- **WHEN** a client wraps a writable engine its caller built over a SQLite file
- **THEN** the caller's own writes through that engine succeed

#### Scenario: Backends without a read-only mode connect as before
- **WHEN** engines are built for SQL Server, Snowflake, BigQuery and Trino datasources
- **THEN** their connection arguments and connection-time statements are the ones they were before
  this change

#### Scenario: Oracle refuses writes on a server with a session read-only mode
- **WHEN** an `INSERT` runs through the engine SLayer builds for an Oracle 23ai datasource, built
  from typed fields and from a `connection_string`, including on a replacement connection after the
  first is invalidated
- **THEN** each fails with Oracle's read-only error, and three queries on one pooled connection send
  the server no statement beyond the queries themselves

#### Scenario: Oracle refuses writes on an earlier server
- **WHEN** an `INSERT` runs through the engine SLayer builds for an Oracle 21c datasource
- **THEN** it fails with Oracle's read-only-transaction error, and queries on that engine succeed

#### Scenario: MotherDuck refuses writes
- **WHEN** a query, a metadata read and a `CREATE TABLE` run on a `motherduck` datasource
- **THEN** each runs in a transaction that begins read-only, the query and the metadata read return
  their rows, and the `CREATE TABLE` fails with the database's read-only-transaction error and
  creates nothing

#### Scenario: Another MotherDuck driver is refused
- **WHEN** a `motherduck` datasource's `connection_string` names `postgresql+asyncpg`,
  `postgresql+psycopg2` or `postgresql+pg8000`
- **THEN** it is refused with a typed error naming the datasource

#### Scenario: Redshift refuses writes on both drivers
- **WHEN** a query, a metadata read, a column-type probe and an `INSERT` run through the engine SLayer
  builds for a Redshift datasource whose URL names `redshift_connector`, and one whose URL names
  `psycopg2`, including on a pooled connection reused in autocommit
- **THEN** the query, the metadata read and the probe return their results, and each `INSERT` fails
  with Redshift's read-only-transaction error

#### Scenario: A Redshift URL's own options are kept
- **WHEN** a Redshift datasource's URL names `psycopg2` and passes `options=-c search_path=other`, and a
  query runs
- **THEN** the connection's `search_path` is `other` and `default_transaction_read_only` is `on`

#### Scenario: Another Redshift driver or backend is refused
- **WHEN** an engine is built for a Redshift datasource whose URL names `redshift+psycopg2cffi`, and
  for one whose URL is `postgresql://u@h:5439/d`
- **THEN** each raises an unsupported-driver error whose hint names `redshift+redshift_connector`, and
  no connection is opened

### Requirement: A missing local database file is refused
A file-backed SQLite or DuckDB datasource whose database file does not exist SHALL be refused, before
any connection is opened, with a typed database-unavailable error naming the datasource and the
path. No file SHALL be created. This SHALL hold for every way such a URL can name the file: a
relative path (resolved against the working directory), an absolute path, and a SQLite `file:` URI.
An in-memory form SHALL NOT be treated as a file.

#### Scenario: A missing DuckDB file
- **WHEN** a DuckDB datasource names a file that does not exist and a query runs
- **THEN** a typed database-unavailable error naming the datasource and the path is raised, and no
  file is created

#### Scenario: A missing SQLite file in each URL form
- **WHEN** SQLite datasources name a missing file by relative path, by absolute path and by a
  `file:` URI, and each runs a query
- **THEN** each raises the typed database-unavailable error and no file is created

#### Scenario: In-memory forms are not files
- **WHEN** SQLite datasources use `sqlite://`, `sqlite:///:memory:` and a `file:` URI with
  `mode=memory`, and a DuckDB datasource uses `duckdb:///:memory:`, and each runs a query
- **THEN** each query runs on an in-memory database

### Requirement: Databricks, Oracle, Athena, Presto and Spark connect from typed fields
A datasource of type `databricks`, `oracle`, `athena`, `presto` or `spark` with no `connection_string`
SHALL connect from its fields alone. `schema_name` SHALL be the default namespace on all five. Each
type SHALL read these fields and no other connection field:

- `databricks`: `host` and `http_path` (required); `port`, `catalog`, `schema_name`; and exactly one
  sign-in, either `password` (a personal access token) or `client_id` with `client_secret`.
- `oracle`: `host`, `username`, `password` and exactly one of `service_name` and `sid` (required);
  `port`, `schema_name`, `tls`, `ca_certificate`. The connection SHALL need no Oracle client library.
- `athena`: `region`, `username` (the access key ID), `password` (the secret access key) and at least
  one of `s3_staging_dir` and `workgroup` (required); `catalog`, `schema_name`.
- `presto`: `host` and `username` (required); `port`, `catalog`, `schema_name`, `tls`,
  `ca_certificate`, and `password`.
- `spark`: `host` (required); `port`, `schema_name`, `username`, `password`, `tls`, `ca_certificate`,
  `transport` (`binary` or `http`, default `binary`), `http_path` (only with `transport: http`) and
  `auth_mechanism` (`nosasl`, `plain` or `ldap`, default `plain`; `plain` requires `username`, `ldap`
  requires `username` and `password`).

All five SHALL also read `connect_timeout`. `athena` SHALL be its own datasource type; its generated
SQL SHALL be what the `presto` type generates.

A `spark` datasource's `connection_string` SHALL name the `impala` driver; any other is refused with a
typed SLayer error naming the datasource.

A connection URL built from fields SHALL percent-encode reserved characters in credentials, and SHALL
name the type's default driver: `databricks`, `oracle+oracledb`, `awsathena+rest`, `presto`, `impala`.

#### Scenario: Databricks connects with a token
- **WHEN** a databricks datasource has `host`, `http_path`, `catalog`, `schema_name` and `password`
- **THEN** its connection URL has scheme `databricks`, user `token`, the `password` as password, that
  host, and query parameters `http_path`, `catalog` and `schema` carrying those values

#### Scenario: Oracle connects by service name or by SID
- **WHEN** one oracle datasource has `service_name: s` and another has `sid: X`, each with `host`,
  `port: 1521`, `username` and `password`
- **THEN** the first connects to `oracle+oracledb://…@host:1521/?service_name=s` and the second to
  `oracle+oracledb://…@host:1521/X`

#### Scenario: Athena connects with a key pair
- **WHEN** an athena datasource has `region: eu-west-1`, `username`, `password`, `s3_staging_dir`,
  `workgroup`, `catalog` and `schema_name`
- **THEN** its connection URL has scheme `awsathena+rest`, the keys as user and password, host
  `athena.eu-west-1.amazonaws.com`, port 443, the schema as its path, and query parameters
  `s3_staging_dir`, `work_group` and `catalog_name` carrying those values

#### Scenario: Presto connects with a catalog and schema
- **WHEN** a presto datasource has `host`, `port: 8080`, `username: u`, `catalog: hive` and
  `schema_name: default`
- **THEN** it connects to `presto://u@host:8080/hive/default`

#### Scenario: Spark connects over the binary transport
- **WHEN** a spark datasource has `host`, `port: 10000`, `username: u` and `schema_name: default`
- **THEN** it connects to `impala://u@host:10000/default` with the `plain` mechanism over the binary
  transport

#### Scenario: Spark connects over the HTTP transport
- **WHEN** a spark datasource has `transport: http` and `http_path: cliservice`
- **THEN** it connects over HTTP to that path

#### Scenario: Athena generates Presto's SQL
- **WHEN** the same query is rendered for an athena and for a presto datasource
- **THEN** the two statements are identical

#### Scenario: Oracle, Presto and Spark run end to end
- **WHEN** an oracle, a presto and a spark datasource built from typed fields each connect to a live
  server, ingest the tables of one schema and run one aggregate query
- **THEN** each ingests those tables with their column types and returns the aggregate's value

#### Scenario: A wrong secret fails cleanly
- **WHEN** an oracle datasource has a wrong `password`, and a spark datasource using `ldap` has a wrong
  `password`
- **THEN** each fails with a SLayer client error naming the datasource, and no connection stays open

### Requirement: Connection fields are checked when a datasource is saved and when it connects
A datasource's connection fields SHALL be checked by one rule set, applied when the datasource is saved
and again when it connects, and both SHALL raise the same typed SLayer error. The error SHALL name the
datasource, its type and each offending field, and SHALL NOT contain any field's value.

When the datasource is saved, a field whose value holds a `${NAME}` reference SHALL count as set for every
rule about which fields are set, and no rule about the form of its value (a URL that parses, a value from a
list of choices, a pattern) SHALL be applied to it. When the datasource connects, its references SHALL be
resolved first: an unset variable SHALL be reported as such, naming the datasource and the variables, before
any rule is applied; then the whole rule set SHALL be applied to the resolved values.

For a `databricks`, `oracle`, `athena`, `presto` or `spark` datasource with no `connection_string`,
the check SHALL refuse:
- a required field that is missing;
- two fields of an exclusive pair both set, or a field set without the one it depends on;
- a connection field the type does not read.

For a datasource of those types with a `connection_string`, the URL SHALL replace the fields that form
a URL; `connect_timeout` SHALL still apply, as SHALL `ca_certificate` on `oracle`, `presto` and `spark`
and `schema_name` on `oracle`; a `ca_certificate` on `databricks` or `athena`, which do not read it,
SHALL be refused exactly as it is without a `connection_string`; and otherwise only the refusals that
the other requirements of this capability state for a URL SHALL apply.

For a datasource of any other type, a connection field introduced with these types that the type does
not read SHALL give a warning when the datasource is saved, and SHALL NOT be refused.

A datasource with no `type` and no `connection_string` SHALL be refused with the same typed error. A
datasource of a type no dialect declares SHALL keep building `<type>://…` from its fields.

Every new connection field SHALL be unset by default, and `client_secret` and `ca_certificate` SHALL
NOT appear in the datasource's printed form.

#### Scenario: A missing required field is refused at save
- **WHEN** a databricks datasource with no `http_path` is saved
- **THEN** the save is refused with an error naming the datasource, type `databricks` and `http_path`,
  and nothing is stored

#### Scenario: The same refusal at connect
- **WHEN** that datasource is used to connect without having been saved
- **THEN** the same error is raised and no connection is attempted

#### Scenario: Two sign-ins are refused
- **WHEN** a databricks datasource sets `password` and also `client_id` with `client_secret`
- **THEN** it is refused, naming the three fields

#### Scenario: Half a service principal is refused
- **WHEN** a databricks datasource sets `client_id` without `client_secret`
- **THEN** it is refused, naming `client_secret`

#### Scenario: Oracle needs exactly one of service name and SID
- **WHEN** an oracle datasource sets both `service_name` and `sid`, and another sets neither
- **THEN** both are refused, naming `service_name` and `sid`

#### Scenario: Athena needs a results location or a workgroup
- **WHEN** an athena datasource sets neither `s3_staging_dir` nor `workgroup`
- **THEN** it is refused, naming both fields

#### Scenario: Presto needs a user
- **WHEN** a presto datasource has no `username`
- **THEN** it is refused, naming `username`, and the server's operating-system user is not sent

#### Scenario: A field the type does not read is refused
- **WHEN** an oracle datasource sets `http_path`, or a spark datasource sets `http_path` without
  `transport: http`, or an athena datasource sets `host`
- **THEN** each is refused, naming that field

#### Scenario: A CA certificate without TLS is refused
- **WHEN** a presto datasource built from fields sets `ca_certificate` and not `tls`
- **THEN** it is refused, naming `tls`

#### Scenario: A shipped type warns and still saves
- **WHEN** a postgres datasource that sets `http_path` is saved
- **THEN** the save succeeds with a warning naming `http_path` and type `postgres`

#### Scenario: Defaults raise no warning
- **WHEN** a postgres datasource that sets none of the new fields is saved, loaded and saved again
- **THEN** no warning is raised

#### Scenario: A raw URL skips the field requirements
- **WHEN** a databricks datasource has only a `connection_string` carrying a token and an `http_path`
- **THEN** it is not refused for missing `host` or `http_path` fields

#### Scenario: A datasource without a type
- **WHEN** a datasource with `host` set, no `type` and no `connection_string` builds its URL
- **THEN** a typed SLayer error naming the datasource and the missing `type` is raised

#### Scenario: Errors and printed forms carry no secret
- **WHEN** a datasource with `password`, `client_secret` and `ca_certificate` set is refused, and is
  printed
- **THEN** neither the error nor the printed form contains any of those values

#### Scenario: A CA certificate on a type that reads none is refused in both forms
- **WHEN** a databricks datasource and an athena datasource each set `ca_certificate`, once built from
  fields and once with a `connection_string`, and each is saved and is used to connect
- **THEN** all four are refused with the same typed error naming `ca_certificate`, and no engine is
  built

#### Scenario: A referenced connection string saves on every type
- **WHEN** a datasource of each type with a dialect, presto, oracle, redshift, athena, motherduck and spark
  included, is saved with `connection_string: ${DB_URL}`, with `DB_URL` unset
- **THEN** each save succeeds and stores `${DB_URL}`

#### Scenario: A referenced value skips its form check at save
- **WHEN** a spark datasource is saved with `transport: ${SPARK_TRANSPORT}`, and a motherduck datasource
  with `region: ${MD_REGION}`
- **THEN** both saves succeed

#### Scenario: A reference counts as set
- **WHEN** a databricks datasource with `http_path: ${HTTP_PATH}` and every other required field is saved
- **THEN** it is not refused for a missing `http_path`

#### Scenario: A malformed literal is still refused at save
- **WHEN** a presto datasource is saved with `connection_string: not a url`, and a spark datasource with
  `transport: carrier-pigeon`
- **THEN** both saves are refused as before

#### Scenario: A malformed resolved value is refused at connect
- **WHEN** a presto datasource saved with `connection_string: ${DB_URL}` connects with `DB_URL` set to
  `not a url`
- **THEN** it is refused with the same typed error a save of that literal raises, and no connection is
  attempted

#### Scenario: An unset variable is reported before the field rules
- **WHEN** a databricks datasource saved with `http_path: ${UNSET_HTTP_PATH}` connects with that variable
  unset
- **THEN** the error names the datasource and `UNSET_HTTP_PATH` as unset, and no field rule is reported

### Requirement: New connection fields are additive in storage
The connection fields introduced with these types SHALL be optional, SHALL be stored under their own
names with their values unchanged, and SHALL NOT change the stored version of a datasource. A stored
datasource written before these fields existed SHALL load unchanged.

#### Scenario: A datasource round-trips
- **WHEN** a datasource setting every new connection field is saved and loaded, on each storage backend
- **THEN** every field has the value it was saved with and the stored version is the one in force
  before this change

#### Scenario: An older datasource loads
- **WHEN** a datasource stored without any of the new fields is loaded
- **THEN** it loads with each new field unset and is not rewritten

### Requirement: Connecting is bounded in time
A connection to a `databricks`, `oracle`, `athena`, `presto` or `spark` datasource, built from fields or
from a `connection_string`, SHALL fail within its connect limit when the server does not answer, and a
Databricks connection SHALL stop waiting for a warehouse that is starting at that limit. The limit SHALL
be 30 seconds unless the datasource sets `connect_timeout`, a positive number of seconds. It SHALL bound
establishing a connection and each single exchange with an HTTP-based server; it SHALL NOT bound how
long a statement runs. The failure SHALL be a SLayer client error naming the datasource, the limit and
`connect_timeout`.

#### Scenario: Each driver receives the limit
- **WHEN** engines are built for a datasource of each of the five types with no `connect_timeout`, and
  again with `connect_timeout: 5`
- **THEN** each driver's connect-limit settings are 30 seconds, then 5 seconds, and for Databricks both
  the socket limit and the retry-duration limit carry that value

#### Scenario: A raw URL gets the limit
- **WHEN** an engine is built for an oracle datasource given only a `connection_string` that sets no
  connect limit
- **THEN** the driver's connect limit is 30 seconds

#### Scenario: A silent Oracle host fails within the limit
- **WHEN** an oracle datasource with `connect_timeout: 3` connects to a local address that never
  answers a connection attempt
- **THEN** the connection fails in about 3 seconds with an error naming the limit and `connect_timeout`

#### Scenario: A non-positive limit is refused
- **WHEN** a datasource sets `connect_timeout: 0`
- **THEN** it is refused, naming `connect_timeout`

### Requirement: Databricks signs in with a token or as a service principal
A databricks datasource with `password` SHALL sign in with that personal access token. A databricks
datasource with `client_id` and `client_secret` SHALL sign in as that Databricks-managed service
principal through OAuth, with no token in its connection URL. `client_secret` SHALL NOT appear in the
connection URL.

#### Scenario: A service principal signs in through OAuth
- **WHEN** an engine is built for a databricks datasource with `client_id` and `client_secret`
- **THEN** the driver receives a credentials provider built for that host, client ID and secret, and
  the connection URL carries no password

#### Scenario: A token signs in directly
- **WHEN** an engine is built for a databricks datasource with `password`
- **THEN** the driver receives that token and no credentials provider

### Requirement: An Athena datasource never uses the server's AWS identity
An athena connection SHALL authenticate only with the access key ID and secret access key its datasource
carries. A datasource or `connection_string` without both keys, and a `connection_string` that names an
AWS profile or a role to assume, SHALL be refused with a typed SLayer error before any request to AWS.
Credentials in the SLayer process's environment, shared configuration files or instance metadata SHALL
NOT be used.

#### Scenario: A datasource without keys is refused
- **WHEN** an athena datasource has `region` and `s3_staging_dir` and no `username` or `password`, and
  AWS credentials are present in the process's environment
- **THEN** it is refused, naming `username` and `password`, and no request is sent to AWS

#### Scenario: A URL without keys is refused
- **WHEN** an athena datasource's `connection_string` is
  `awsathena+rest://@athena.us-east-1.amazonaws.com:443/d?s3_staging_dir=s3%3A%2F%2Fb%2F`
- **THEN** building its engine is refused with a typed error naming the datasource

#### Scenario: A URL naming a profile or a role is refused
- **WHEN** an athena datasource's `connection_string` carries `profile_name` or `role_arn`
- **THEN** building its engine is refused with a typed error naming that parameter

#### Scenario: The keys given are the keys used
- **WHEN** an engine is built for an athena datasource with keys, while different AWS credentials are
  present in the process's environment
- **THEN** the driver is given the datasource's keys and region explicitly

### Requirement: TLS connections verify the server
A connection over TLS to an `oracle`, `presto` or `spark` datasource SHALL verify the server's
certificate and that it matches the host name, against the datasource's `ca_certificate` (PEM text) when
set and against the host's trust store otherwise. A `redshift` connection SHALL always use TLS and SHALL
verify the server's certificate and that it matches the host name, against Amazon's certificate
authority, which its drivers bundle; `tls` and `ca_certificate` SHALL NOT be `redshift` fields. No
datasource setting SHALL turn verification off.

A `connection_string` for these types that connects over TLS SHALL be refused, with a typed SLayer error
naming `tls` and `ca_certificate`, when it disables verification, or when it leaves unset a verification
option that its driver defaults to off (impyla's `verify_cert`). A `redshift` `connection_string` SHALL
be refused with the same error when it weakens verification: an `sslmode` other than `verify-full`,
`ssl=false`, `ssl_insecure=true`, or another setting that disables it. A `connection_string` whose driver verifies by default SHALL be accepted when it sets no
verification option.

A `ca_certificate` SHALL be usable for as long as its engine can connect, including after the engine is
disposed, and SHALL be removed from the host no later than when the engine is released. Where it is
written to a file, the file SHALL be readable only by the SLayer process's user.

#### Scenario: Spark over TLS rejects a certificate for another host
- **WHEN** a spark datasource with `tls: true` connects to a server whose certificate names a different
  host
- **THEN** the connection fails with a certificate verification error

#### Scenario: Spark over TLS accepts a private CA
- **WHEN** that server's certificate names the host and is signed by a private CA, and the datasource
  sets `ca_certificate` to that CA
- **THEN** the connection succeeds; and without `ca_certificate` it fails with a certificate
  verification error

#### Scenario: Presto and Oracle verify by the same rule
- **WHEN** engines are built for a presto and an oracle datasource with `tls: true`, with and without
  `ca_certificate`
- **THEN** each driver is told to verify the certificate and the host name, against that CA when set

#### Scenario: A raw URL that does not verify is refused
- **WHEN** a spark datasource's `connection_string` is `impala://h:10001/d?use_ssl=true`, or
  `impala://h:10001/d?use_ssl=true&verify_cert=false`, or a presto datasource's is `presto://u:p@h:8443/c/s?protocol=https` with
  certificate checks disabled
- **THEN** building its engine is refused with a typed error naming `tls` and `ca_certificate`

#### Scenario: A raw URL that verifies is accepted
- **WHEN** a spark datasource's `connection_string` is
  `impala://h:10001/d?use_ssl=true&verify_cert=true`
- **THEN** its engine is built

#### Scenario: A plain raw URL is accepted
- **WHEN** a spark datasource's `connection_string` is `impala://h:10000/d`
- **THEN** its engine is built

#### Scenario: A disposed engine still verifies
- **WHEN** an engine built with `ca_certificate` is disposed and then used again
- **THEN** it reconnects and verifies against that CA

#### Scenario: The CA file does not outlive its engine
- **WHEN** an engine built with `ca_certificate` is released, or its build fails, or it loses a
  concurrent build of the same datasource
- **THEN** no file holding that certificate remains, unless another live engine uses the same
  certificate

#### Scenario: Redshift always verifies
- **WHEN** engines are built for a redshift datasource from typed fields and from a `connection_string`
  setting no TLS option, on each supported driver
- **THEN** each driver is told to use TLS and to verify the certificate and the host name against
  Amazon's certificate authority, and a live Redshift endpoint accepts the connection

#### Scenario: A Redshift URL that weakens verification is refused
- **WHEN** a redshift datasource's `connection_string` sets `sslmode=require`, `ssl=false` or
  `ssl_insecure=true`
- **THEN** building its engine is refused with a typed error naming `tls` and `ca_certificate`; and
  with `sslmode=verify-full` its engine is built

### Requirement: A Presto password travels only over TLS
A presto datasource that sets `password` SHALL set `tls`. One that does not SHALL be refused when saved
and when it connects, and a `connection_string` carrying a password without HTTPS SHALL be refused when
its engine is built.

#### Scenario: A password without TLS is refused
- **WHEN** a presto datasource sets `password` and not `tls`
- **THEN** it is refused, naming `password` and `tls`

#### Scenario: A password over TLS connects
- **WHEN** a presto datasource sets `password` and `tls: true`
- **THEN** it connects over HTTPS with that user and password

### Requirement: A changed connection setting builds a new engine
Two datasources that differ in any value their engine was built from SHALL NOT share an engine. For the
five types those values include `client_id`, `client_secret`, `ca_certificate`, `connect_timeout`,
`tls`, `transport`, `http_path` and `auth_mechanism`. The engine cache's key SHALL hold secrets only as
an irreversible digest: it SHALL hold the connection URL only as such a digest, never the URL itself.
Two datasources with the same URL SHALL have the same URL digest, and two with different URLs SHALL NOT.

#### Scenario: A rotated secret rebuilds the engine
- **WHEN** a databricks datasource's `client_secret` changes, or a spark datasource's `ca_certificate`
  changes, and an engine is requested again
- **THEN** a new engine is built

#### Scenario: A changed limit rebuilds the engine
- **WHEN** an oracle datasource's `connect_timeout` changes and an engine is requested again
- **THEN** a new engine is built with the new limit

#### Scenario: The cache key holds no secret
- **WHEN** the cache key of a databricks datasource with `client_secret` is inspected
- **THEN** it does not contain the secret

#### Scenario: A secret in the URL is not in the cache key
- **WHEN** the cache key of a datasource whose connection URL carries a password, a percent-encoded
  password, or a token in a query parameter is inspected
- **THEN** no part of the key contains that password or token, in either form

#### Scenario: The URL still tells datasources apart
- **WHEN** two datasources differ only in their connection URL, and two others differ in nothing
- **THEN** the first two have different cache keys and the last two have the same one

#### Scenario: A changed Oracle schema rebuilds the engine
- **WHEN** an oracle datasource's `schema_name` changes and an engine is requested again
- **THEN** a new engine is built

### Requirement: Presto ingestion keeps column types
Ingesting a presto datasource SHALL type each column from the catalog's own type name, within the
datasource's catalog and schema. A table in a catalog other than the connection's SHALL be typed from
its own catalog. The same SHALL hold for an `athena` datasource and for a `trino` column typed from the
catalog.

#### Scenario: Bounded strings, decimals and arrays are typed
- **WHEN** a presto table with a `varchar(25)`, a `decimal(12,2)` and an `array(bigint)` column is
  ingested
- **THEN** the columns are typed as a string, an exact number and a list of integers

#### Scenario: A table in another catalog keeps its types
- **WHEN** the columns of a presto table in a catalog other than the connection's, with a
  `varchar(25)`, a `decimal(12,2)` and an `array(bigint)` column, are read
- **THEN** its declared types are read from that catalog, and the columns are typed as a string, an
  exact number and a list of integers

#### Scenario: A table with no catalog given reads the connection's catalog
- **WHEN** a presto table is ingested with no catalog given
- **THEN** its declared types are read from the connection's own catalog

### Requirement: A transient connect failure is retried within the connect limit
A statement on a `databricks`, `oracle`, `athena`, `presto` or `spark` datasource whose connection
attempt fails transiently (the server refuses or resets the connection) SHALL be retried as a statement
on any other type is: up to 3 attempts, waiting 1 second and then 2 seconds. A retry SHALL start only
when its wait ends no later than the connect limit, measured from the start of the statement's first
attempt. An attempt that failed because the server did not answer within the connect limit SHALL NOT be
retried, and neither SHALL refused credentials. When no further attempt starts, the statement SHALL fail
with the SLayer client error that names the datasource, the limit and `connect_timeout`, and whether a
failure is retried SHALL follow from how the connection failed, never from the wording of its message.
Each retry SHALL be reported as a retry of any other type is. A metadata read and a ping SHALL make one
attempt.

#### Scenario: A refused connection is retried and then succeeds
- **WHEN** a statement runs on a spark datasource whose server refuses the first connection attempt and
  accepts the second
- **THEN** the statement returns its rows after one wait of 1 second, and one retry is reported

#### Scenario: A server that keeps refusing fails after three attempts
- **WHEN** a statement runs on a presto datasource with the default connect limit whose server refuses
  every connection attempt
- **THEN** it fails after three attempts with a SLayer client error naming the datasource, the limit and
  `connect_timeout`

#### Scenario: A server that does not answer is not retried
- **WHEN** a statement runs on an oracle datasource whose server does not answer within the connect
  limit
- **THEN** it fails after one attempt

#### Scenario: A retry never starts after the connect limit
- **WHEN** a statement runs on a datasource with `connect_timeout: 2` whose server refuses every
  connection attempt
- **THEN** the second attempt starts after a wait of 1 second, no third attempt starts because its wait
  would end after the limit, and no retry is reported for it

#### Scenario: A wait that ends exactly at the limit is taken
- **WHEN** a statement's next wait would end exactly at the connect limit
- **THEN** that attempt starts

#### Scenario: Two failures with the same message
- **WHEN** one connection attempt is refused and another does not answer in time, and both failures
  carry the same message
- **THEN** only the refused one is retried

#### Scenario: Refused credentials are not retried
- **WHEN** a statement runs on an oracle datasource whose server refuses the credentials
- **THEN** it fails after one attempt with the error for refused credentials

#### Scenario: Cancelling during the wait starts no attempt
- **WHEN** a statement is cancelled while it waits to retry a refused connection
- **THEN** the caller gets the cancellation, no further attempt starts and no retry is reported

#### Scenario: A metadata read makes one attempt
- **WHEN** a ping or a metadata read runs on a spark datasource whose server refuses the connection
- **THEN** it fails after one attempt

### Requirement: An Oracle datasource's schema is each connection's current schema
An oracle datasource that sets `schema_name`, built from fields or from a `connection_string`, SHALL
have that schema as the current schema of every connection it hands out, so that an unqualified name
resolves there and an ingestion given no schema ingests that schema. A `schema_name` that is a plain
identifier SHALL be read as Oracle reads an unquoted identifier; any other SHALL be taken exactly as
written. A `schema_name` that names no schema the user can use SHALL fail the connection with the typed
SLayer error that refuses a connection field, naming the datasource and `schema_name`, and SHALL leave no
connection open. An oracle
datasource with no `schema_name` SHALL keep the connecting user's own schema.

#### Scenario: Unqualified names resolve in the schema
- **WHEN** an oracle datasource whose user owns no tables sets `schema_name` to a schema holding a table
  `orders`, and a statement selects from `orders`
- **THEN** the statement reads that schema's table

#### Scenario: A plain name is read as Oracle reads it
- **WHEN** an oracle datasource sets `schema_name: sales`
- **THEN** its connections' current schema is `SALES`

#### Scenario: Any other name is taken as written
- **WHEN** an oracle datasource sets `schema_name: Sales Data`
- **THEN** its connections' current schema is `Sales Data`, and the name reaches the database as one
  quoted identifier

#### Scenario: The schema applies with a connection string
- **WHEN** an oracle datasource has a `connection_string` and `schema_name: sales`
- **THEN** its connections' current schema is `SALES`

#### Scenario: Ingestion with no schema given uses it
- **WHEN** an oracle datasource with `schema_name` set is ingested with no schema given
- **THEN** that schema's tables are ingested, and the datasource's default schema is reported as that
  schema

#### Scenario: A reused connection keeps the schema
- **WHEN** a connection of that datasource is returned to its pool and handed out again
- **THEN** its current schema is still the datasource's `schema_name`

#### Scenario: A schema that does not exist
- **WHEN** an oracle datasource sets `schema_name` to a schema that does not exist and connects
- **THEN** it fails with the typed SLayer error that refuses a connection field, naming the datasource
  and `schema_name`, and no connection stays open

#### Scenario: No schema set
- **WHEN** an oracle datasource sets no `schema_name`
- **THEN** its connections' current schema is the connecting user's own

### Requirement: A file database with no database named is in memory
A `duckdb` or `sqlite` datasource with no `database` and no `connection_string` SHALL connect to an
in-memory database, exactly as one whose `database` is `:memory:` does, and SHALL create no file. Two
in-memory DuckDB datasources with different names SHALL never share a database.

#### Scenario: DuckDB with no database
- **WHEN** a duckdb datasource with no `database` and no `connection_string` runs a statement
- **THEN** its connection URL is `duckdb:///:memory:`, the statement returns its rows, and no file is
  created in the working directory

#### Scenario: SQLite with no database
- **WHEN** a sqlite datasource with no `database` and no `connection_string` runs a statement
- **THEN** its connection URL is `sqlite:///:memory:`, the statement returns its rows, and no file is
  created in the working directory

#### Scenario: A named database is unchanged
- **WHEN** a duckdb and a sqlite datasource each name a database file
- **THEN** each connects to that file

#### Scenario: In-memory DuckDB datasources do not share a database
- **WHEN** two in-memory duckdb datasources with different names are used on the same thread, and a
  table is created through the first
- **THEN** the table is not visible through the second

### Requirement: MotherDuck connects through its Postgres endpoint from typed fields
A datasource of type `motherduck` with no `connection_string` SHALL connect from its fields alone, to
MotherDuck's Postgres endpoint, and SHALL run no DuckDB in the SLayer process. It SHALL read these
fields and no other connection field:

- `region` (required): the MotherDuck region; the host SHALL be `pg.<region>-aws.motherduck.com` and
  the port 5432.
- `password` (required): the access token.
- `database` (required): the MotherDuck database each connection opens in.
- `schema_name`: each connection's current schema, set once when the connection opens.
- `ca_certificate`, `connect_timeout`.

The user SHALL be `postgres`. The connection URL SHALL percent-encode reserved characters in the token
and SHALL name the driver `postgresql+psycopg`. A missing driver SHALL give the install hint of the
`postgres` extra.

The connection fields SHALL be checked by the rule set of "Connection fields are checked when a
datasource is saved and when it connects": a missing required field and a connection field the type
does not read (`tls`, `host`, `port` and `username` among them) SHALL be refused, when the datasource
is saved and when it connects. With a `connection_string`, the URL SHALL replace `region`, `password`
and `database`, and `schema_name`, `ca_certificate` and `connect_timeout` SHALL still apply.

The SQL generated for a `motherduck` datasource SHALL be the SQL generated for a `duckdb` datasource.
Ingestion SHALL read tables, columns with their types and comments, primary keys, foreign keys and
unique constraints as it does on `duckdb`. Result column types SHALL be those the statement's result
has.

A token the server refuses SHALL fail with SLayer's authentication error naming the datasource, and
SHALL leave no connection checked out.

A `duckdb` datasource whose `database` names a MotherDuck database (`md:` or `motherduck:`) SHALL
connect as it did before this type existed.

#### Scenario: The URL is built from fields
- **WHEN** a motherduck datasource has `region: eu-central-1`, `password: a/b@c` and `database: sales`
- **THEN** its connection URL has scheme `postgresql+psycopg`, user `postgres`, the password
  percent-encoded, host `pg.eu-central-1-aws.motherduck.com`, port 5432 and database `sales`

#### Scenario: A required field is missing
- **WHEN** a motherduck datasource with no `connection_string` lacks `region`, `password` or
  `database`
- **THEN** it is refused when saved and when it connects, by the same typed error naming the missing
  field and not containing the token

#### Scenario: An unread field is refused
- **WHEN** a motherduck datasource sets `tls`, `host`, `port`, `username` or `warehouse`
- **THEN** it is refused naming that field

#### Scenario: The schema is each connection's current schema
- **WHEN** a motherduck datasource sets `schema_name: shop` and two statements run on one pooled
  connection
- **THEN** an unqualified table name resolves in `shop` for both, and the schema is set once, when the
  connection opens

#### Scenario: MotherDuck generates DuckDB's SQL
- **WHEN** the same query is rendered for a motherduck and for a duckdb datasource
- **THEN** the two statements are identical

#### Scenario: Result types come from the statement's result
- **WHEN** a statement returning integer, decimal, text, boolean, date, timestamp, zoned timestamp and
  list columns is typed on a motherduck datasource
- **THEN** each column has the type it has on a duckdb datasource

#### Scenario: A missing driver names the postgres extra
- **WHEN** a motherduck datasource connects and psycopg is not installed
- **THEN** the missing-driver error's hint is `pip install 'motley-slayer[postgres]'`

#### Scenario: MotherDuck runs end to end
- **WHEN** a motherduck datasource built from typed fields connects to a live MotherDuck database,
  ingests the tables of one schema and runs one aggregate query
- **THEN** it ingests those tables with their column types and the foreign key between them, and
  returns the aggregate's value

#### Scenario: A wrong token fails cleanly
- **WHEN** a motherduck datasource has a `password` that is not a token, and another has a
  well-formed token the server does not accept
- **THEN** each fails with SLayer's authentication error naming the datasource, and no connection
  stays checked out

#### Scenario: A duckdb datasource naming a MotherDuck database is unchanged
- **WHEN** a duckdb datasource has `database: md:sales`
- **THEN** its connection URL is `duckdb:///md:sales` and its engine is built as before

### Requirement: A MotherDuck connection verifies its server and is bounded in time
A `motherduck` connection SHALL use TLS and SHALL verify the server's certificate and that it matches
the host name, against the datasource's `ca_certificate` (PEM text) when set and against the host's
trust store otherwise. No datasource setting SHALL turn verification off. `ca_certificate` SHALL need
no other field. Where the host has no trust store to read and no `ca_certificate` is set, the
datasource SHALL be refused with a typed error naming `ca_certificate`. A `connection_string` that
does not require full verification SHALL be refused with a typed error naming `tls` and
`ca_certificate`. A `ca_certificate` SHALL live as "TLS connections verify the server" requires.

A connection, built from fields or from a `connection_string`, SHALL fail within its connect limit
when the server does not answer: 30 seconds unless the datasource sets `connect_timeout`, a positive
number of seconds, which SHALL be rounded up to a whole second and SHALL be at least 2 seconds. The
failure SHALL be a SLayer client error naming the datasource, the limit and `connect_timeout`.

#### Scenario: The driver verifies against the trust store
- **WHEN** an engine is built for a motherduck datasource with no `ca_certificate`
- **THEN** the driver is told to verify the certificate and the host name against the host's trust
  store

#### Scenario: A private CA replaces the trust store
- **WHEN** an engine is built for a motherduck datasource that sets `ca_certificate` and no `tls`
- **THEN** the driver verifies against that certificate alone, and the datasource is not refused

#### Scenario: A host without a trust store is refused
- **WHEN** the host has no trust-store file and a motherduck datasource sets no `ca_certificate`
- **THEN** it is refused naming `ca_certificate`

#### Scenario: A URL that does not verify is refused
- **WHEN** a motherduck datasource's `connection_string` sets `sslmode=require`, or sets no `sslmode`
- **THEN** it is refused naming `tls` and `ca_certificate`; and with `sslmode=verify-full` it is
  accepted

#### Scenario: A certificate for another host is rejected
- **WHEN** a motherduck datasource's `connection_string` names the endpoint by its IP address with
  full verification
- **THEN** the connection fails with a certificate verification error

#### Scenario: The driver receives the connect limit
- **WHEN** engines are built for a motherduck datasource with no `connect_timeout`, with
  `connect_timeout: 5`, with `connect_timeout: 2.5` and with `connect_timeout: 0.5`
- **THEN** the driver's connect limit is 30, 5, 3 and 2 seconds

#### Scenario: A non-positive limit is refused
- **WHEN** a motherduck datasource sets `connect_timeout: 0`
- **THEN** it is refused, naming `connect_timeout`

### Requirement: The REST query endpoint reports a database failure by class

When the database fails while `POST /query` runs a query, the endpoint SHALL answer HTTP 502 with the body `{"detail": {"error": "database_error", "kind": <kind>}}`. `kind` SHALL be `unavailable` when the database cannot be reached, `authentication` when it refuses the credentials, `refused` when a statement is refused as not a read, `not_found` when a named object does not exist, `timeout` when a statement is cancelled at the statement timeout, and `query_failed` for any other database failure. The answer SHALL be the same when the request asks for strict Ossie conformance (`conformance=ossie`), because Ossie defines error codes for a refused query only. The endpoint's OpenAPI description SHALL list the 502 answer. The body SHALL NOT carry the failure's message; the server SHALL log it.

#### Scenario: Database unreachable
- **WHEN** `POST /query` runs a valid query and the datasource's database cannot be reached
- **THEN** the answer is HTTP 502 with `{"detail": {"error": "database_error", "kind": "unavailable"}}`, and the body holds no host, credential or SQL text

#### Scenario: The database rejects the statement
- **WHEN** `POST /query` runs a query whose generated SQL the database rejects
- **THEN** the answer is HTTP 502 with `kind` `query_failed`

#### Scenario: The other failure kinds
- **WHEN** `POST /query` runs a query and the database refuses the credentials, or a statement is refused as not a read, or a named object does not exist
- **THEN** the answer is HTTP 502 with `kind` `authentication`, `refused` and `not_found` in turn, and no body holds the failure's message

#### Scenario: A statement that times out
- **WHEN** `POST /query` runs a query whose statement is cancelled at the statement timeout
- **THEN** the answer is HTTP 502 with `kind` `timeout`

#### Scenario: Strict conformance
- **WHEN** `POST /query?conformance=ossie` runs a valid query and the datasource's database cannot be reached
- **THEN** the answer is HTTP 502 with `{"detail": {"error": "database_error", "kind": "unavailable"}}`

#### Scenario: The OpenAPI description
- **WHEN** a client reads the server's OpenAPI description
- **THEN** `POST /query` lists a 502 response

### Requirement: Presto applies the statement timeout as a session property
On a `presto` datasource, every query execution and column-type probe SHALL run with the session property `query_max_run_time` set to the caller's statement timeout, sent with the statement itself, on the synchronous and asynchronous paths alike; no `SET SESSION` statement SHALL be sent. After the call, the connection's session properties SHALL be what they were before it, including when the timed statement raised.

#### Scenario: Presto
- **WHEN** a query runs with a 120-second timeout on a `presto` datasource
- **THEN** the query runs with the session property `query_max_run_time` set to 120 seconds, and no `SET SESSION` statement is sent

#### Scenario: Presto timeout is enforced
- **WHEN** a query that runs longer than 2 seconds runs with a 1-second timeout on a `presto` datasource, synchronously and asynchronously
- **THEN** the query fails with Presto's `EXCEEDED_TIME_LIMIT` error

#### Scenario: Presto setting does not outlive its call
- **WHEN** a timed query has run on a pooled Presto connection, once succeeding and once raising, and a later statement runs on the same connection outside the client's timed paths
- **THEN** that statement runs under the server's default `query_max_run_time`

#### Scenario: The Presto type probe is timed
- **WHEN** the column-type probe runs on a `presto` datasource, synchronously and asynchronously
- **THEN** a 60-second `query_max_run_time` is in force for the probe

### Requirement: Presto result cells are their logical values
A result cell the Presto driver returns as text SHALL reach every output path as the logical value its column type names, as on Trino: a `date` as a date; a `timestamp` as a naive timestamp and a `timestamp with time zone` as a zoned one, each at millisecond precision; a `time` as a time of day; an `array` as a list whose elements are decoded by the array's element type, nested arrays included, a `decimal` element as an exact decimal; a `map` or `row` as an object keyed by its keys or field names. A NULL cell, and a NULL element inside a list, SHALL stay NULL. A `json` cell SHALL be the server's JSON text, as on every other database. A cell whose text does not read as its column type SHALL fail the query with a typed error naming the column, never pass through as text.

#### Scenario: Temporal cells are typed
- **WHEN** a query on Presto returns a `date`, a `timestamp`, a `timestamp with time zone` and a `time` column
- **THEN** their cells are a date, a naive timestamp, a zoned timestamp and a time of day, holding the stored milliseconds

#### Scenario: List cells are lists
- **WHEN** a query on Presto returns an `array(varchar)` cell `["Oslo", "Rome"]`, an `array(decimal(10,2))` cell, an `array(array(bigint))` cell and an `array(bigint)` cell holding a NULL element
- **THEN** they arrive as the lists `['Oslo', 'Rome']`, a list of exact decimals, a list of lists of integers, and a list holding a NULL

#### Scenario: Map and row cells are objects
- **WHEN** a query on Presto returns a `map(varchar, bigint)` cell and a `row(a bigint, b varchar)` cell
- **THEN** they arrive as objects keyed by the map's keys and by the row's field names

#### Scenario: A JSON cell keeps the server's text
- **WHEN** a query on Presto returns a `json` column
- **THEN** each cell is the server's JSON text, as on Trino

#### Scenario: A malformed cell fails the query
- **WHEN** the Presto driver returns a `timestamp` cell whose text does not read as a timestamp
- **THEN** the query fails with a typed error naming the column

### Requirement: A Presto statement returns once the server has its result
A statement on a `presto` datasource SHALL ask the server for its next result at an interval of at most 50 milliseconds while the statement runs, rather than the driver's default of one second, so a statement the server completes at once returns at once.

#### Scenario: A warm statement returns promptly
- **WHEN** `SELECT 1` runs three times on a warm pooled `presto` connection
- **THEN** each run returns in under half a second

#### Scenario: The engine sets the poll interval
- **WHEN** an engine is built for a `presto` datasource, from typed fields and from a `connection_string`
- **THEN** its driver connections poll at an interval of at most 50 milliseconds

### Requirement: Presto ingestion imports comments
Ingesting a `presto` datasource SHALL import each column's comment from the catalog's `information_schema.columns` and each table's comment from the connector's `"<table>$properties"` table. A connector that keeps no such table SHALL give the table no comment, with no warning; any other failure reading it SHALL fail as every metadata read does.

#### Scenario: Comments on a Hive table
- **WHEN** a Presto `hive` catalog holds table `orders` created with the table comment `All orders` and the column comment `Order amount` on `amount`, and the datasource is ingested
- **THEN** the dataset's description is `All orders` and field `amount`'s description is `Order amount`

#### Scenario: A connector without table properties
- **WHEN** a Presto `memory` catalog table is ingested
- **THEN** ingestion succeeds, the dataset has no description, and no warning is reported

### Requirement: Spark enforces the statement timeout

On a `spark` datasource every query execution and column-type probe SHALL run under the caller's statement timeout, on the synchronous and asynchronous paths alike. The timeout SHALL be a session setting of the Spark Thrift server, set once per connection and re-set only when the value a call needs differs from the value in force on that connection, so a warm statement costs one request. A statement that outruns it SHALL fail with a SLayer client error, and its connection SHALL serve the next statement. A `databricks` datasource SHALL keep the timeout behaviour it had before this change.

#### Scenario: An over-time statement is cancelled
- **WHEN** a statement that takes several seconds runs with a 1-second timeout on a live Spark server, on the asynchronous path and on the synchronous path
- **THEN** each call fails with a SLayer client error within the test's bound, and the next statement on the same datasource returns its rows

#### Scenario: A warm connection sets the timeout once
- **WHEN** three statements run with the same timeout on one warm Spark connection
- **THEN** the timeout setting is sent before the first only, and each later statement costs one request

#### Scenario: A changed timeout is re-set
- **WHEN** a statement runs with a 60-second timeout and the next, on the same connection, with a 5-second timeout
- **THEN** the setting is sent again before the second, with 5 seconds

#### Scenario: A replaced connection gets the timeout
- **WHEN** a Spark connection is discarded and the next statement runs on a new connection with the same timeout
- **THEN** the setting is sent on the new connection before that statement

#### Scenario: The type probe is timed
- **WHEN** a column-type probe runs on a Spark datasource with a 60-second timeout
- **THEN** it runs under that timeout, on the asynchronous path and on the synchronous path

#### Scenario: Databricks is unchanged
- **WHEN** a query runs with a 120-second timeout on a `databricks` datasource
- **THEN** the client sends the statements it sent before this change

### Requirement: Spark's live suite runs on two server versions

The Spark live suite SHALL run every one of its tests against a Spark 3.5 Thrift server and against the newest Spark 4 Thrift server. Its workflow SHALL run nightly on main and on manual dispatch, and SHALL NOT run on a pull request or a push. A run in which a server, Docker or the driver is unavailable SHALL fail, never pass with its tests skipped.

#### Scenario: Both versions run
- **WHEN** the Spark workflow runs
- **THEN** one job runs the suite against Spark 3.5 and another against Spark 4, and each reports its tests as run

#### Scenario: A missing environment fails the run
- **WHEN** the suite runs in the workflow's environment with Docker unreachable or the Spark driver not importable
- **THEN** the run fails

#### Scenario: Not on pull requests
- **WHEN** the Spark workflow's triggers are read
- **THEN** they are a schedule and a manual dispatch only

### Requirement: Spark reads only

A `spark` datasource has no connection-level read-only mode, so the client's own read classification SHALL be what keeps a write from reaching the server.

#### Scenario: A write is refused by the client
- **WHEN** a `DROP TABLE` statement is passed to the client of a live Spark datasource
- **THEN** the client refuses it before any request is sent, and the table still exists

### Requirement: A MotherDuck datasource behaves as a DuckDB datasource
Every requirement that states what SLayer plans, emits, returns, types or ingests on DuckDB SHALL hold on a
`motherduck` datasource: the same queries SHALL plan, and the same rows SHALL return with the same logical types, save
these differences, which SHALL be the only ones:

- the statement timeout is enforced by the client, and each statement runs in a transaction that begins read-only,
  as this spec states for `motherduck`;
- a function or construct MotherDuck's server cannot run as DuckDB's SQL SHALL be translated by MotherDuck's dialect
  where a translation returns DuckDB's result, and otherwise SHALL fail at plan time with a typed error naming it and
  the database, listed per function in the database support documentation.

How a `motherduck` datasource connects, and what its connections may do, are this spec's `motherduck` requirements;
the DuckDB requirements on local database files and in-memory databases SHALL NOT apply to it.

A value MotherDuck's endpoint sends in another form than in-process DuckDB returns it (a STRUCT, MAP or nested list
sent as text) SHALL be read as the value DuckDB returns.

#### Scenario: A portable library function returns DuckDB's value
- **WHEN** the portable library matrix runs on a `motherduck` datasource and on a `duckdb` one over the same rows
- **THEN** each case returns the same value with the same logical type on both

#### Scenario: A list field filters as on DuckDB
- **WHEN** a query filters a list field by an element on a `motherduck` datasource
- **THEN** it keeps the rows DuckDB keeps

#### Scenario: A time of day keeps its microseconds
- **WHEN** a query projects a time of day `12:34:56.123456` on a `motherduck` datasource
- **THEN** the cell is `12:34:56.123456`

#### Scenario: A window frame returns DuckDB's rows
- **WHEN** each window function and frame case runs on a `motherduck` datasource
- **THEN** it returns the rows it returns on DuckDB

#### Scenario: A nested list reads as a list
- **WHEN** a query returns a list of lists on a `motherduck` datasource
- **THEN** the cell is the list of lists DuckDB returns, not its text

#### Scenario: An exact decimal quotient returns DuckDB's decimal
- **WHEN** the exact-decimal scenarios (a decimal sum, a constant factor, a rounded and a truncated quotient with its
  tie and near-tie) run on a `motherduck` datasource
- **THEN** each returns the decimal DuckDB returns, never a float

#### Scenario: ARRAY_AGG keeps its NULL elements
- **WHEN** the `ARRAY_AGG` checks run on a `motherduck` datasource
- **THEN** each returns the list DuckDB returns, NULL elements included

#### Scenario: Ingestion matches DuckDB
- **WHEN** a MotherDuck database holding tables with a primary key, a foreign key, list columns and comments is
  ingested
- **THEN** the datasets carry the types, relationships and descriptions ingestion gives the same tables on DuckDB

#### Scenario: Drift is detected
- **WHEN** a column of an ingested MotherDuck table is dropped and a query reads it
- **THEN** the query fails with the drift error DuckDB gives

### Requirement: Redshift connects from typed fields
A datasource of type `redshift` with no `connection_string` SHALL connect from its fields alone. It SHALL
read these fields and no other connection field:

- `host`, `database`, `username` and `password` (required);
- `port`, 5439 when unset;
- `schema_name` and `connect_timeout`.

The connection URL built from fields SHALL percent-encode reserved characters in credentials and SHALL
name the driver `redshift+redshift_connector`.

The connection fields SHALL be checked by the rule set of "Connection fields are checked when a
datasource is saved and when it connects": a missing required field and a connection field the type
does not read (`tls` and `ca_certificate` among them) SHALL be refused, when the datasource is saved and
when it connects. With a `connection_string`, the URL SHALL replace the fields that form a URL, and
`connect_timeout` SHALL still apply.

A connection, built from fields or from a `connection_string`, SHALL fail within its connect limit when
the server does not answer: 30 seconds unless the datasource sets `connect_timeout`, a positive number of
seconds. The failure SHALL be a SLayer client error naming the datasource, the limit and
`connect_timeout`.

#### Scenario: The URL is built from fields
- **WHEN** a redshift datasource has `host: wg.example.eu-central-1.redshift-serverless.amazonaws.com`,
  `database: dev`, `username: u`, `password: a/b@c` and no `port`
- **THEN** its connection URL has scheme `redshift+redshift_connector`, user `u`, the password
  percent-encoded, that host, port 5439 and database `dev`

#### Scenario: A required field is missing
- **WHEN** a redshift datasource with no `connection_string` lacks `host`, `database`, `username` or
  `password`
- **THEN** it is refused when saved and when it connects, by the same typed error naming the missing
  field and not containing the password

#### Scenario: An unread field is refused
- **WHEN** a redshift datasource sets `tls`, `ca_certificate`, `http_path` or `warehouse`
- **THEN** it is refused naming that field

#### Scenario: A raw URL skips the field requirements
- **WHEN** a redshift datasource has only a `connection_string`
- **THEN** it is not refused for missing `host`, `database`, `username` or `password` fields

#### Scenario: The driver receives the connect limit
- **WHEN** engines are built for a redshift datasource on each supported driver with no
  `connect_timeout`, and again with `connect_timeout: 5`
- **THEN** the driver's connect limit is 30 seconds, then 5 seconds

#### Scenario: A non-positive limit is refused
- **WHEN** a redshift datasource sets `connect_timeout: 0`
- **THEN** it is refused, naming `connect_timeout`

#### Scenario: Redshift runs end to end
- **WHEN** a redshift datasource built from typed fields, and one given a `connection_string`, each on
  each supported driver, connects to a live Redshift database, ingests the tables of one schema and runs
  one aggregate query
- **THEN** each ingests those tables with their column types, comments and the foreign key between
  them, and returns the aggregate's value

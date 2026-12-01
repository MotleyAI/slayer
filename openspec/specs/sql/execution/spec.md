# sql/execution Specification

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
the synchronous and asynchronous paths alike. Datasources whose type is absent
or unrecognised SHALL be treated like Postgres. A database with no timeout
mechanism SHALL run the statement with no timeout and no warning. Where a
timeout cannot be applied and the database is not best-effort, the statement
SHALL fail with the database's error rather than run unbounded.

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
- **THEN** a transaction-local `statement_timeout` of 120000 milliseconds is
  in force for the query

#### Scenario: Snowflake
- **WHEN** a query runs with a 120-second timeout on a `snowflake` datasource
- **THEN** the session's `STATEMENT_TIMEOUT_IN_SECONDS` is 120 before the
  query runs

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

#### Scenario: Database without a timeout mechanism
- **WHEN** a query runs on a DuckDB datasource
- **THEN** no timeout statement is sent and the response carries no timeout
  warning

#### Scenario: Rejected timeout on a fail-closed database
- **WHEN** a MySQL datasource rejects the timeout statement
- **THEN** the query is not run and the database's error is raised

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

Every read of or statement against a user datasource — query and explain statements, column-type probes, cache refresh scans, join-cardinality profiling, server-profile probes, schema-drift listing and reflection, row-level-security column checks, ingestion, legacy type refinement, the MCP datasource tools and the dbt/OSI importers' table introspection — SHALL go through a client obtained from a query engine. A query engine SHALL build its clients only through its client factory when one is given, else as the default client, and SHALL reuse one client per datasource name and connection identity. No call order SHALL let a client from any other source serve a later access. Without a client factory, observable behaviour SHALL be unchanged.

#### Scenario: Query statements reach the factory client
- **WHEN** an engine built with a client factory executes a query and an explain query
- **THEN** both statements reach the factory's client verbatim, and no direct database connection is opened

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

A query engine SHALL be the only party that closes the clients it built; code that borrows a client SHALL NOT close it. Closing a query engine, synchronously or asynchronously, SHALL close every client it built, including factory clients, and the clients SHALL remain usable afterwards. Every synchronous entry point SHALL run its whole workflow in one bridged event loop and SHALL release the engine's loop-bound client resources at the end of that loop, also when the workflow raises or is cancelled.

#### Scenario: Join profiling leaves the shared client open
- **WHEN** join-cardinality profiling runs and a query on the same datasource follows on the same engine
- **THEN** profiling never closes the client, and the query reuses it

#### Scenario: Closing the engine reaches factory clients
- **WHEN** an engine whose factory built two clients is closed asynchronously, then synchronously, and then executes a query
- **THEN** both clients were closed each time, and the query succeeds on a usable client

#### Scenario: A multi-step CLI command uses one event loop
- **WHEN** `slayer validate-models --cardinality` runs on a Postgres datasource reached through an asynchronous driver
- **THEN** drift validation and join profiling both complete, and no join is reported as failed to scan

#### Scenario: Synchronous calls repeat safely
- **WHEN** a synchronous client method is called three times in a row, once from inside a running event loop, and once with a workflow that raises
- **THEN** each call returns or raises its own result, and the engine's loop-bound client resources are released after each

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

### Requirement: A bundled non-default driver warns until 2.0
A client whose driver is one a SLayer extra installs but not the type's default driver
(postgres/postgresql: psycopg2 and asyncpg; mysql/mariadb: aiomysql) SHALL emit a deprecation
warning naming the driver and the extra and stating that from SLayer 2.0 the extra no longer
installs it. A client on the type's default driver, or on a driver no SLayer extra installs, SHALL
NOT emit it.

#### Scenario: psycopg2 warns
- **WHEN** a postgres datasource whose URL names `psycopg2` builds its client's connection
- **THEN** a deprecation warning names `psycopg2` and `motley-slayer[postgres]`

#### Scenario: asyncpg warns
- **WHEN** a postgres datasource whose URL names `asyncpg` builds its client's connection
- **THEN** a deprecation warning names `asyncpg` and `motley-slayer[postgres]`

#### Scenario: aiomysql warns
- **WHEN** a mysql datasource whose URL names `aiomysql` builds its client's connection
- **THEN** a deprecation warning names `aiomysql` and `motley-slayer[mysql]`

#### Scenario: Default and unbundled drivers are silent
- **WHEN** clients connect with a postgres URL naming no driver or naming `psycopg`, a mysql URL
  naming `pymysql`, and a postgres URL naming `pg8000`
- **THEN** none emits the deprecation warning

### Requirement: A missing driver raises a typed, actionable error
When connecting to a datasource needs a Python driver module or SQLAlchemy dialect plugin that is
not installed — whether the client runs it synchronously or asynchronously, or it is a dialect's own
lazily imported driver — SLayer SHALL raise a missing-driver error that is both a SLayer error and
an import error. Its message SHALL name the datasource, its type, and the missing module (or, for a
missing dialect plugin, the URL scheme whose plugin could not be loaded), and SHALL carry an install
hint:
- when the connection URL selects a driver that a SLayer extra installs for the type — its default
  driver, or a bundled non-default driver (postgres/postgresql: psycopg2 and asyncpg; mysql/mariadb:
  aiomysql) — the hint SHALL be `pip install 'motley-slayer[<extra>]'` with that type's extra
  (postgres/postgresql, mysql, mariadb, clickhouse, sqlserver/mssql/tsql, snowflake, bigquery,
  trino, databricks, oracle, athena, presto, spark);
- when the URL selects SLayer's default driver for a type without an extra, the hint SHALL tell the
  user to install the named module or plugin and point to the datasource documentation;
- when the URL names a driver no SLayer extra installs, the hint SHALL tell the user to install the
  driver named in their `connection_string`, and SHALL NOT recommend a SLayer extra.

The `databricks`, `oracle`, `athena`, `presto` and `spark` extras SHALL each install only their type's
default driver and what that driver needs to sign in, and `all` SHALL install every extra a datasource
type names. A missing driver SHALL NOT be replaced by another driver. An import failure that is not
attributable to the datasource's driver or dialect plugin SHALL propagate unchanged.

#### Scenario: Missing default Postgres driver names the extra
- **WHEN** a postgres datasource with a structured config is used and `psycopg` is not importable
- **THEN** a missing-driver error is raised naming the datasource, type `postgres`, module
  `psycopg`, and `pip install 'motley-slayer[postgres]'`

#### Scenario: Every extra-backed type names its own extra
- **WHEN** the default driver or dialect plugin of each of mysql, mariadb, clickhouse, sqlserver,
  snowflake, bigquery, trino, databricks, oracle, athena, presto and spark is not importable and an
  engine is built for that type
- **THEN** each raises a missing-driver error carrying that type's `motley-slayer[<extra>]` hint

#### Scenario: Missing dialect plugin names the scheme
- **WHEN** a clickhouse datasource is used and the ClickHouse SQLAlchemy plugin is not installed
- **THEN** the missing-driver error names the `clickhouse+http` scheme and
  `pip install 'motley-slayer[clickhouse]'`

#### Scenario: Missing bundled driver names the extra and is not replaced
- **WHEN** a postgres datasource whose URL names `asyncpg` executes a statement and `asyncpg` is not
  importable
- **THEN** a missing-driver error naming `asyncpg` and `pip install 'motley-slayer[postgres]'` is
  raised, and the statement is not run through any other driver

#### Scenario: Custom driver is not misattributed to the extra
- **WHEN** a postgres datasource's `connection_string` is `postgresql+pg8000://…` and `pg8000` is
  not importable
- **THEN** the missing-driver error names `pg8000`, tells the user to install the driver named in
  their `connection_string`, and does not mention `motley-slayer[postgres]`

#### Scenario: Tier-2 type gets a generic hint
- **WHEN** a redshift datasource is used and its SQLAlchemy dialect plugin is not installed
- **THEN** a missing-driver error names the `redshift` scheme, tells the user to install it, and
  points to the datasource documentation

#### Scenario: A Databricks service principal without its sign-in library names the extra
- **WHEN** a databricks datasource with `client_id` and `client_secret` builds its engine and the
  library that signs in a service principal is not importable
- **THEN** a missing-driver error carrying `pip install 'motley-slayer[databricks]'` is raised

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

#### Scenario: A raw Spark URL naming another driver is refused
- **WHEN** a spark datasource's `connection_string` is `hive://u@h:10000/d`, `hive+http://…`,
  `hive+https://…` or `impala+other://…`
- **THEN** it is refused with a typed error naming the datasource, at save and when its engine is built

#### Scenario: Every dialect's extra exists
- **WHEN** the extras are read from the package metadata
- **THEN** every extra a datasource type names exists, `all` installs each of them, and each of the
  five new extras installs its own driver and no other type's

### Requirement: A connection URL that names no driver uses the type's default driver
For a datasource type that declares a default driver (postgres/postgresql: psycopg; mysql/mariadb:
pymysql; clickhouse: http; sqlserver/mssql/tsql: pyodbc; oracle: oracledb; athena: rest), a
connection URL — the datasource's `connection_string`, or the URL built from its structured fields —
whose backend is one the type serves (postgres/postgresql: `postgresql`; mysql/mariadb: `mysql` and
`mariadb`; clickhouse: `clickhouse`; sqlserver/mssql/tsql: `mssql`; oracle: `oracle`; athena:
`awsathena`) and which names no driver SHALL connect with the type's default driver on the URL's own
backend, whatever the installed SQLAlchemy's own default driver for that backend is. Credentials,
host, port, database and query parameters SHALL be preserved.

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

#### Scenario: Bare Oracle and Athena URLs use their default driver
- **WHEN** an oracle datasource's `connection_string` is `oracle://u:p@h:1521/?service_name=s`, or an
  athena datasource's is
  `awsathena://K:S@athena.us-east-1.amazonaws.com:443/d?s3_staging_dir=s3%3A%2F%2Fb%2F`
- **THEN** they connect as `oracle+oracledb://u:p@h:1521/?service_name=s` and
  `awsathena+rest://K:S@athena.us-east-1.amazonaws.com:443/d?s3_staging_dir=s3%3A%2F%2Fb%2F`
  respectively

#### Scenario: A named driver is kept
- **WHEN** a postgres datasource's `connection_string` is `postgresql+psycopg2://u@h/d` or
  `postgresql+asyncpg://u@h/d`, or a mysql datasource's is `mysql+mysqldb://u@h/d`
- **THEN** the connection URL is exactly the `connection_string`

#### Scenario: Types without a default driver are untouched
- **WHEN** a sqlite, duckdb, snowflake, trino, redshift or unregistered-type datasource connects,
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

#### Scenario: The stored document is the one SLayer 2.x loads
- **WHEN** a datasource setting every new connection field is saved, on each storage backend
- **THEN** its stored document is exactly the 1.x document that SLayer 2.x's compatibility test loads,
  version 2 included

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
set and against the host's trust store otherwise. No datasource setting SHALL turn verification off.

A `connection_string` for these types that connects over TLS SHALL be refused, with a typed SLayer error
naming `tls` and `ca_certificate`, when it disables verification, or when it leaves unset a verification
option that its driver defaults to off (impyla's `verify_cert`). A `connection_string` whose driver verifies by default SHALL be accepted when it sets no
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
- **WHEN** two datasources differ only in their connection URL, and two others have the same URL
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
written. A `schema_name` that names no schema the user can use SHALL fail the connection with a SLayer
client error naming the datasource and `schema_name`, and SHALL leave no connection open. An oracle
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
- **THEN** it fails with a SLayer client error naming the datasource and `schema_name`, and no
  connection stays open

#### Scenario: No schema set
- **WHEN** an oracle datasource sets no `schema_name`
- **THEN** its connections' current schema is the connecting user's own

### Requirement: A file database with no database named is in memory
A `duckdb` or `sqlite` datasource with no `database` and no `connection_string` SHALL connect to an
in-memory database, exactly as one whose `database` is `:memory:` does, and SHALL create no file.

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

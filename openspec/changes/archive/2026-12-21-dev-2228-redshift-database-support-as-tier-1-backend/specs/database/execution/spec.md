## ADDED Requirements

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

## MODIFIED Requirements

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
enforce it. There the client SHALL send no timeout statement and SHALL itself
cancel the statement at the server when the timeout elapses. The call SHALL then
fail with a SLayer client error that names the datasource and the timeout, SHALL
NOT be retried, and SHALL leave its connection usable for the next statement. A
cancel the server does not acknowledge within the datasource's connect limit
SHALL fail the call with the same error and discard the connection. A statement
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

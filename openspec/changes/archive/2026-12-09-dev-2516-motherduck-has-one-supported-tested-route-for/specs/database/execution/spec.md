## ADDED Requirements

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

#### Scenario: The timeout is set once per connection
- **WHEN** three queries with a 120-second timeout run one after another on
  one pooled `postgres`, `mysql` or `snowflake` connection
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
- In-memory SQLite and DuckDB databases SHALL stay writable.
- An engine a caller supplies SHALL NOT be modified.
- Datasources of the other types SHALL get no read-only setting. These are SQL Server, Snowflake,
  BigQuery, Trino, Presto, Athena, Databricks, Spark and Redshift.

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
- **WHEN** engines are built for SQL Server, Snowflake, BigQuery, Trino and Redshift datasources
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

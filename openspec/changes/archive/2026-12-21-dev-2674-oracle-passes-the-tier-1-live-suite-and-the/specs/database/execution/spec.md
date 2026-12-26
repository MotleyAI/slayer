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

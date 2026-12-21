## ADDED Requirements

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

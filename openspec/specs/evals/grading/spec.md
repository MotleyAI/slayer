# evals/grading Specification

## Purpose
Defines how a trial's answer is graded: re-running the agent's declared query, the columns check, data tests, LLM
judges, and how assertion results become the statuses of a trial, a case and an eval.

## Requirements

### Requirement: The declared query is re-run through the query tool
A trial with a declared query SHALL be graded on the result of calling the SLayer MCP `query` tool, on a read-only
server over the run's store, with the declared arguments and the JSON response format. A declared `format` or
`show_sql` SHALL be ignored. A declared `dry_run` or `explain` that is true SHALL fail the trial with the reason that
the declared query does not return rows. A tool error SHALL fail the trial, the error being the trial's
`result_error` and its reason. The tool's response row cap SHALL apply as it does for any caller; a cut response
SHALL be graded as returned and marked as truncated.

The rows the agent reported or saw SHALL NOT be used for grading.

#### Scenario: The result comes from the harness's own call
- **WHEN** an agent declares a query and states rows in its answer that the query does not return
- **THEN** the data tests and judges see the rows the query tool returns for the declared query

#### Scenario: A statement is re-run as a statement
- **WHEN** the declared query is `{"sql": "select count(*) as n from orders"}`
- **THEN** the trial is graded on the result of that SLayer SQL statement

#### Scenario: A declared format is ignored
- **WHEN** the declared query carries `format: markdown`
- **THEN** the trial is graded on the query's rows as for any other declared query

#### Scenario: A declared dry run fails the trial
- **WHEN** the declared query carries `dry_run: true`
- **THEN** the trial fails with the reason that the declared query does not return rows

#### Scenario: A query the tool refuses fails the trial
- **WHEN** the declared query names a dataset that does not exist
- **THEN** the trial fails, and its `result_error` and reason carry the tool's error

#### Scenario: A cut response is graded as returned
- **WHEN** the declared query has no limit and matches 50 rows
- **THEN** the trial is graded on the 20 rows the tool returns and its `result_truncated` is true

#### Scenario: A query with its own limit is graded in full
- **WHEN** the declared query sets `limit: 50` and matches 50 rows
- **THEN** the trial is graded on 50 rows and its `result_truncated` is false

### Requirement: Declared columns must be in the result
When a case declares columns and the trial has a result, each declared column name SHALL match, ignoring case, a
column of the result. A trial with a missing column SHALL fail with the reason naming every missing column, and its
assertions SHALL NOT run. Result columns the case does not declare SHALL be accepted. A result with no rows names no
columns, so the check SHALL pass for it.

#### Scenario: A result with no rows passes the columns check
- **WHEN** a case declares `revenue` and the declared query returns no row
- **THEN** the columns check passes and the assertions run

#### Scenario: All declared columns present
- **WHEN** a case declares `revenue` and the result has the columns `region` and `revenue`
- **THEN** the columns check passes and the assertions run

#### Scenario: Case differences are ignored
- **WHEN** a case declares `Revenue` and the result has the column `revenue`
- **THEN** the columns check passes

#### Scenario: A missing column fails the trial
- **WHEN** a case declares `revenue` and `region` and the result has only `revenue_sum`
- **THEN** the trial fails with a reason naming `revenue` and `region`, and no assertion runs

### Requirement: A data test runs over the result as a table
A `data_test` SHALL run its SQL in a new in-memory DuckDB database holding one table, `result`, with the result's
columns and rows; each column's type SHALL be the one DuckDB infers from the JSON values the query tool returned,
except that a text column whose every non-null value is an ISO 8601 date-time SHALL be a timestamp (with time zone
when the values carry an offset). For
a result with no rows, `result` SHALL be an empty table whose columns are the case's declared columns, as text. The
assertion SHALL pass when the SQL returns no row and fail when it returns any, its message giving the number of rows
returned and the first of them, at most 10. Nothing SHALL be written to the datasource.

A trial with no declared query SHALL fail each of its data tests with the message that the agent gave no query. A
result whose column names repeat, ignoring case, SHALL fail each data test with a message naming the repeated name.
SQL that DuckDB rejects when run SHALL leave the assertion ungraded, its message carrying DuckDB's error.

#### Scenario: A test returning no row passes
- **WHEN** the result is one row with `revenue` 705 and the test is
  `select 1 from result having count(*) <> 1 or abs(max(revenue) - 705) > 0.001`
- **THEN** the assertion passes

#### Scenario: A test returning a row fails
- **WHEN** the result is one row with `revenue` 700 and the same test runs
- **THEN** the assertion fails with a message giving 1 row

#### Scenario: Numbers arrive as numbers
- **WHEN** the result has an integer column and a decimal column
- **THEN** arithmetic on both in the test SQL needs no cast

#### Scenario: Dates and timestamps arrive as dates and timestamps
- **WHEN** the result has a date column and a timestamp column
- **THEN** `result` types them as a date and a timestamp

#### Scenario: Booleans and nulls arrive as themselves
- **WHEN** the result has a boolean column holding true, false and null
- **THEN** `select 1 from result where flag is null` returns one row per null

#### Scenario: A non-finite number arrives as null
- **WHEN** the result has a float column holding NaN
- **THEN** `select 1 from result where x is null` returns a row for it

#### Scenario: An empty result is an empty table
- **WHEN** the declared query returns no row
- **THEN** `select 1 from result having count(*) <> 0` returns no row and the assertion passes

#### Scenario: No query fails the test
- **WHEN** the agent ended with a null query
- **THEN** each data test of the case fails with the message that the agent gave no query

#### Scenario: Repeated column names fail the test
- **WHEN** the result has two columns named `id`
- **THEN** each data test of the case fails with a message naming `id`

#### Scenario: A test reading a column the result lacks is ungraded
- **WHEN** the case declares no columns and the test reads `revenue`, which the result does not have
- **THEN** the assertion is ungraded and its message carries DuckDB's error

### Requirement: An LLM judge grades against its rubric
An `llm_judge` SHALL make one call to its model, at temperature 0 where the model accepts one. The judge SHALL be told
to decide whether the work meets every part of the rubric, to judge only against the rubric, and to reply with only
`{"verdict": "pass" | "fail", "rationale": <one or two sentences>}`. It SHALL be given one JSON object holding the
question, the answer, the declared query, the result (its row count, whether the response was cut, and its rows up to
100) and the trial's tool calls (cut to 32 KiB), followed by the rubric.

The assertion SHALL pass on the verdict `pass` and fail on `fail`, its message being the rationale. A call that
fails, and a reply with no readable verdict, SHALL leave the assertion ungraded.

#### Scenario: A pass verdict passes
- **WHEN** the judge replies `{"verdict": "pass", "rationale": "States the scope."}`
- **THEN** the assertion passes with that rationale as its message

#### Scenario: A fail verdict fails
- **WHEN** the judge replies `{"verdict": "fail", "rationale": "Scope is missing."}`
- **THEN** the assertion fails with that rationale as its message

#### Scenario: A verdict wrapped in text is read
- **WHEN** the judge replies with a sentence followed by the verdict object
- **THEN** the verdict is read from the object

#### Scenario: The judge sees the re-run rows
- **WHEN** a judge grades a trial with a declared query
- **THEN** the object it is given holds the question, the answer, the declared query, the rows the query tool
  returned, the tool calls and, after the object, the rubric

#### Scenario: A judge grades a trial with no query
- **WHEN** the agent ended with a null query
- **THEN** the judge is called with a null query and no result, and its verdict decides the assertion

#### Scenario: A failed call is ungraded
- **WHEN** the judge's model call fails
- **THEN** the assertion is ungraded and its message carries the failure

#### Scenario: An unreadable verdict is ungraded
- **WHEN** the judge replies "Looks fine to me."
- **THEN** the assertion is ungraded

### Requirement: Assertion results decide the trial, the case and the eval
A graded trial SHALL run every assertion of its case. It SHALL be `fail` when any assertion failed, else `error` when
any assertion is ungraded, else `pass`.

A case's result for one agent SHALL be `pass` when the number of its passing trials reaches the minimum pass count;
else `error` when none of its trials is a pass or a fail, or when its passing trials plus its error trials reach the
minimum pass count; else `fail`. Every trial SHALL run, whatever the earlier ones gave.

An eval SHALL be `pass` when every case result of every one of its agents is a pass, `error` when every one is an
error, and `fail` otherwise.

#### Scenario: One failed assertion fails the trial
- **WHEN** a trial's data test fails and its judge passes
- **THEN** the trial is `fail`

#### Scenario: A failure outranks an ungraded assertion
- **WHEN** a trial's data test fails and its judge is ungraded
- **THEN** the trial is `fail`

#### Scenario: An ungraded assertion with no failure is an error
- **WHEN** a trial's data test passes and its judge is ungraded
- **THEN** the trial is `error`

#### Scenario: Enough passes pass the case
- **WHEN** a case with 3 trials and a minimum of 2 has the trials pass, fail, pass
- **THEN** the case result is `pass`

#### Scenario: Too few passes fail the case
- **WHEN** a case with 3 trials and a minimum of 2 has the trials pass, fail, fail
- **THEN** the case result is `fail`

#### Scenario: Errors that could have reached the minimum make an error
- **WHEN** a case with 3 trials and a minimum of 2 has the trials pass, error, fail
- **THEN** the case result is `error`

#### Scenario: Nothing graded is an error
- **WHEN** every trial of a case is an error
- **THEN** the case result is `error`

#### Scenario: All trials run after the minimum is reached
- **WHEN** a case with 3 trials and a minimum of 1 passes its first trial
- **THEN** the other two trials still run

#### Scenario: One failing case result fails the eval
- **WHEN** an eval has two case results, one `pass` and one `fail`
- **THEN** the eval is `fail`

#### Scenario: A pass beside an error fails the eval
- **WHEN** an eval has two case results, one `pass` and one `error`
- **THEN** the eval is `fail`

#### Scenario: All errors make the eval an error
- **WHEN** every case result of an eval is `error`
- **THEN** the eval is `error`

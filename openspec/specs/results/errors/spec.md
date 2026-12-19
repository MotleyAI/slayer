# results/errors Specification

## Purpose
How a SLayer error keeps its type on every surface: the REST body that names its class and attributes, the remote
client that raises it again as that class, and the class-named text MCP and the CLI report.

## Requirements

### Requirement: REST answers a SLayer error with its class
`POST /query` and `POST /sql` SHALL answer a SLayer error with status 400 and the body `{"detail": <message>,
"error": <class name>, "attributes": {…}}`: `detail` the error's message, `error` its class's name, and `attributes`
its public attributes, each written by the shared value codec, a value the codec cannot write as its text; neither its
cause nor its traceback SHALL be sent. The bodies that already have their own shape SHALL keep it: a strict Ossie
refusal (`queries/ossie-l3-binding` › Strict refusals are one typed error on every surface), schema drift (422), an
unknown key in a query object (422) and a database failure (502); a request error raised before the engine runs SHALL
take the SLayer-error body too. A failure that is no SLayer error SHALL keep its current body.

#### Scenario: A statement error
- **WHEN** `{"sql": "SELECT AGG(sal) FROM scott_model.emp"}` and `{"sql": "SELECT FROM WHERE"}` are posted to `/sql`
- **THEN** each is answered 400, the first with `error` `MeasureTypeError` and its `construct` and `clause` in `attributes`, the second with `error` `SlayerSqlSyntaxError` and its `position`, each `detail` the error's message

#### Scenario: A native query error
- **WHEN** a native query naming a dimension no join path reaches is posted to `/query`
- **THEN** it is answered 400 with `detail` the message it carries today and `error` the error's class

#### Scenario: Shaped bodies are kept
- **WHEN** `{"metrics": ["orders.no_such_metric"]}` is posted to `/query?conformance=ossie`, and a query reading a drifted dataset is posted to `/query`
- **THEN** the first keeps its `detail` object with `code` `E_NAME_NOT_FOUND`, and the second its 422 schema-drift body

### Requirement: The remote client raises a SLayer error as its class
A `SlayerClient` over a URL SHALL raise a 400 body naming an `error` as that SLayer error class, with that message and
those attributes, looking the name up among SLayer's own error classes only; a name it does not know SHALL raise a
`SlayerError` with the message. A strict Ossie refusal SHALL keep being raised as an `OssieQueryError` with its code.

#### Scenario: Every SLayer SQL error round-trips
- **WHEN** a statement raising each SLayer SQL error class (`SlayerSqlSyntaxError`, `SlayerSqlParameterError`, `SlayerSqlRelationError`, `SlayerSqlColumnError`, `MeasureTypeError`, `OssieL2RefusalError`, `SlayerSqlOptionError`, `SlayerSqlValueError`, `UnsupportedSlayerSqlError`, `SetOperationError`, `GroupingSetError`, `SubqueryShapeError`, `SubqueryCardinalityError`) runs on a client over the server's URL
- **THEN** each raises its class with the message and attributes the client over the storage raises

#### Scenario: An unknown class
- **WHEN** a server answers 400 with `error` `NoSuchError`
- **THEN** the client raises a `SlayerError` with the body's `detail` as its message

#### Scenario: A native query error over HTTP
- **WHEN** `query` runs on a client over the server's URL with a native query naming a dimension no join path reaches
- **THEN** it raises the error class the client over the storage raises

### Requirement: MCP and the CLI report a SLayer error by its class
MCP SHALL report a SLayer error as the tool error whose text starts with `<class name>: `, and the CLI as its one
error line `Error: <class name>: …` (`cli/commands` › CLI errors are one line on stderr), for a native query and a
statement alike.

#### Scenario: A statement error on MCP and the CLI
- **WHEN** `SELECT AGG(sal) FROM scott_model.emp` runs through MCP's `query` as `sql` and through `slayer query --sql`
- **THEN** the tool error starts `MeasureTypeError: ` and the CLI line starts `Error: MeasureTypeError: `

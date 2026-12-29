# cli/compile Specification

## Purpose
`slayer compile` turns Ossie semantic-model documents and one query into SQL for a Tier-1 database, with no store and
no connection, on the base install.

## Requirements

### Requirement: slayer compile takes models, a target and one query
`slayer compile` SHALL take one or more `--model <document>` arguments, each an Ossie semantic-model document in YAML
or JSON read from a file, or `-` for standard input, read as one stream that MAY hold several YAML documents separated
by `---`. A model split across files (Ossie's multi-file models) SHALL be given by its model document alone: its
dataset documents SHALL be read from that document's own folder, as `slayer import-osi` reads them, wherever the
command runs from. The command SHALL write nothing beside the files it reads. It SHALL take exactly one target,
`--dialect <type>` or `--datasource <file>`, and exactly one query, `--json` (a JSON query: the query's text,
`@<file>`, or `-`) or `--sql` (a SLayer SQL statement: its text, `@<file>`, or `-`). At most one argument SHALL read
standard input. Each document SHALL load as `slayer import-osi` loads it, under its own name, into one scratch
datasource whose name SLayer mints and no output names; a document the import refuses SHALL fail the command with the
import's reasons, naming the document by the path given, or, for one read from standard input, as standard input,
with its position in the stream when the stream holds several. A command without a model, with both or neither
target, with both or neither query, with two arguments reading standard input, or with a flag of the other query form
(`--result-binding` with `--sql`, `--parameters` with `--json`) SHALL be refused naming the arguments, before any
document is read.

#### Scenario: A Layer 3 query compiles
- **WHEN** `slayer compile --model retail_model.ossie.yaml --dialect snowflake --json '{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}'` runs
- **THEN** it prints the query's Snowflake SQL on stdout and exits 0

#### Scenario: A Layer 2 statement compiles from each source
- **WHEN** `slayer compile --model scott_model.ossie.yaml --dialect bigquery --sql "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno"` runs, then the same with the statement as `--sql @stmt.sql`, then piped to `--sql -`
- **THEN** each prints the same BigQuery SQL

#### Scenario: Several documents, one from standard input
- **WHEN** two documents are piped as one `---`-separated stream to `--model -`, a third is given as a file, and the query reads datasets of all three
- **THEN** the SQL reads all three documents' datasets

#### Scenario: Two arguments reading standard input
- **WHEN** `slayer compile --model - --dialect duckdb --sql -` runs
- **THEN** it exits 1 with one stderr line naming `--model` and `--sql`, and reads nothing

#### Scenario: Both or neither target, both or neither query
- **WHEN** `slayer compile` runs with both `--dialect` and `--datasource`, then with neither, then with both `--json` and `--sql`, then with neither
- **THEN** each exits non-zero naming the two arguments, and no document is read

#### Scenario: A document the import refuses
- **WHEN** a `--model` document is not a valid Ossie document
- **THEN** the command exits 1 with the import's reasons on stderr and prints no SQL

#### Scenario: A refused document is named as the user gave it
- **WHEN** a `--model` file `models/bad.ossie.yaml` is refused, and then the second of two documents piped to `--model -` is refused
- **THEN** the first error names `models/bad.ossie.yaml`, the second names standard input and the second document, and neither names a file the command created

#### Scenario: A split model compiles from its main file
- **WHEN** a model's datasets are dataset documents referenced from its model document, and only the model document is given as `--model`, from a working directory other than its folder
- **THEN** the command prints the SQL a flat copy of the model gives, and the model's folder is unchanged

#### Scenario: A split model on standard input
- **WHEN** a model document whose datasets are references to dataset documents is piped to `--model -`
- **THEN** the command exits 1 naming standard input and each reference it cannot read, and prints no SQL

#### Scenario: Two models referencing one dataset document
- **WHEN** two `--model` documents in one folder both reference the same dataset document
- **THEN** the command refuses or loads them exactly as `slayer import-osi` given both documents does

#### Scenario: The stand-in datasource stays out of sight
- **WHEN** a model declares a dataset or a model named `compile`, and a query reads it
- **THEN** the command compiles it as it compiles any other name, and no output names the scratch datasource

### Requirement: compile's dialects are the Tier-1 datasource types
`--dialect` SHALL accept every Tier-1 datasource type (SQLite, DuckDB, PostgreSQL, MySQL, MariaDB, ClickHouse, SQL
Server, Trino, Presto, Snowflake, BigQuery, MotherDuck, Spark, Oracle and Redshift) by each name and alias its datasources take, and SHALL
refuse any other value naming the accepted types. The accepted set SHALL be the datasource types marked Tier-1, so a
type promoted to Tier-1 is accepted with no change to the command.

#### Scenario: Every Tier-1 type and its aliases
- **WHEN** `slayer compile` runs one query with each Tier-1 type and each of its datasource-type aliases as `--dialect`
- **THEN** each prints SQL, an alias printing the same SQL as its type

#### Scenario: A Tier-2 type is refused
- **WHEN** `slayer compile` runs with `--dialect databricks`
- **THEN** it exits non-zero naming the accepted types, and prints no SQL

### Requirement: compile takes a datasource document as its target
`--datasource <file>` SHALL read a datasource document (YAML or JSON) as a YAML store reads its datasources. Its type
SHALL be a Tier-1 type, else it SHALL be refused naming the accepted types. The SQL SHALL be compiled for that
datasource, its SQL-affecting settings (such as `time_zone` and `granularities`) applying as on a stored datasource.
Without `--connect` the document's connection fields SHALL NOT be read and a document giving only `type` SHALL be
accepted. With `--connect` (refused without `--datasource`), the compile SHALL read the database exactly as
`slayer query --dry-run` does on a store holding that datasource, and SHALL execute no query; its SQL SHALL equal
that dry run's. With `--connect`, the datasource type's driver SHALL be checked before any `${…}` in the document is
resolved, so a missing driver fails the command whether or not those environment variables are set; when the
connection URL cannot be built without resolving them, the driver SHALL be checked once they are resolved. A
`--connect` whose datasource type's driver is not installed SHALL fail with `MissingDriverError` naming the extra to
install, as `uvx --from 'motley-slayer[<extra>]' slayer compile …` when a SLayer extra installs that driver. Every
message about the datasource SHALL name it by the `--datasource` file as given.

#### Scenario: A datasource's time zone applies
- **WHEN** a query reading a DateTime field compiles with `--datasource` naming a document of type `postgres` with `time_zone: Europe/Berlin`, and again with `--dialect postgres`
- **THEN** the two SQL texts differ as a stored datasource with and without that time zone makes them differ

#### Scenario: A type-only datasource document
- **WHEN** `--datasource` names a document holding only `type: presto`
- **THEN** the command prints Presto SQL

#### Scenario: --connect types an untyped field live
- **WHEN** a model with an untyped field over a DuckDB file compiles with `--datasource` naming that DuckDB datasource and `--connect`
- **THEN** it prints the SQL `slayer query --dry-run` prints on a store holding that datasource, with no untyped-field warning

#### Scenario: --connect without its driver
- **WHEN** `--connect` runs with a `--datasource warehouse.yaml` of type `snowflake` whose `password` is `${SNOWFLAKE_PASSWORD}`, where the Snowflake extra is not installed, once with `SNOWFLAKE_PASSWORD` unset and once with it set
- **THEN** each exits 1 with one stderr line, a `MissingDriverError` naming `warehouse.yaml` with the suggestion `uvx --from 'motley-slayer[snowflake]' slayer compile …`

#### Scenario: A variable in the connection string
- **WHEN** `--connect` runs with a datasource document whose `connection_string` holds `${…}` in its credentials, where the driver is not installed and the variable is unset
- **THEN** it fails with `MissingDriverError`, not an unresolved-variable error

#### Scenario: An unresolved variable names the file
- **WHEN** `--connect` runs with `--datasource warehouse.yaml`, its driver installed, and a variable it reads unset
- **THEN** it exits 1 with one stderr line naming `--datasource warehouse.yaml` and the variable

#### Scenario: Other surfaces keep their driver hint
- **WHEN** `slayer query` reaches a stored datasource whose driver is not installed
- **THEN** its `MissingDriverError` keeps the suggestion it gives without this change

#### Scenario: --connect without a datasource
- **WHEN** `slayer compile --dialect duckdb --connect …` runs
- **THEN** it exits non-zero naming `--connect` and `--datasource`

### Requirement: An offline compile opens nothing
Without `--connect`, `slayer compile` SHALL open no store but its own scratch store, removed when the command ends,
SHALL write nothing to the configured storage, SHALL open no network connection and no database, SHALL read no
credentials, and SHALL import no database driver. It SHALL work on an install of the base package with no extras,
for every Tier-1 dialect.

#### Scenario: No connection across the corpus
- **WHEN** every vendored Ossie Layer 2 and Layer 3 case compiles on every Tier-1 dialect
- **THEN** no connection URL is built, no socket is opened, and the configured storage is unchanged

#### Scenario: The base install
- **WHEN** `slayer compile` runs on every Tier-1 dialect with every optional dependency of the package unimportable, on a Layer 2 and a Layer 3 query and on a model with an untyped field
- **THEN** each prints SQL

### Requirement: compile prints the SQL slayer query's dry run prints
For every model, query, target and input flag, the SQL `slayer compile` prints SHALL equal the SQL
`slayer query --dry-run` prints for the same query and input flags through a store holding the same documents and a
datasource of the target type whose database cannot be reached; a query that dry run refuses SHALL be refused by
`compile` with the same error. Under each conformance, every vendored Ossie Layer 2 and Layer 3 query case SHALL
compile on every Tier-1 dialect to its declared outcome: SQL, or its declared error.

#### Scenario: The vendored corpus on every dialect
- **WHEN** every vendored wide-table case runs through `slayer compile --json` with its result binding, and every vendored query case through `slayer compile --sql`, on every Tier-1 dialect, under `--conformance slayer` and `--conformance ossie`
- **THEN** each prints the SQL that dry run prints, or fails with the error that dry run raises, and each case's outcome is its declared one

### Requirement: An offline compile assumes an unknown server
Without `--connect`, where the SQL for a database depends on its server version, `slayer compile` SHALL render what
that database's unknown server gets, and a construct the server must be shown to support SHALL be refused as it is
on an unknown server.

#### Scenario: A time of day on ClickHouse
- **WHEN** `slayer compile --dialect clickhouse --sql "SELECT ename FROM scott_model.emp WHERE TIME '10:00:00' < TIME '11:00:00'"` runs, and the same filter runs as a Layer 3 query under `--conformance ossie`
- **THEN** the first exits 1 with one stderr line starting `Error: ServerVersionError: ` naming ClickHouse 25.6, and the second with one line starting `OssieQueryError: E_UNSUPPORTED_QUERY`

### Requirement: An untyped field compiles as an unknown type, with a warning
Without `--connect`, a field without a declared `datatype` that the query reads SHALL compile as a field of unknown
type, as on a database that cannot be reached; a query the unknown type refuses SHALL be refused. The compile SHALL
print one warning line on stderr naming every such field the query reads and saying a connected run may type them and
render different SQL. A compile reading no untyped field SHALL print no such warning.

#### Scenario: A model omitting a datatype
- **WHEN** a query compiles over a model one of whose read fields declares no `datatype`
- **THEN** stdout holds the SQL and stderr one warning line naming that field

#### Scenario: Every field typed
- **WHEN** a query compiles over a model whose fields all declare a `datatype`
- **THEN** stderr holds no untyped-field warning

### Requirement: compile's conformance, inputs and output
`slayer compile` SHALL accept `--conformance` (`slayer`, the default, or `ossie`), `--result-binding` (with `--json`),
`--parameters` (with `--sql`), `--variables` and `--variables-json`, each as `slayer query` accepts it. It SHALL print
the SQL alone on stdout and every advisory on stderr, each as one line (cli/commands › The CLI prints each warning
once). A refusal SHALL print as the command's one error line (cli/commands › CLI errors are one line on stderr), a
strict refusal starting `OssieQueryError: <code>`, with exit status 1; an argument the parser refuses SHALL exit 2.
Under `--conformance ossie` a query SHALL read one `--model` document's model (queries/ossie-l3-binding › Errors are
Ossie's, in Ossie's order), and a strict refusal SHALL name that model by its `name`; under `slayer` a query MAY read
the datasets of several `--model` documents. The command SHALL take part in usage reporting as every `slayer` command
does, as a dry run.

#### Scenario: A strict refusal
- **WHEN** `slayer compile --model retail_model.ossie.yaml --dialect duckdb --conformance ossie --json '{"dimensions": ["nope.x"]}'` runs
- **THEN** it exits 1 with one stderr line starting `OssieQueryError: E_NAME_NOT_FOUND`, and stdout is empty

#### Scenario: A strict refusal names the user's model
- **WHEN** `slayer compile --model shop.ossie.yaml --dialect duckdb --conformance ossie --json '{"dimensions": ["customers.country"]}'` runs on a model named `shop` whose `customers` has no `country`
- **THEN** the error says `'customers.country' names no field or metric of the model 'shop'`

#### Scenario: Several models, one per strict query
- **WHEN** `shop.ossie.yaml` (model `shop`, holding `orders`) and `extra.ossie.yaml` (model `extra`, holding `refunds`) are both given, and `{"metrics": ["refunds.no_such_metric"]}`, then `{"metrics": ["orders.revenue", "refunds.refund_count"]}`, run under `--conformance ossie`, and the second again without it
- **THEN** the first fails with `E_NAME_NOT_FOUND` naming the model `extra`, the second fails with `E_NAME_NOT_FOUND` naming the models `extra` and `shop`, and without `--conformance ossie` the second prints SQL

#### Scenario: A time-zone warning prints once
- **WHEN** `slayer compile --dialect snowflake` compiles a query reading a DateTime field with no source time zone under a query `time_zone`
- **THEN** stderr carries the time-zone warning exactly once, as one line starting `warning: `

#### Scenario: The default conformance compiles a native query
- **WHEN** a JSON query with a `population` and a transform compiles without `--conformance`
- **THEN** it prints the SQL; with `--conformance ossie` it is refused with `E_INVALID_QUERY`

#### Scenario: Result binding admits duplicate output names
- **WHEN** the vendored case `e29_json_name_collision` compiles under `--conformance ossie` with `--result-binding sql`, and again with the default binding
- **THEN** the first prints SQL and the second is refused with `E_NAME_COLLISION`

#### Scenario: Parameters and variables
- **WHEN** a statement with `$1` compiles with `--parameters '[10]'`, and a native query reading `{s}` compiles with `--variables s=1500`
- **THEN** each prints SQL holding the bound value; the statement without `--parameters` is refused before any SQL is printed

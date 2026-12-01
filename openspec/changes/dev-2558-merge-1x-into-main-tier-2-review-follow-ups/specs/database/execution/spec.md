## ADDED Requirements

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

## MODIFIED Requirements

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

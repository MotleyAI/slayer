## ADDED Requirements

### Requirement: Databricks, Oracle, Athena, Presto and Spark connect from typed fields
A datasource of type `databricks`, `oracle`, `athena`, `presto` or `spark` with no `connection_string`
SHALL connect from its fields alone. `schema_name` SHALL be the default namespace on all five. Each
type SHALL read these fields and no other connection field:

- `databricks`: `host` and `http_path` (required); `port`, `catalog`, `schema_name`; and exactly one
  sign-in, either `password` (a personal access token) or `client_id` with `client_secret`.
- `oracle`: `host`, `username`, `password` and exactly one of `service_name` and `sid` (required);
  `port`, `tls`, `ca_certificate`. The connection SHALL need no Oracle client library.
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
a URL; `connect_timeout` and `ca_certificate` SHALL still apply; and only the refusals that the other
requirements of this capability state for a URL SHALL apply.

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
- **WHEN** an oracle datasource with `connect_timeout: 3` connects to an address that never answers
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
an irreversible digest.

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

### Requirement: Presto ingestion keeps column types
Ingesting a presto datasource SHALL type each column from the catalog's own type name, within the
datasource's catalog and schema.

#### Scenario: Bounded strings, decimals and arrays are typed
- **WHEN** a presto table with a `varchar(25)`, a `decimal(12,2)` and an `array(bigint)` column is
  ingested
- **THEN** the columns are typed as a string, an exact number and a list of integers

## MODIFIED Requirements

### Requirement: A connection URL that names no driver uses the type's default driver
For a datasource type that declares a default driver (postgres/postgresql: psycopg; mysql/mariadb:
pymysql; clickhouse: http; sqlserver/mssql/tsql: pyodbc; oracle: oracledb; athena: rest), a connection URL — the datasource's
`connection_string`, or the URL built from its structured fields — whose backend is one the type
serves (postgres/postgresql: `postgresql`; mysql/mariadb: `mysql` and `mariadb`; clickhouse:
`clickhouse`; sqlserver/mssql/tsql: `mssql`; oracle: `oracle`; athena: `awsathena`) and which names no driver SHALL connect with the type's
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

#### Scenario: Bare Oracle and Athena URLs use their default driver
- **WHEN** an oracle datasource's `connection_string` is `oracle://u:p@h:1521/?service_name=s`, or an
  athena datasource's is
  `awsathena://K:S@athena.us-east-1.amazonaws.com:443/d?s3_staging_dir=s3%3A%2F%2Fb%2F`
- **THEN** they connect as `oracle+oracledb://u:p@h:1521/?service_name=s` and
  `awsathena+rest://K:S@athena.us-east-1.amazonaws.com:443/d?s3_staging_dir=s3%3A%2F%2Fb%2F`
  respectively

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
  athena, presto, spark);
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
  snowflake, bigquery, trino, databricks, oracle, athena, presto and spark is not importable and an
  engine is built for that type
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
- **WHEN** a redshift datasource is used and its SQLAlchemy dialect plugin is not installed
- **THEN** a missing-driver error names the `redshift` scheme, tells the user to install it, and
  points to the datasource documentation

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

These guarantees SHALL hold:
- on the synchronous and asynchronous paths;
- on engines a dialect builds itself;
- on every new pooled connection, including after a reconnect;
- for statements and metadata reads alike.

None of these mechanisms SHALL add a request per statement, save the read-only start of a
transaction on an Oracle server without a session read-only mode; a Postgres transaction's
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

# storage/datasource-references Specification

## Purpose
How a datasource's `${NAME}` environment references are stored, handed out, saved, resolved to connect and shown, so
that no read-modify-save writes a secret to disk and no reader needs the variables unless it connects.

## Requirements

### Requirement: A stored datasource is handed out as stored
Every bundled storage backend's `get_datasource` SHALL return the stored datasource, upgraded in memory, with every
`${NAME}` reference as stored. It SHALL NOT read the environment, and SHALL NOT fail because a referenced variable is
unset.

#### Scenario: A reference survives the read
- **WHEN** a datasource stored with `password: ${PW}` is read with `PW` set, on YAML and on SQLite storage
- **THEN** its `password` is `${PW}`

#### Scenario: An unset variable does not fail the read
- **WHEN** a datasource stored with `host: ${UNSET_HOST}` is read with `UNSET_HOST` unset
- **THEN** the read returns it, with `host: ${UNSET_HOST}`

### Requirement: Saving stores every value as given
`save_datasource` SHALL store each value as given. A datasource read, edited and saved again SHALL keep every
reference it was read with, on every bundled backend and through every surface that edits a stored datasource: MCP
`edit_datasource`, and the description an ingestion fills in (CLI `slayer ingest` and `datasources create --ingest`,
REST `POST /ingest`, MCP `ingest_datasource` and `create_datasource` with ingestion). A value the caller sets, a literal
or another reference, SHALL be stored as set.

#### Scenario: A description edit keeps the password reference
- **WHEN** a datasource stored with `password: ${PW}` has only its description changed through MCP `edit_datasource`,
  with `PW` set, on YAML and on SQLite storage
- **THEN** the stored datasource has the new description and `password: ${PW}`, and the variable's value is stored
  nowhere

#### Scenario: An ingestion's description keeps the references
- **WHEN** ingesting a datasource stored with `password: ${PW}` and no description fills in the schema's description,
  through the CLI, REST and MCP
- **THEN** the stored datasource has that description and `password: ${PW}`

#### Scenario: A new password is saved
- **WHEN** a datasource stored with `password: ${PW}` is read, its password set to `new-secret`, and saved
- **THEN** the stored password is `new-secret`

#### Scenario: Another reference is saved
- **WHEN** a datasource stored with `password: ${PW}` is read, its password set to `${OTHER_PW}`, and saved
- **THEN** the stored password is `${OTHER_PW}`

### Requirement: A resolved copy is refused on save
A datasource produced by resolving references that substituted at least one SHALL be refused by `save_datasource`
with a typed SLayer error naming the datasource and saying to save the stored datasource instead, and nothing SHALL be
stored. The refusal SHALL hold for every copy made of that datasource and for every edit of it. A resolved datasource
that substituted nothing, and a datasource built from values, SHALL save as any datasource does.

#### Scenario: A client's datasource is refused
- **WHEN** the datasource of a client built for a datasource stored with `password: ${PW}` is saved, with `PW` set
- **THEN** the save is refused naming the datasource, and the stored datasource is unchanged

#### Scenario: An edited copy is refused
- **WHEN** that resolved datasource is copied with a new description, or has its description assigned, and is saved
- **THEN** the save is refused the same way

#### Scenario: Nothing substituted
- **WHEN** a datasource with no reference is resolved and saved
- **THEN** it is saved

#### Scenario: An edited handout is not a resolved copy
- **WHEN** a datasource read from storage has its description assigned and is saved
- **THEN** it is saved

### Requirement: References are resolved only where a connection is made
A datasource's references SHALL be resolved from the environment only where a connection to its database is made:
when the engine builds or looks up the client for a datasource, when a database client is built directly, and when a
database engine is built for a datasource. The resolved settings SHALL be every top-level text setting except `name`,
`type` and `description`. A client SHALL hold the resolved datasource, and a client factory SHALL receive it.
Everything that connects, names the connection's default schema or catalog, or keys a cache by the connection's
identity SHALL read resolved values, so a reference in `schema_name`, `database` or `catalog` names the schema or
catalog its variable holds. Setting a variable to a new value SHALL give the datasource a new client, as it does when
the stored value changes. Resolving a datasource that holds no reference SHALL change nothing.

#### Scenario: The connection uses the variable
- **WHEN** a datasource stored with `database: ${DB_PATH}` is queried, with `DB_PATH` naming a database file
- **THEN** the query runs against that file

#### Scenario: A schema reference names the variable's schema
- **WHEN** a datasource stored with `schema_name: ${SCHEMA}` is ingested, queried under a session policy that checks a
  column, and checked for drift, with `SCHEMA` naming an existing schema
- **THEN** each of them reads that schema, and none reads a schema named `${SCHEMA}`

#### Scenario: A new value gives a new client
- **WHEN** a datasource stored with `database: ${DB_PATH}` is queried, `DB_PATH` is changed to another file, and it is
  queried again
- **THEN** the second query runs against the second file

#### Scenario: A client factory receives resolved settings
- **WHEN** an engine with a client factory builds the client for a datasource stored with `password: ${PW}`
- **THEN** the factory receives the datasource with the variable's value as its password

#### Scenario: The description is not resolved
- **WHEN** a datasource stored with `description: "Reads ${HOME}"` is read, searched and inspected, and its client is
  built
- **THEN** every one of them has the description `Reads ${HOME}`

### Requirement: An unset variable fails where a connection is made
Where a connection is made, a datasource referencing an unset variable SHALL fail with a typed SLayer error naming the
datasource and every unset variable, before any of its fields is checked and before any connection is attempted. REST
`POST /ingest` SHALL answer it with 422; MCP `describe_datasource` SHALL report it as a failed connection with that
message; `slayer datasources test` SHALL report it as failed and exit non-zero; `slayer compile --connect` SHALL name
its `--datasource` file and the variables.

#### Scenario: A query names the missing variable
- **WHEN** a datasource stored with `password: ${UNSET_PW}` is queried with `UNSET_PW` unset
- **THEN** the query fails with an error naming the datasource and `UNSET_PW`, and no connection is attempted

#### Scenario: Describe reports a failed connection
- **WHEN** MCP `describe_datasource` is called for that datasource
- **THEN** it reports the connection as failed with that message, and shows the datasource's other details

#### Scenario: Ingest over REST
- **WHEN** REST `POST /ingest` is called for that datasource
- **THEN** it answers 422 with a detail naming the datasource and `UNSET_PW`

### Requirement: A datasource that fails to load breaks no listing or search
A datasource that cannot be used, because its variables are unset or because its stored document fails to load,
SHALL NOT fail any listing or search. Datasource listings SHALL list it by name as failing to load: REST
`GET /datasources` as `{"name": …, "error": "invalid config"}` when its document fails to load, MCP `list_datasources`
and `inspect` as they list an invalid config today, `slayer datasources list` as its name with an error in place of
its type. A datasource whose only problem is an unset variable SHALL load and be listed with its type. REST
`GET /datasources/{name}` and `slayer datasources show` SHALL show a datasource whose variables are unset. REST
`GET /datasets`, MCP `datasets_summary`, search (MCP `search`, `slayer search`) and help topics SHALL succeed and SHALL
answer for every other datasource as when the failing one is absent. `slayer storage upgrade` SHALL NOT report a
datasource as not upgraded because its variables are unset.

#### Scenario: Listing with an unset variable
- **WHEN** a store holds a datasource whose `password: ${UNSET_PW}` is unset and another datasource
- **THEN** REST `GET /datasources`, MCP `list_datasources` and `slayer datasources list` list both with their types,
  and REST `GET /datasources/{name}` and `slayer datasources show` show the first

#### Scenario: Search with an unset variable
- **WHEN** a store holds a datasource whose `password: ${UNSET_PW}` is unset, with a described dataset, and another
  datasource
- **THEN** MCP `search` and `slayer search` succeed and find the described dataset

#### Scenario: Listing and search with a datasource that fails to load
- **WHEN** a store holds a datasource document that fails to load and a valid datasource with datasets
- **THEN** REST `GET /datasources` lists the first as `{"name": …, "error": "invalid config"}` and the second with its
  type; REST `GET /datasets`, MCP `datasets_summary`, MCP `search` and `slayer search` succeed and answer for the
  valid datasource as when the first is absent

### Requirement: A datasource's name and type refuse references
A datasource's `name` and `type` SHALL refuse a value holding `${…}`, when the datasource is built and when either is
assigned, with a typed error naming the field. A stored datasource whose `name` or `type` holds one SHALL fail to load
with an invalid-config error naming the field.

#### Scenario: A referenced type is refused
- **WHEN** a datasource is created with `type: ${DB_TYPE}`
- **THEN** it is refused, naming `type`, and nothing is stored

#### Scenario: A stored referenced name fails to load
- **WHEN** a stored datasource document has `name: ${DS_NAME}`
- **THEN** reading it fails with an invalid-config error naming `name`

### Requirement: Secrets are shown by one rule
A datasource's secret fields SHALL be `password`, `connection_string`, `credentials_json`, `oauth_credentials_json`,
`client_secret` and `ca_certificate`, declared once. REST `GET /datasources/{name}` and `slayer datasources show`
SHALL show a secret field whose whole value is one `${NAME}` reference as stored, and SHALL mask every other value of
a secret field: REST with `***`, the CLI with `********`. Every other field SHALL be shown as stored.

#### Scenario: A referenced password is shown
- **WHEN** a datasource stored with `password: ${PW}` is shown over REST and by the CLI
- **THEN** both show `password: ${PW}`, and neither shows the variable's value

#### Scenario: Literal secrets are masked
- **WHEN** a datasource with a literal value in each secret field is shown over REST and by the CLI
- **THEN** every secret field is masked, with `***` over REST and `********` by the CLI

#### Scenario: A value mixing a reference with text is masked
- **WHEN** a datasource stored with `connection_string: postgresql://u:${PW}@h/db` is shown over REST and by the CLI
- **THEN** its connection string is masked

## Why

`get_datasource` hands out a datasource with its `${VAR}` references already resolved, so every read-modify-save writes
the secret to disk: one `edit_datasource` call that changes only the description stores the plain password, and so does
the description an ingestion fills in. The same resolved handout makes every reader need the variables: listing,
search and REST `GET /datasets` fail when one datasource's variable is unset. Behind both: one object is both the
stored document and the connection settings.

## What Changes

- **BREAKING** (Python library): `get_datasource` returns the stored datasource with its `${NAME}` references intact,
  on every bundled backend; it never reads the environment and never fails because a variable is unset. A caller that
  read a resolved value from it reads it from the client's datasource instead.
- Saving stores every value as given, so a get → edit → save round trip keeps every reference on disk; saving a copy
  that resolution produced (one that substituted a reference) is refused with a typed error.
- References are resolved only where a connection is made: the engine's client construction point, a directly built
  `DatabaseClient`, and the engine factory. The client's datasource is the resolved copy; every reader that connects,
  names the connection's default schema or catalog, or keys a cache by connection identity reads resolved values. An
  unset variable fails there, naming the datasource and the variables, before any field check.
- Save-time connection checks count a value holding `${…}` as given and defer every check of its form to connect, so
  a `${URL}` connection string saves on every type (it fails today on presto, oracle, redshift, athena, motherduck and
  spark).
- **BREAKING**: `name` and `type` refuse `${…}`; a stored datasource holding one fails to load, alone.
- A datasource that fails to load never breaks a listing or a search: it is reported as failed in listings and
  skipped in search, and every other datasource works.
- `description` is never resolved.
- The secret fields are declared once on the model; REST `GET /datasources/{name}` and `slayer datasources show` show
  a secret whose whole value is one `${NAME}` as written, mask every other value, and now mask `client_secret`,
  `oauth_credentials_json` and `ca_certificate` too.
- Docs: `docs/configuration/datasources.md` (what is kept, when variables are read), `docs/configuration/storage-in-python.md`
  (the backend contract), the REST reference.

## Capabilities

### New Capabilities

- `storage/datasource-references`: stored datasources keep their `${NAME}` references; resolution only to connect;
  the resolved-copy refusal; `name`/`type` refusing references; load-failure isolation in listings and search; how
  secrets are shown.

### Modified Capabilities

- `database/execution`: connection fields checked at save and at connect — a reference counts as given at save, its
  form is checked at connect, and an unset variable is reported before any field check.

## Impact

- `slayer/core/models.py` (`DatasourceConfig`: resolution, the resolved-copy record, the `name`/`type` refusal, the
  secret-field declaration), `slayer/storage/base.py` (`save_datasource`), `slayer/storage/yaml_storage.py` and
  `slayer/storage/sqlite_storage.py` (`get_datasource`).
- `slayer/engine/query_engine.py` (client construction, connection identity, column and catalog checks),
  `slayer/database/client.py`, `slayer/database/engine_factory.py`, the dialects' save-time checks
  (`slayer/sql/dialects/`), `slayer/live_schema/` (ingestion scope, schema description, drift, type refinement).
- Surfaces: `slayer/mcp/server.py`, `slayer/api/server.py`, `slayer/cli.py`, `slayer/search/`, `slayer/inspect/`.
- Custom storage backends whose `get_datasource` resolves references must stop doing so: their edits are refused.
- REST and CLI output for referenced secrets shows the reference instead of the mask.

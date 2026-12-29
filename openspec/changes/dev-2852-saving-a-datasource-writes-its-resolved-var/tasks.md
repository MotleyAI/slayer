## 1. Tests first (pr-tests)

- [ ] 1.1 `storage/datasource-references` "A stored datasource is handed out as stored": the read keeps the reference,
  and an unset variable doesn't fail the read. Parametrize over YAML and SQLite storage. Verify: the tests fail on main.
- [ ] 1.2 "Saving stores every value as given":
  - the MCP `edit_datasource` description edit, and the ingestion description fill through the CLI (`slayer ingest`),
    REST `POST /ingest` and MCP `ingest_datasource`, each asserting the file / row still holds `${PW}` and nowhere
    holds its value;
  - a new literal password and another reference are both stored as set.

  YAML and SQLite. Verify: the round-trip tests fail on main.
- [ ] 1.3 "A resolved copy is refused on save":
  - a client's datasource is refused;
  - copies made by `model_copy(update=…)` and by attribute assignment are refused;
  - a resolved datasource that substituted nothing saves;
  - a handout with an assigned description saves and never gains the record.

  Verify: the tests fail on main.
- [ ] 1.4 "References are resolved only where a connection is made":
  - a sqlite or duckdb `database: ${DB_PATH}` query reads the file;
  - changing `DB_PATH` gives a new client;
  - a client factory receives the resolved password;
  - `schema_name: ${SCHEMA}` on an in-process database: ingestion scans that schema, the policy column check finds the
    column, and drift reads that schema;
  - the description is not resolved in reads, search, inspect or `client.datasource`;
  - `_ds_fingerprint`, `_client_identity` and the drift snapshot key equal those of the literal-valued datasource.

  Verify: the tests fail on main where behaviour changes.
- [ ] 1.5 "An unset variable fails where a connection is made":
  - a query names the datasource and the variable, and no connection is attempted;
  - MCP `describe_datasource` reports a failed connection with the message and the other details;
  - REST `POST /ingest` answers 422 (keep `tests/test_api_server.py:253` passing unchanged);
  - `slayer datasources test` fails non-zero;
  - `slayer compile --connect` names the `--datasource` file (keep `tests/test_cli_compile_models.py:303` passing).
- [ ] 1.6 "A datasource that fails to load breaks no listing or search":
  - a store with an unset-variable datasource plus a valid one, through REST `GET /datasources`,
    `GET /datasources/{name}` and `GET /datasets`, MCP `list_datasources`, `datasets_summary`, `search` and `inspect`,
    `slayer datasources list`, `datasources show` and `slayer search`, and help topics;
  - the same store with an invalid datasource document in place of the unset-variable one;
  - `slayer storage upgrade` with an unset variable doesn't report the datasource as not upgraded.

  Verify: the tests fail on main.
- [ ] 1.7 "A datasource's name and type refuse references": construction, assignment, and a stored document failing
  with "invalid config" naming the field. Verify: the tests fail on main.
- [ ] 1.8 "Secrets are shown by one rule": REST and CLI cover all six secret fields as literals, a whole-value
  reference, and a mixed value. Keep `tests/test_api_server.py:201` and `tests/test_cli.py:84` passing unchanged.
  Verify: the new cases fail on main.
- [ ] 1.9 `database/execution` connection-field check, one test per value-form check found at save:
  - URL parsing in `check_connection_fields` of presto, oracle, redshift, athena, motherduck and spark;
  - spark's `require_choice` on `transport` and `auth_mechanism`;
  - motherduck's `region` pattern;
  - any further value-form check found in `slayer/sql/dialects/*/check_connection_fields`, `sql/dialects/base.py`
    and `connection_policy.check_transaction_pooler`.

  For each: the reference saves, the malformed literal is still refused, and the malformed resolved value is refused
  at connect with the same error. Add "a reference counts as set" (databricks `http_path: ${…}`) and "an unset
  variable is reported before the field rules". Verify: the save tests fail on main.
- [ ] 1.10 Align the three approved tests (design decision 6):
  - `tests/test_storage.py:387` and `tests/test_yaml_storage_cache.py:658` now assert that the read keeps the
    reference and connecting raises the unresolved-variable error;
  - `tests/test_yaml_storage_cache.py:645` keeps "invalid config", drops its `setenv` and comment, and asserts the
    error names `name`.
- [ ] 1.11 Law test: resolution (`DatasourceConfig.resolve_env_vars`, or whatever the resolver is called) is called
  only from the engine's client construction point, `DatabaseClient`, `engine_factory`, and `compile --connect`'s
  datasource read. Verify: it fails on main, which calls it from the storage backends.

## 2. Model (`slayer/core/models.py`)

- [ ] 2.1 The resolver:
  - resolves every top-level text setting except `name`, `type` and `description`;
  - records the references it substituted in a private attribute, carried by `model_copy` and `AtomicAssignment`;
  - is a no-op on a datasource holding no reference, or already resolved;
  - raises the typed unresolved-variable error naming the datasource and every unset variable.

  Verify: tests 1.3 and 1.4.
- [ ] 2.2 `name` and `type` refuse a value holding `${…}` on construction and assignment, with a typed error naming
  the field. Verify: test 1.7.
- [ ] 2.3 Declare the secret fields once on the model, with one display function for whole-value references versus
  masks, taking the surface's mask text. Verify: test 1.8.

## 3. Storage

- [ ] 3.1 `YAMLStorage.get_datasource` and `SQLiteStorage.get_datasource` return the stored datasource unresolved.
  The YAML cache keeps caching that object, and each read still hands out a fresh copy. Verify: test 1.1 and
  `tests/test_yaml_storage_cache.py`.
- [ ] 3.2 `StorageBackend.save_datasource` refuses a datasource carrying the resolved-copy record, before any other
  check, with a typed error naming the datasource. Verify: test 1.3.
- [ ] 3.3 Save-time connection checks: at save, a value holding `${…}` counts as set and skips every check of its
  form. One shared predicate is used by every dialect's `check_connection_fields` and by `connection_policy`. At
  connect, the same checks run on the resolved datasource. Verify: test 1.9.

## 4. Resolution points and readers

- [ ] 4.1 `SlayerQueryEngine.client_for` resolves before computing the client key and before calling the factory.
  `_client_identity`, `_client_key`, `_ds_fingerprint` and every other connection-identity key take the resolved
  datasource through one engine helper. Verify: test 1.4.
- [ ] 4.2 `DatabaseClient` resolves once when it is built, and `client.datasource` is the resolved copy.
  `engine_factory.get_engine` / `invalidate_engine` resolve too. Verify: tests 1.4 and 1.5, and
  `tests/test_sql_client_contract.py`.
- [ ] 4.3 The engine's schema and catalog readers (`_own_catalog`, `_column_present`) and `live_schema`'s readers read
  resolved values from the client's datasource. That covers ingestion scope (`ingestion.py` ~1188), schema description
  (~1024), drift (`schema_drift.py` ~1853, ~2181, ~2504), type refinement (`type_refinement.py` ~122) and
  `schema_scope.py` ~300. The ingestion description fill keeps reading and saving the stored datasource. Verify:
  test 1.4.

## 5. Surfaces

- [ ] 5.1 MCP: `describe_datasource` reports an unresolved variable as a failed connection with the message. Drop the
  "storage resolves" re-read comments in `create_datasource` (`mcp/server.py` ~1928) and in the CLI's
  `_create_ingest_and_report` (`cli.py` ~3944). Verify: test 1.5.
- [ ] 5.2 REST:
  - `GET /datasources` isolates a datasource that fails to load, as `{"name": …, "error": "invalid config"}`;
  - `GET /datasources/{name}` uses the shared secret display;
  - `GET /datasets` skips a failing datasource's built-in datasets;
  - update the `/ingest` comment about `get_datasource` resolving.

  Verify: tests 1.5, 1.6 and 1.8.
- [ ] 5.3 CLI:
  - `datasources list` prints a failing datasource with an error in place of its type;
  - `datasources show` uses the shared secret display;
  - `_stored_datasource` resolves for `--connect` only, keeping its file-named error.

  Verify: tests 1.5, 1.6 and 1.8.
- [ ] 5.4 Search and inspect: the search graph (`search/graph.py` ~458), the search service (~599, ~1548),
  `storage/base.py` `live_entity` (~4376), MCP `datasets_summary` and inspect skip or mark a datasource that fails to
  load, and answer for every other one. Verify: test 1.6.

## 6. Docs

- [ ] 6.1 `docs/configuration/datasources.md`, "Keep secrets out of the file":
  - the variable is read when SLayer connects;
  - saving, editing and ingesting keep the reference;
  - `name` and `type` can't use one;
  - `show` / `GET` display a reference and mask literal secrets.

  Verify: `poetry run pytest tests/test_docs_guards.py`.
- [ ] 6.2 `docs/configuration/storage-in-python.md`, backend contract: `get_datasource` returns the stored datasource
  with references unresolved, and saving a resolved copy is refused. Verify: docs guards.
- [ ] 6.3 The REST reference for `GET /datasources` and `GET /datasources/{name}`: the error entry, and the masking
  rule. Verify: docs guards.

## 7. Gates

- [ ] 7.1 Run the local test scope (`la-affected-tests --base main`, plus storage, MCP, REST, CLI, ingestion and
  dialect connection tests), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors),
  `poetry run la-arch-check`, and `openspec validate dev-2852-saving-a-datasource-writes-its-resolved-var --strict`.
  Verify: all green.

## Why

`main` holds `1.x` up to `c31edf674`. `1.x` has since gained PR 712 (DEV-2545, seven Tier-2 review follow-ups) and
PR 708 (1.10.0), ending at `d2dedcf16`. DEV-2545 landed on `1.x` only, so `main` lacks every one of its behaviours.
This merge makes git see `1.x` as merged and gives `main` those behaviours in `main`'s own layout.

## What Changes

- `origin/1.x` is merged into `main`. `slayer/sql/{client,engine_factory,errors}.py` stay moved-module stubs; DEV-2545's
  changes to them are ported into `slayer/database/`. The dialects stay in `slayer/sql/dialects/`.
- A refused connection on a `databricks`, `oracle`, `athena`, `presto` or `spark` datasource is retried within the
  connect limit, decided by one function on the typed failure, never its message; a connection that failed never ran
  its statement, so it is retried for a write too.
- An `oracle` datasource reads `schema_name` and makes it each connection's current schema; a schema that cannot be
  used fails with the typed connection-field error (`DatasourceFieldError`) naming `schema_name`.
- A `duckdb` or `sqlite` datasource with no `database` is in memory instead of being refused as a missing file
  `None`; two in-memory DuckDB datasources with different names no longer share a database.
- `ca_certificate` on a `databricks` or `athena` datasource is refused with a `connection_string` too.
- The engine cache key holds the connection URL only as a digest.
- The Presto family reads a table's declared types from that table's catalog.
- Docs: `docs/configuration/datasources.md` takes 1.x's wording in `main`'s structure; `CONTRIBUTING.md` merges as is.
  `pyproject.toml` and `docs/reference/opentelemetry.md` keep `main`'s version.
- The archived DEV-2545 change arrives as history; `openspec/forward-merge-ledger.yaml` records the two requirements
  `main` words differently.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `database/execution`: three requirements added (connect retries, Oracle current schema, file databases in memory)
  and five modified (Tier-2 typed fields, connection-field checks, bounded connecting, engine cache key, Presto column
  types).

## Impact

- Code: `slayer/database/{client,engine_factory,errors}.py`; `slayer/sql/dialects/{base,connection,duckdb,oracle,
  sqlite,trino}.py`; `slayer/engine/query_engine.py` (docstring).
- Tests: `tests/test_oracle_schema_name.py`, `tests/test_file_database_in_memory.py` (new); additions to
  `tests/test_tier2_typed_connections.py`, `tests/test_tier2_connection_checks.py`,
  `tests/dialects/test_tier2_connection_facts.py`, `tests/test_engine_factory.py`, `tests/test_query_cache.py`,
  `tests/test_seeded_exec_engine.py`, `tests/integration/test_integration_oracle.py`,
  `tests/integration/test_integration_presto.py`.
- Docs: `docs/configuration/datasources.md`, `CONTRIBUTING.md`.
- Specs: `openspec/specs/database/execution/spec.md` (at archive), `openspec/forward-merge-ledger.yaml`.
- Architecture: no harness changes; no dialect imports `slayer.database`.

## Why

Review of the Tier-2 backport to 1.x (DEV-2520) found seven places where the Databricks, Oracle, Athena,
Presto and Spark connection work does not do what its spec and docs say, or does it for one case only
(DEV-2545). They are fixed on `1.x` first; a separate change carries them to 2.0.

## What Changes

- **Connect retries.** A statement on the five types whose connection is refused or reset is retried as
  on every other type (3 attempts, waits of 1 s and 2 s), but never starts a retry after the connect
  limit, and never retries an attempt that timed out. Today it makes one attempt.
- **Presto cross-catalog types.** The Presto family reads a table's declared types from the table's own
  catalog, so a table outside the connection's catalog keeps its exact-numeric and array types.
- **No database named.** A `duckdb` or `sqlite` datasource with no `database` and no
  `connection_string` connects in memory. Today it opens a file named `None`.
- **Oracle `schema_name`.** A typed Oracle datasource reads `schema_name` and makes it each
  connection's current schema. Today the field is refused.
- **`ca_certificate` on Databricks and Athena.** The spec and docs say it applies to Oracle, Presto and
  Spark only, and it is refused on Databricks and Athena with a `connection_string` as it already is
  without one. **BREAKING** for a stored Databricks or Athena datasource that sets both a
  `connection_string` and a `ca_certificate`: the field did nothing and must now be removed.
- **Cache-key secrecy.** The engine cache key holds the connection URL only as a digest.
- **Tests and docs.** The silent-Oracle-host test stops depending on a routable-nowhere address;
  `CONTRIBUTING.md` lists Oracle, Presto and Spark and says how their workflows run.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `sql/execution`: connect retries on the five types; Oracle `schema_name`; in-memory default for
  `duckdb` and `sqlite`; `ca_certificate` scope and refusal; the cache key's URL leg; Presto-family
  declared types across catalogs.

## Impact

- Code: `slayer/sql/client.py` (retry decision), `slayer/sql/engine_factory.py` (connect-failure
  listener, cache key), `slayer/sql/errors.py`, `slayer/sql/dialects/` (`base`, `trino`, `presto`,
  `oracle`, `duckdb`, `sqlite`, `connection`).
- Docs: `docs/configuration/datasources.md`, `CONTRIBUTING.md`.
- Tests: `tests/test_tier2_*.py`, `tests/dialects/test_tier2_connection_facts.py`,
  `tests/test_engine_factory.py`, the Oracle and Presto integration files.
- No dependency, storage-format or architecture-model change.

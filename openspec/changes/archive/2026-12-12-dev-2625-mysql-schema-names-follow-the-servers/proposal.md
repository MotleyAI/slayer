## Why

SLayer decides whether two names are the same catalog, schema or table by comparing them exactly, while many databases compare names without case: MySQL with `lower_case_table_names` 1 or 2, SQLite, DuckDB, Trino, SQL Server under a case-insensitive collation, Snowflake with `QUOTED_IDENTIFIERS_IGNORE_CASE` on, and BigQuery datasets created `is_case_insensitive`. Where the two disagree the drift check reports a working model as deleted (so `--force-clean` deletes it, even a `sql_table` SLayer's own ingest just wrote), one schema requested in two spellings is ingested twice, and MySQL's own `sys` is ingested when requested as `SYS`.

## What Changes

- Each connection reports how its database compares names (its name equality), read live where it depends on a server setting; every place SLayer compares live names — ingest scope, the other-schemas hint, the system-schema check, schema drift, re-ingest matching, foreign-key binding, schema existence checks — compares by it.
- A requested or persisted spelling the database compares equal to a listed schema is ingested as that schema, and its tables' `sql_table`s name the listed spelling.
- The SQL client contract gains a read reporting the name equality; a client without it compares names exactly, as before.
- On a database that compares names exactly, behaviour is unchanged.

## Capabilities

### New Capabilities

### Modified Capabilities
- `models/table-names`: live names compare by the database's own name equality.
- `models/schema-drift`: spellings the database compares equal resolve to the same live table.
- `models/ingest-scope`: a system schema is matched by the database's name equality, so MySQL's `SYS` on a case-insensitive server is skipped.
- `database/client-contract`: the client reports the database's name equality.

## Impact

- `slayer/live_schema/schema_scope.py`, `schema_drift.py`, `ingestion.py`: identity keys, system-schema and system-catalog checks, sanitized-name matching, qualifier repair and FK binding move onto the connection's name equality.
- `slayer/sql/dialects/`: a name-equality hook per dialect (static, or read live on MySQL, SQL Server, Snowflake and BigQuery); `schema_names.same_live_name` retired; Oracle's and the base schema-existence checks compare by the equality.
- `slayer/database/client.py`, `conformance.py`: the new client read, its delegation and its conformance check.
- `architecture/system.arc42.md` §3.15 and `tests/test_law_one_schema_identity.py`.
- Docs: `docs/database-support.md`, `docs/configuration/sql-clients.md`, `docs/concepts/ingestion.md`.

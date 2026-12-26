## Why

Oracle and Snowflake read `$` as part of an unquoted name, and SQLAlchemy reports such a name folded (`ORDERS$HIST` as `orders$hist`). SLayer's shared plain-identifier rule does not let `$` into a plain name, so it reads the reported name exactly and stores `sales."orders$hist"` — a table that does not exist; schema names (`SYS$UMF`) read the same wrong way.

## What Changes

- What a database reads unquoted becomes one dialect fact, read by SLayer's one reader of live names and its one writer of stored names; the hand-kept copies that disagreed with it go.
- On Oracle and Snowflake a table or schema name holding `$` is stored unquoted as the database folds it (`sales.orders$hist`), and a persisted `schema_name` holding `$` sets the connection's current schema to that schema.
- On Oracle a name starting with `_`, which Oracle reads only quoted, is stored quoted (`sales."_X"`); today it is written unquoted and fails every query.
- Every name SLayer builds from a typed or stored spelling reads back, as a live name, as the name SLayer's identifier rule reads it.

## Capabilities

### New Capabilities

### Modified Capabilities
- `models/table-names`: "Every writer stores a table name that reads back as its live table" defines a plain identifier per database and reads every reported live name by it; "A typed or persisted schema spelling reads with SLayer's identifier rule" covers a persisted schema holding `$`.

## Impact

- `slayer/sql/dialects/` (`base.py`, `schema_names.py`, `oracle.py`, `snowflake.py`), `slayer/sql/naming.py`, `slayer/live_schema/schema_scope.py`, `slayer/importers/physical.py`, `slayer/importers/column_types.py`.
- `docs/database-support.md`.
- Stored spellings change only for new ingests of affected names; a re-ingest keeps a stored spelling naming the same table.

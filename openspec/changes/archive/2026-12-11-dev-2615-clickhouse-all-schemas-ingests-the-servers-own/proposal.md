## Why

On ClickHouse, `slayer ingest --all-schemas` (and `all_schemas=True`) ingests the server's own `system` database: about 150 bookkeeping tables become datasets, each also logging a lost key read. The cause is structural: SLayer keeps one global, case-insensitive list of system-schema names for every database. ClickHouse's `system` cannot join that list without hiding a Postgres user schema named `system`. The same list already hides user schemas named `mysql` or `sys` on Postgres, skips a ClickHouse user database `System`, and misses Oracle's maintained users, which `--all-schemas` ingests today.

## What Changes

- Each database declares its own system schemas as a dialect fact, matched the way that database resolves the name: exactly as stored, except names the database reserves in every case. The global list is removed.
- ClickHouse declares `system`, `information_schema` and `INFORMATION_SCHEMA`; `--all-schemas` no longer ingests them and drift never reads them. A user database `System` or `"system.x"` is ingested.
- Oracle's schema listing leaves out every Oracle-maintained user, and `SYS` / `SYSTEM` are skipped by name.
- A user schema named like another database's system schema (`mysql`, `sys`, `system` on Postgres) is ingested.

## Capabilities

### New Capabilities
- `models/ingest-scope`: which of a database's schemas ingestion and the drift check ever read — a database's own system schemas never.

### Modified Capabilities

## Impact

- `slayer/sql/dialects/`: a system-schema fact on `SqlDialect`, declared per dialect; Oracle's schema listing.
- `slayer/live_schema/schema_scope.py`, `slayer/live_schema/schema_drift.py`: one dialect-aware system-schema matcher.
- `docs/concepts/ingestion.md`: `--all-schemas` wording.
- No arc42 or LikeC4 change: the change brings the code in line with `python.sql` principle 2 (dialect quirks live only in `dialects/`). The new capability sits under the existing cross-cutting `models` spec mapping.

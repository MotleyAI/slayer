## Why

On Pagila (Postgres), a newcomer's ingest made 56 datasets for `payment` and its partitions; the parent had no
relationships because the FKs sat on 6 old partitions only. The agent's first revenue question could not join
payments to rentals, and search ranked partitions above the parent.

## What Changes

- Postgres lists each partition's parent (`ObjectListing.partition_parents`, read from `pg_inherits`).
- Ingestion hides partitions as internals (`partition of <parent>`) and lifts their FKs to the root parent.

## Capabilities

### Modified Capabilities
- `models/fk-ingestion`: new requirement "Partitions are hidden and lend their FKs to the parent".

## Impact

- `slayer/sql/dialects/reflection.py` (`ObjectListing`), `slayer/sql/dialects/postgres.py`,
  `slayer/live_schema/ingestion.py` (`IngestableObject.partition_of`, `_with_partition_relationships`).
- Docs: `docs/concepts/ingestion.md`.

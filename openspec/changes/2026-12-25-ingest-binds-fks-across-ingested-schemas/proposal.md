## Why

A newcomer run (Dec 2026) ingested `--schema a,b` on Postgres and lost every FK between the two schemas without a
word: queries across them then failed with "hop does not resolve". A self FK (`employees.manager_id`) was dropped
silently too.

## What Changes

- An FK between two schemas ingested in the same pass becomes a relationship.
- FKs that become no relationship (target schema outside the pass, self FK) are listed in the ingest result
  (`skipped_foreign_keys`) and printed by the CLI and MCP ingest, each with a remedy.

## Capabilities

### Modified Capabilities
- `models/fk-ingestion`: "FK cycles ingest verbatim" — cross-schema joins within one pass; skipped FKs reported.

## Impact

- `slayer/live_schema/ingestion.py` (`_fk_groups`, `_generate_relationships`, `ForeignTarget`, `SkippedForeignKey`,
  CLI renderer), `slayer/live_schema/schema_drift.py` (`IdempotentIngestResult.skipped_foreign_keys`),
  `slayer/mcp/server.py`.
- Docs: `docs/concepts/ingestion.md`.

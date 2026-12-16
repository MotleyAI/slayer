## Why

Mode B reads `ARRAY_AGG(DISTINCT x)` as SLayer's `collect(x)`, which drops NULL inputs, returns `[]` for no input rows and sorts. SQL's `ARRAY_AGG` keeps a NULL element, returns NULL for no input rows and leaves the order unspecified. So an Ossie document, an `ANSI_SQL` entry or a native expression written in SQL silently answers differently from SQL. The stored format is frozen in the upcoming release (DEV-2452), so this is the last release in which the reading can change without a later migration.

## What Changes

- **BREAKING (fresh input only):** `ARRAY_AGG([DISTINCT] x [ORDER BY …])` becomes a built-in aggregation with SQL's meaning in every Mode B position: native expressions and queries, a document's `sql` / `OSSIE_SQL_2026` text, and `ANSI_SQL` entries. NULL inputs are kept as elements, zero input rows give NULL, duplicates are kept unless `DISTINCT` is written, and the order is as written (unspecified without `ORDER BY`). `array_agg(distinct x)` no longer spells `collect(x)`.
- Plain `ARRAY_AGG(x)` and an in-call `ORDER BY` are accepted (both are refused today). A model's own aggregation named `array_agg` keeps answering in its model.
- It runs natively on DuckDB, Postgres, Trino and Presto, and through a rewrite on Snowflake. **BREAKING:** it fails at plan time on ClickHouse, BigQuery and every database without lists, with a typed error that suggests `collect(x)`.
- Strict conformance (`ossie-l2`, `ossie-l3`) refuses every `ARRAY_AGG` form.
- Importers map a source's `ARRAY_AGG` forms to this aggregate, instead of approximating them with `collect` or dropping them.
- Export writes an expression holding `ARRAY_AGG` as one `ANSI_SQL` entry, never as portable `sql` or a datasource-dialect entry.
- Stored definitions keep their meaning. Every `ARRAY_AGG(DISTINCT x)` stored before the change reads as `collect(x)`:
  - native datasets, saved queries and memories are rewritten by versioned migrations;
  - Ossie documents keep their core text, and the reading is held in each entity's `SLAYER` entry, gated per datasource;
  - `slayer storage upgrade`, or the first write to the datasource's documents, persists the upgrade.
- `collect` is unchanged.

## Capabilities

### New Capabilities
- `aggregations/array-agg`: the `ARRAY_AGG` built-in aggregation — SQL's value, in-call ordering, FILTER, typing, list use, database support, refusals, a model's own `array_agg`, strict conformance.

### Modified Capabilities
- `aggregations/functional-form`: `array_agg(distinct x)` is no longer a spelling of `collect(x)`.
- `aggregations/distinct-and-percentiles`: `ARRAY_AGG`'s DISTINCT and in-call `ORDER BY` join the accepted spellings.
- `models/semantic-model-documents`: `ARRAY_AGG(DISTINCT x)` leaves the list of constructs keeping their 1.x conversion meaning; a document's `ARRAY_AGG` has SQL's meaning.
- `models/stored-upgrade`: stored `ARRAY_AGG(DISTINCT x)` keeps `collect`'s meaning through the upgrade.
- `importers/meaning-preservation`: `ARRAY_AGG` forms import as the SQL aggregate.
- `importers/osi-export`: `ARRAY_AGG` exports as an `ANSI_SQL` entry.

## Impact

- Code:
  - `slayer/core/syntax.py`: the grammar, `AggCall` ordering, and the DISTINCT table.
  - `slayer/core/ossie_conformance.py`.
  - The aggregation registries and typing in `slayer/core/` (enums, keys, models).
  - `slayer/sql/render/aggregates.py`, `slayer/sql/generator.py` (FILTER lowering), and `slayer/sql/dialects/*` (a new `build_array_agg` hook).
  - `slayer/importers/aggregates.py`.
  - `slayer/storage/` (migrations, the datasource-gated document upgrade, the `SLAYER` overrides in `document_mapping.py`, and the export in `ossie_render.py`).
- Stored data: new `SlayerModel` / `SlayerQuery` / `Memory` versions, and a `DatasourceConfig` version step. This ships in the same release as DEV-2452's stored-format migration.
- Docs:
  - `docs/osi/osi_import.md` and `docs/osi/osi_export.md`.
  - The aggregation and list-function concept pages.
- Release note: the meaning change for fresh text, and the ClickHouse / BigQuery refusal.

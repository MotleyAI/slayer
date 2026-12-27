## Why

A field whose source column is not a plain identifier reads its column right in some positions and wrong in others
(DEV-2227). On main 8a23f576a an ingested `"Unit Price"` groups as `t."Unit Price"` but its sum fails to parse
(`SUM(Unit Price)`); `"a-b"` sums as `a - b`; a `"` in a column name fails every query on its dataset; a Snowflake or
Oracle `A$B` sums right but groups and filters as the lower-case `"a$b"`; a column named with a dot is dropped by
ingestion without a word; and a stored `a-b` column field is written as Ossie `sql: a-b`, which another Ossie reader
takes as a subtraction. The cause is one rule — a field with no expression reads the source column of its own name —
implemented about ten times by splicing the name into SQL text, and writers that spell a live column as raw text.

## What Changes

- One spelling of the column a field reads: the field's name as an identifier, quoted unless it is a plain identifier
  of the database, a folded plain name read as the name the database holds — the rule a stored table name already
  follows. Every position (dimension, aggregation argument, filter, relationship key, time dimension, derived
  reference, type probe, display) reads the field's column by it, so all positions read one column.
- Ingestion stores a field named after its live column with no expression wherever that name reads exactly the
  column, else with the column's quoted spelling; importers' physical readers spell their column the same way.
- Ingestion keeps a column whose name holds a dot as a field of that name (queried `t."tax.rate"`); a BigQuery STRUCT
  subfield is still not a field.
- A column field is stored with its Ossie `sql` in Ossie's spelling of its column (`'"a-b"'`, `'"Unit Price"'`), and
  that spelling loads as no expression; files written by earlier releases load and query correctly with no migration.
- Schema drift and re-ingest compare each field's column by its name and exactness, so a quoted column and its folded
  twin stay distinct.
- A guard test fails on any production fallback from a field's definition text to its name spliced as SQL.
- Field names keep the live column name: no renaming to plain identifiers.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `models/field-expressions`: adds "A field reads its own column the same way in every position" and "Every writer
  stores a field that reads back as its live column".
- `models/stored-format`: adds "A column field is stored in Ossie's spelling".
- `models/schema-drift`: adds "Drift compares a field's column by its name and exactness".

## Impact

- `slayer/core/models.py` (`DatasetField`: the one accessor for the text a field runs, dialect taken by a type-only
  import), `slayer/core/syntax.py` (the identifier text, per the one Mode-B writer).
- Every `definition_sql or name` fallback: `slayer/sql/generator.py`, `slayer/sql/field_expansion.py`,
  `slayer/engine/query_engine.py`, `slayer/engine/unknown_types.py`, `slayer/inspect/dataset_render.py`,
  `slayer/dbt/converter.py`, `slayer/ir/planned.py`.
- Writers: `slayer/live_schema/ingestion.py` (`_fields_to_dataset`, `_case_free_new_fields`, the dotted-name filter),
  `slayer/importers/physical.py`, `slayer/cube/converter.py`, `slayer/storage/document_mapping.py`,
  `slayer/storage/ossie_render.py`; loader `named_as_unset`.
- `slayer/live_schema/schema_drift.py` and the additive merge in `slayer/live_schema/ingestion.py`.
- BigQuery reflection (`slayer/sql/dialects/bigquery.py` or the reflection layer) to tell a STRUCT subfield from a
  dotted column.
- `docs/concepts/ingestion.md` (Worth knowing).
- No architecture model or arc42 change.

## Why

A query-backed dataset can attach `meta` to an output column only by declaring a field under the column's own name
(`month = month`). Done to a key column, that drops the dataset's key, so no composite can stand on it, and a dataset
whose key spans every column can annotate no field at all (DEV-2981, blocking DEV-2959).

The key is one symptom. Storage already reads `x = x` as the column itself (`models/stored-format` › A column field is
stored in Ossie's spelling), while the engine reads it as a derived field until the first load. The column then also
loses its type, its inherited description and label and its place in the field list, and the next edit discards the
annotation, because every re-save keeps only fields with an expression.

## What Changes

- A declared field of a query-backed dataset whose expression is its own output column is an **annotation** of that
  column: the column keeps its type, time role, inherited attributes, place and every key it is part of, and gains
  the attributes its author wrote.
- An annotation carries the attributes SLayer does not generate for an output column (`meta`, `ai_context`,
  `group_labels`, `default_aggregation`, `default_time_granularity`, `allowed_aggregations`, `not_null`,
  `nonportable_extensions`). One setting a generated attribute is refused when saved, naming it.
- Every save keeps annotations: a plain save, an edit, a changed backing query, a composite's reading. A backing
  query that drops an annotated column is refused, naming the column.
- A field with no expression that carries an annotation is accepted as that annotation; one that carries none is
  refused as today.
- A declared field over a key column with any other expression, or with a `filter`, still drops the key.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `models/field-expressions`: a query-backed dataset's own-name declaration annotates the output column; which
  attributes it may carry; annotations are kept by every save.
- `models/save-validation`: a key over an annotated column is one the backing query determines.

## Impact

- `slayer/core/models.py` (the kinds of a query-backed dataset's fields), `slayer/engine/query_engine.py` (save),
  `slayer/ir/source_bundle.py` (the dataset a stage is read as), `slayer/mcp/server.py`, `slayer/engine/slayer_sql.py`
  and `slayer/engine/composite_reading.py` (the doors that carry a query-backed dataset's own fields).
- `docs/concepts/datasets.md`.
- No stored-format, payload-version or migration change. No `architecture/` change.

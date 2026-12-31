## Why

A query-backed dataset's `fields` are a cache of its final stage's output columns, never a declaration. A composite
dataset is read as a query-backed dataset, so its own fields cannot be fields of that reading: a composite-only
respeller pastes their text into every query, filter and metric that reads them, and a relationship keyed on an own
field is refused at save. The same gap leaves a field that reads a query-backed dataset across a relationship
unresolvable (DEV-2386).

## What Changes

- A query-backed dataset declares derived fields: row-level expressions over its output columns, its own fields and
  its to-one relationships, validated, typed and read like any dataset's fields. Output columns stay generated.
- A field definition that reads a query-backed dataset across a relationship resolves (closes DEV-2386).
- A `{var}` placeholder in any dataset's portable field expression binds as a saved metric's does: the query's
  variables, then the declaring dataset's own defaults.
- A composite's reading is an ordinary query-backed dataset: its own and flattened fields are derived fields, its
  filters dataset filters, its metrics dataset metrics. A read through a composite is checked against its boundary
  and read as written; nothing is respelled.
- A composite field that reads only the composite's rows is a column of them, so it may key a relationship from or
  onto the composite. A key that reads across a member stays refused.
- **BREAKING** (deprecated input only): a bare own field under a composite population (`plan`) is named
  `customer.plan` and warns, as every other bare field does; it was named `plan`, silently.
- Two composites that default one variable differently each bind their own default; the variable was left undefined.
- A composite's own field holding a `{var}` with no default saves, as its metrics and filters do; it was refused.
- Removed: `_Respeller.own_field` and its result-key mapping, `_Reduction.expanded`, `own_field_expressions`,
  the per-row-definition filter rewriters, and `SlayerQuery.definition_variables`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `models/field-expressions`: a query-backed dataset declares derived fields.
- `models/join-keys`: a query-backed dataset's key is judged as any dataset's.
- `models/composite-datasets`: which fields are columns of a composite's rows; the save refusal for a relationship
  key follows it; variables in own fields.
- `queries/composite-datasets`: a read through a composite is checked and read as written; own fields as keys, in
  filters and across nested composites.
- `queries/query-backed-inline`: a field definition reading a query-backed dataset is a read of it.
- `queries/variables`: a field's portable expression binds variables.

## Impact

- `slayer/core/models.py` (query-backed field validation, `awaits_fields`), `slayer/core/composite.py`
  (`Resolution`'s row columns), `slayer/core/query.py` (`definition_variables` removed).
- `slayer/engine/`: `composite_reading.py`, `composite_queries.py`, `definitions.py`, `query_engine.py` (save, cache
  population, variable layers), `plan.py`, `bundle_builder.py`, `population/stage_reading.py`, `field_dependency.py`.
- `slayer/ir/source_bundle.py` (`dataset_from_stage_schema`).
- Readers of a query-backed dataset's `fields`: Ossie rendering, search index, type refinement, schema drift,
  inspect, the SQL catalog, GraphQL.
- Docs: composite datasets, datasets, variables, the datasets help topic, MCP / REST / client reference.
- No stored-format, payload-version or schema-version change. No `architecture/` change.

## Why

A query response's metric labels ignore the saved metric's `label` and take the aggregated field's label whatever the
aggregation is (`count(id)` is labelled "Order ID"), and two result columns that compute one value share one label. A
client building charts from SLayer (axes, legends) shows wrong names. The same cause reaches dimension labels, the
descriptions a query-backed model exposes, and declared datatypes: each result column's metadata is held on the slot
of its value, which several columns can share, and a coercing datatype is stored as metadata instead of being part of
the value.

## What Changes

- A metric column's label is the query entry's `label`, else the saved metric's `label`, else — only for an aggregate
  over a field whose aggregation returns one of the field's own values (`min`, `max`, `first`, `last`,
  `percentile_disc`) — the field's label, else none. **BREAKING** for clients reading the old field-label fallback
  (`count(id)`, `sum(x)` lose their inherited label).
- A column's description follows the same order: a query metric entry's `description` (dropped today) and a saved
  metric's `description` are honoured; a metric inherits the field's description only under the observed-value rule.
- Every result column keeps its own label and description, also when it shares a value with another column — metrics
  and dimensions alike. The response `attributes` and a stage's schema (a query-backed model's fields, a later stage)
  read the same per-column metadata.
- A declared datatype that coerces the value makes the column the cast of that value, interned on its own: two
  entries over one formula with different coercing types return two columns, each cast once to its type.
- A saved-metric reference listed twice without an alias merges like an identical formula, instead of failing with a
  stage-field flatten collision; entries merging into one column are compared on their resolved metadata, and the
  conflict error's remedy names `alias`.

## Capabilities

### New Capabilities
- `queries/column-metadata`: per-result-column labels and descriptions (precedence, observed-value inheritance, one
  resolution read by the response and stage schemas) and coercing declared datatypes as distinct values.

### Modified Capabilities
- `queries/saved-measures`: "Naming and metadata of dotted references" — a saved metric's `label` and `description`
  are inherited with the same precedence as its `datatype`.
- `queries/measure-naming`: "Colliding derived keys fail loudly" — a repeated saved-metric reference merges like an
  identical formula; merging compares resolved metadata; the remedy names `alias`.

## Impact

- `slayer/engine/bind_inputs.py` (column metadata resolution, coercion binding, dedupe), `slayer/engine/key_metadata.py`
  (description inheritance), `slayer/engine/compile/projection.py` (per-column projection records, interning),
  `slayer/ir/planned.py` (projection shape, slot cast), `slayer/engine/response_meta.py` (reads per-column metadata),
  `slayer/engine/compile/stages.py` (stage schema fields), `slayer/sql/naming.py` / generator (alias per column).
- Response `attributes` labels change for unlabelled metrics; query-backed model field labels and descriptions change
  accordingly.
- Docs: `docs/concepts/terminology.md`, `docs/concepts/queries.md`.

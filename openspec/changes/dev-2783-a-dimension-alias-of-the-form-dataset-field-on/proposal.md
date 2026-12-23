## Why

A dimension that reads one field loses its alias when the alias is the reference's parts joined by `_`:
`{"field": "orders.id", "alias": "orders_id"}` returns `orders.id`, and as a stage its field is `id`, so a later
stage's `s.orders_id` fails. An alias a query writes must name its column whatever it spells. The rule that drops it
is a 1.x holdover: a 1.x computed dimension's auto-filled `name` was read as "unnamed", and 2.0 carried that test into
`alias`, where every reader re-applies it although a 2.x `{field, alias}` entry can never hold a 1.x auto-name.

## What Changes

- A dimension's `alias` always names its result column and stage field, `<dataset>_<field>`, a root-relative leaf and
  a joined route's parts joined by `_` included. **BREAKING** for fresh input that wrote such an alias and relied on
  it being ignored.
- The 1.x meaning is settled once, where 1.x data enters: the deprecated `{expression, name}` dimension spelling whose
  `name` is its reference's parts joined by `_` reads as the unaliased reference, as today.
- Stored documents keep their meaning: a stored-only migration (`SlayerQuery` v26, `SlayerModel` v37, `Memory` v20)
  drops such an alias from stored dimension entries outside a joined population, silently; a load never writes.
- One code path: the joined-population special case and the legacy-reference no-op-alias handling are removed.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/computed-dimensions`: "A named computed dimension keys by its name" — an alias names its column whatever it
  spells; a 1.x name equal to its reference's parts joined by `_` (deprecated spelling, or stored before this change)
  is no chosen name.

## Impact

- `slayer/core/query.py` (`QueryDimension.is_computed`), `slayer/core/vocabulary.py` (`dimension_entry`).
- `slayer/engine/bind_inputs.py` (`_declared_dimension`), `slayer/engine/legacy_references.py` (`_noop_alias`).
- `slayer/storage/migrations.py` and a new stored-only migration module; `slayer/storage/derived_names_migration.py`
  reads a stored stage at its own step's version.
- No API shape change; result keys change for fresh queries that wrote such an alias.

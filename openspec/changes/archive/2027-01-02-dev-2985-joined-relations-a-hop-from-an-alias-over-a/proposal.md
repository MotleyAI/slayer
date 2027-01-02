## Why

Over a joined population, a reference that leaves an alias over a stored relationship fails to bind when the
relationship reaches a query-backed dataset (`o.tier_at_sale.tier`), and so does the same hop written as an `unnest`
operand. The same reference works over a plain population, and over the joined population when the target is a table
(DEV-2985).

## What Changes

- A path from an alias of a joined population may reach, cross or start from a relationship of a query-backed dataset:
  as a dimension, a filter, an aggregation's source, a longer path, a relationship the query-backed dataset declares,
  a conditioned or interval relationship, and an alias a raw-row stage carries. It returns what it returns when that
  dataset is a table holding the same rows.
- An `unnest` operand's relationship path may reach or cross a query-backed dataset.
- A query-backed dataset that no reference of the query walks is still not read.
- A hop no relationship continues past an alias is refused naming the alias (`o`) as the path's start, as a
  dimension, a filter and an aggregation's source alike, never the relation SLayer minted.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/joined-relations`: *References into a joined relation* and *An unnest operand reads a path's rows per row
  of an earlier alias* cover a relationship reaching a query-backed dataset, and the refusal of a path no relationship
  continues.

## Impact

- `slayer/engine/plan.py` (the stage planner's attempt loop and its joined-relation step), `slayer/engine/joined.py`
  (the joined relation's build), `slayer/engine/binding.py` (the refusal of an unresolvable hop).
- No API, storage or SQL-shape change for queries that work today. No new import edge; no `architecture/` edit.
- Docs: `docs/concepts/cross-dataset-queries.md` › *Past an alias of a joined population*.
- Out of scope, tracked elsewhere: DEV-2986 (an associated aggregation over a keyless query-backed dataset drops its
  rows holding a NULL grain value, over plain populations too), DEV-2831 (a conditioned relationship into a
  query-backed dataset over a plain population), DEV-2848 (a query-backed dataset no stored relationship names),
  DEV-2935 (`MissingInstantError` naming the minted alias relation).

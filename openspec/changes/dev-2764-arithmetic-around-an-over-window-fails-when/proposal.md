## Why

A window, or any composite around one, whose operand is an aggregate over a join-crossing field is planned at the
wrong phase, so the query fails or is misdescribed (DEV-2764). Agents hit it on their own in two comparison-suite
runs with a plain "share of total" query.

Setup: `items` → `products` on `sku`; `items.unit_price = products.price`; `line_sales = sum(unit_price)`.

- `AGG(line_sales) / SUM(AGG(line_sales)) OVER ()` fails with "public slot rendered no column"; as an order key
  that is not selected it fails with `OrderSlotNotMaterialisedError`.
- With no dimensions, any window over such an aggregate, alone included, emits a `_base` with an empty select list.
- Through the JSON door, the window and the composite are reported under `dimensions` in the response attributes.

Every Mode B position is affected. The statement converts to the native query
`{"metric": "AGG(items.line_sales) / SUM(AGG(items.line_sales)) OVER ()"}`, which fails identically; the issue's
"only SLayer SQL" line is wrong.

## What Changes

- The value registry assigns each slot's phase from the term at its read position. Read after aggregation, an
  attached value counts as the aggregate it answers; read per row, it counts as ROW. Callers state the read
  position and never pass a phase.
- `_attached_composite_phase`, which patched one shape of this by hand, is removed.
- Nothing changes in `slayer/sql` or in `slayer/engine/response_meta.py`: the three failures all follow from the
  one wrong phase.
- No emitted SQL changes for a query that works today.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. `queries/window-functions` › "A window with an aggregate-valued operand is a transform over its cells" already
requires a measure-level window wherever a transform is accepted, and its period-over-period scenario is arithmetic
around one. The code is brought to the spec; `.openspec.yaml` sets `skip_specs: true`.

## Impact

- `slayer/engine/compile/projection.py` (the registry and the projection planner),
  `slayer/engine/compile/stages.py` (the mask and join-member interning sites), `slayer/engine/key_metadata.py`
  (an accessor for an attached value's original key), and `slayer/core/keys.py` if the read-position walk lives
  beside `child_edges`.
- No API, storage, docs or arc42 change.

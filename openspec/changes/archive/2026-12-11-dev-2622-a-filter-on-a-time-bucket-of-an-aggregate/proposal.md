## Why

A filter on a time bucket of a grained aggregate — `date_trunc('year', min(orders.order_date, partition_by=orders.customer_key)) = DATE '1992-01-01'` with population `orders` and a measure on the child `lineitem` — fails at render with `date_trunc() source AttachedKey(…) has no DATE/TIMESTAMP type at render`; `year(…)` of the same aggregate fails the same way. The same bucket as a dimension works.

The cause is structural: an attached value's type is derived twice. The planner types it once per statement, by the plan that minted it; the renderer re-derives a narrower table per nested generation from the plan being rendered. A population filter pushed into a child dataset's producer reads an attached value that producer did not mint, so the renderer has no type for it (system §3.10 One typing).

## What Changes

- Every planned stage carries its statement's resolved attached types, typed once by each value's minting plan; the renderer reads that one table for every attached value, in every plan it renders.
- The renderer's per-plan attached-type re-derivation is deleted; a renderer typing read of an attached value missing from the table fails closed.
- Attached numeric and string values are typed at render as their keys derive (today only temporal, list and boolean ones are).
- A filter on a bucket, or a date function, of an attached value alone restricts every measure, whichever dataset it aggregates, to the rows of the same query with that value as a dimension, sliced to the filtered value.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/time-dimensions`: a filter on a time bucket (or a date function) of an attached value alone restricts every measure, whichever dataset it aggregates, as the dimension route sliced (Law 5).

## Impact

- `slayer/ir/planned.py` (resolved attached type, carried on `PlannedQuery`), `slayer/engine/plan.py` and `slayer/engine/compile/` (stamping the statement's table), `slayer/sql/generator.py` and `slayer/sql/scope.py` (one attached-type table, the placeholder re-derivation removed).
- Rendered SQL may change where an attached numeric or string value was untyped at render; executed values are unchanged.
- No API, storage or dependency change.

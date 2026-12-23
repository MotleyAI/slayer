## Why

`PlannedQuery` files its value slots in three lists by phase (`row_slots`, `aggregate_slots`,
`combined_expression_slots`). Engine principle 6 says placement derives from the planner-assigned stage, so list
membership is a second channel that can disagree with it; DEV-2764 is one such disagreement. One list makes the
disagreement unrepresentable.

## What Changes

- `PlannedQuery.slots` replaces the three lists. The planner stores it in today's plan order: intern order, stably
  sorted by phase (row, aggregate, post).
- `PlannedQuery` rejects unknown fields (`extra="forbid"`), so a stale `row_slots=` argument fails at construction.
- One pure helper, `slots_in_phase`, selects one phase's slots from a slot list; the planner and the generator both
  derive "the row slots" / "the aggregate slots" / "the post slots" through it.
- One helper, `sole_aggregate_slot`, replaces the positional `aggregate_slots[0]` of the kernel-producer emissions
  and refuses a plan without exactly one aggregate-phase slot. The association emission gains that refusal.
- `_bucket_slots`, `staged_plan.plan_slots`, `generator._plan_slots` and `planned._own_slots` go.

No query result and no emitted SQL changes. The DEV-2764 query fails after this change exactly as before; DEV-2764
fixes it afterwards on the one-list shape.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None. A reshaping of the internal `ir` hand-off; no specified behaviour changes (`skip_specs: true`).

## Impact

- `slayer/ir/planned.py`, `slayer/sql/staged_plan.py`, `slayer/sql/generator.py`,
  `slayer/engine/compile/stages.py`, `slayer/engine/compile/staging.py`, `slayer/engine/plan.py`,
  `slayer/engine/query_engine.py`, `slayer/engine/response_meta.py`.
- 39 test files that name the three lists, including every test that builds a `PlannedQuery` by hand.
- No arc42, model, view or user-facing docs change: none names the lists.

## 1. Tests (written first; they fail until section 2 is done)

- [x] 1.1 `tests/test_planned.py`: `PlannedQuery` has a `slots` field and no `row_slots` / `aggregate_slots` /
  `combined_expression_slots` field; constructing it with any of the three old names raises a pydantic
  `ValidationError`. Verify: the test fails on the current model.
- [x] 1.2 `tests/test_planned.py`: `slots_in_phase` returns one phase's slots in stored order, for each of ROW,
  AGGREGATE and POST, from a list that interleaves the phases. Verify: fails on import until 2.1.
- [x] 1.3 `tests/test_planned.py`: `slots_in_phase` selects by `ValueSlot.phase` for a slot whose `key.phase`
  differs (an `ArithmeticKey` over `AttachedKey`s filed with `phase=Phase.AGGREGATE`). Verify: fails on import
  until 2.1.
- [x] 1.4 A planner test (beside the existing plan-shape tests, e.g. `tests/test_stage_planner.py`): a compiled plan
  holding row, aggregate and post slots — including a hidden order wrap and a filter mask, both interned after the
  declared metrics — stores `slots` grouped ROW, AGGREGATE, POST, in intern order within each phase. Verify: fails
  until 2.3.
- [x] 1.5 A `sole_aggregate_slot` test (beside the `staged_plan` tests): it returns the one AGGREGATE-phase slot,
  and raises `RuntimeError` for a plan with none and for a plan with two. Verify: fails on import until 2.2.
- [x] 1.6 An association-emission test: a compiled association producer plan given a second aggregate-phase slot
  (`model_copy`) is refused with `RuntimeError` when rendered. Verify: fails until 2.5.
- [x] 1.7 Rewrite the 39 test files that name the three lists by the reader mapping in design.md — constructions
  become `slots=[...]` in row, aggregate, post order; reads become `.slots` or `slots_in_phase(...)`;
  `model_copy(update=...)` mutations update `slots`. Mechanical only: no assertion changes meaning. Verify: no test
  file names the three lists as `PlannedQuery` fields.
- [x] 1.8 `tests/test_dev1777_emit_step_cte.py`: `_post_slot` builds `phase=Phase.POST` (design.md decision 5); the
  assertion `["arith", "scalar"]` is unchanged. Verify: the test passes once section 2 is done.

## 2. Implementation

- [x] 2.1 `slayer/ir/planned.py`: replace the three fields with `slots`; add `extra="forbid"`; add `slots_in_phase`
  and export it; drop `_own_slots`, its callers reading `.slots`. Verify: 1.1–1.3 pass.
- [x] 2.2 `slayer/sql/staged_plan.py`: drop `plan_slots`, its callers reading `.slots`; add `sole_aggregate_slot`
  and export it. Verify: 1.5 passes.
- [x] 2.3 `slayer/engine/compile/stages.py` and `staging.py`: replace `_bucket_slots` with one stable sort by phase,
  applied at each of today's three bucketing points; derive the planner's local aggregate and post selections with
  `slots_in_phase`; `stage_slots` takes and returns one list; build `PlannedQuery(slots=...)`; `_spine_if_read`
  updates `slots`, dropping only the dead ROW-phase slots it drops today. Rewrite every other read in `stages.py` by
  the reader mapping. Verify: 1.4 passes.
- [x] 2.4 `slayer/engine/plan.py`, `slayer/engine/query_engine.py`, `slayer/engine/response_meta.py`: rewrite every
  read by the reader mapping. Verify: the type check reports no access to a removed field.
- [x] 2.5 `slayer/sql/generator.py`: rewrite every read by the reader mapping; drop `_plan_slots`; the
  trailing-window, ranked and association kernel emissions read `sole_aggregate_slot`. `_unmaterialised_post_slots`
  selects the POST-phase slots — it must NOT select by stage (that is DEV-2764's fix, and this change emits the
  same SQL as before). Verify: 1.6 passes and no golden SQL test changes.
- [x] 2.6 Search `slayer/` and `tests/` for `row_slots`, `aggregate_slots` and `combined_expression_slots`: none
  names a `PlannedQuery` field, a constructor argument or a `model_copy(update=...)` key (the planner's unrelated
  `check_raw_rows_no_aggregate_slots` keeps its name). Verify: the search output, each remaining hit explained.

## 3. Gates

- [x] 3.1 Run the new and edited test files locally (`test_planned`, `test_staged_plan`, `test_stage_planner`,
  `test_dev1910_association_plan`, `test_dev1777_emit_step_cte`); the affected tests and every golden SQL suite
  run in CI. All pass with no golden re-blessed.
- [x] 3.2 `poetry run ruff check slayer/ tests/` and `poetry run basedpyright`: clean, no new error against the
  baseline.
- [x] 3.3 `poetry run la-arch-check` and the LikeC4 model validation pass with no model or arc42 edit.

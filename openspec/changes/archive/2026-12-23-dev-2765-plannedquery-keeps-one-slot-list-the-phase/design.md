## Context

See proposal.md — Why. Facts that shape the approach, as found on `main` at `06947b56f`:

- The planner buckets by `ValueSlot.phase` (`_bucket_slots`), and one production site builds a `PlannedQuery` with
  slots (`slayer/engine/compile/stages.py`, the end of the stage compiler). `slayer/engine/joined.py` builds one
  without slots.
- `ValueSlot.phase` can differ from `slot.key.phase`: `slayer/engine/compile/projection.py` gives a composite metric
  made only of attached values the AGGREGATE phase while its key reports ROW. Selection is by `ValueSlot.phase`, as
  the bucketing is today.
- `Phase` has three members (ROW, AGGREGATE, POST); the combined-expression list is exactly the POST slots.
- DEV-2764 has not landed: there is no reader-side restriction on the three lists and no
  `tests/test_law_placement_by_stage.py`. `_unmaterialised_post_slots` still reads only the combined-expression
  list.
- Every association producer in the association and re-aggregation suites (1,440 tests) carries exactly one
  aggregate-phase slot.
- With `extra="forbid"` on `PlannedQuery`, the 41 test files that build or read plans pass unchanged (2,580 tests):
  nothing passes it an unknown field today.

Principles that apply: engine 6 (phase and stage are properties of the value), engine 1 (typed pipeline), ir 1
(representation only — both helpers are pure), ir 2, sql 9 (fail closed), system 6 (Pydantic models).

## Goals / Non-Goals

**Goals:**

- List membership can no longer disagree with a slot's phase or stage: there is one list.
- Every read of a phase list becomes the same selection over the one list, with identical results on every plan the
  planner builds.

**Non-Goals:**

- Fixing DEV-2764. `_unmaterialised_post_slots` selects the POST-phase slots, as it reads the combined-expression
  list today.
- Pinning the DEV-2764 failure with a test.
- Changing plan order, emitted SQL, or any golden.
- Removing the difference between `ValueSlot.phase` and `slot.key.phase`.
- Any arc42, model or view edit.

## Shape

- `PlannedQuery.slots: List[ValueSlot]`; `model_config` gains `extra="forbid"`.
- `slots_in_phase(slots, *, phase)` in `slayer/ir/planned.py`: the slots of `slots` whose `ValueSlot.phase` is
  `phase`, in stored order. It takes a slot list, not a plan, so the planner uses it before the plan exists.
- `sole_aggregate_slot(planned_query)` in `slayer/sql/staged_plan.py`: the plan's one AGGREGATE-phase slot; raises
  `RuntimeError` unless there is exactly one.
- The planner sorts the registry's slots once, stably by phase, where `_bucket_slots` runs today, and again wherever
  it re-buckets after interning more slots (the order-wrap and mask passes). `stage_slots` takes and returns one
  list in that order.

Reader mapping, applied to every site without per-site judgement:

| Today | After |
| --- | --- |
| all three lists concatenated | `pq.slots` |
| `row_slots` | `slots_in_phase(pq.slots, phase=Phase.ROW)` |
| `aggregate_slots` | `slots_in_phase(pq.slots, phase=Phase.AGGREGATE)` |
| `combined_expression_slots` | `slots_in_phase(pq.slots, phase=Phase.POST)` |
| two lists concatenated | the two selections concatenated in the same order |
| `aggregate_slots[0]` in a kernel emission | `sole_aggregate_slot(pq)` |

A `model_copy(update={"row_slots": ...})` becomes an update of `slots` that replaces only the slots of that phase and
keeps the others in place (`_spine_if_read` in `stages.py`, and the test mutations).

## Decisions

1. **Order against DEV-2764: this change first, strictly behaviour-preserving.** Weighed against landing DEV-2764
   first. Taken because the two are independent in either order, and DEV-2764 first would build a reader-side
   restriction and a law test on a shape this change removes. The DEV-2764 session was told to plan against the
   one-list shape. `(user)`
2. **Plan order is the planner's convention; the model accepts any order.** Weighed against a `PlannedQuery`
   validator rejecting a list not grouped row, aggregate, post. Taken because list position then stops encoding
   phase at all, one writer holds the order, and a validator does not run on `model_copy(update=...)`. One
   planner-side test pins the order. `(user)`
3. **`extra="forbid"` on `PlannedQuery`.** An extension beyond the issue, weighed against leaving the config.
   Taken so a stale `row_slots=` argument fails at construction, on this branch and on branches merged later.
   `(user)`
4. **`sole_aggregate_slot` raises at the association emission too.** An extension: that site reads
   `aggregate_slots[0]` unchecked today. "The first aggregate-phase slot" was not offered: it is still positional.
   `(user)`
5. **Align `tests/test_dev1777_emit_step_cte.py`.** Its `_post_slot` helper builds `phase=Phase.ROW` slots and files
   them under `combined_expression_slots`; under this change `_unmaterialised_post_slots` no longer sees them.
   `_post_slot` builds `phase=Phase.POST`; the test's assertion is unchanged. `(user)`
6. **Structural fix: one list, not a guard around three.** The issue's own proposal; grounded in engine
   principle 6. `(default)`
7. **Helper homes.** `slots_in_phase` in `ir` because the planner and the generator both import it;
   `sole_aggregate_slot` in `sql/staged_plan.py` because only the generator uses it. `(default)`
8. **The issue's "retire `tests/test_law_placement_by_stage.py`" note is dropped.** The file does not exist.
   `(default)`
9. **No rename tooling.** Three fields merging into one is neither a rename nor a move, so `trmv-refactor` cannot
   express it; the type check, `extra="forbid"` and the final search for the three names are the completeness
   check. `(default)`
10. **No test pins the DEV-2764 failure.** `(default)`
11. **A test proves `slots_in_phase` reads `ValueSlot.phase`, not `slot.key.phase`.** Codex pointed at the
    attached-composite metric whose two phases differ. `(codex)`
12. **Require phase-grouped order by validation or normalisation: rejected.** It is the option turned down in
    decision 2, and the finding adds no new fact: one production site builds the list and sorts it, a validator
    does not cover `model_copy`, and the planner-order test and the goldens pin the order. `rejected (codex)`

## Risks / Trade-offs

- [A `model_copy(update={"row_slots": ...})` left behind sets a stray attribute silently: neither the type checker
  nor `extra="forbid"` sees a dict key] → the last implementation task searches `slayer/` and `tests/` for the three
  names and leaves none naming a `PlannedQuery` field.
- [A second site building a plan's slots in another order would change emitted column order] → the planner-order
  test and the golden SQL suites.
- [An association producer with zero or several aggregate-phase slots is now refused] → none exists in the
  association and re-aggregation suites; the refusal is the fail-closed outcome.
- [Branches written against the three lists break on merge] → they fail loudly at construction (`extra="forbid"`)
  or in the type check, never by building an empty plan.

## Context

See proposal.md — Why. Facts found on `main` at `f766c5d29` (after DEV-2765: one `PlannedQuery.slots` list,
`slots_in_phase` in `slayer/ir/planned.py`):

- An aggregate over a join-crossing field is isolated into a regroup producer and replaced on its reader by an
  `AttachedKey`.
- An attached value has no phase of its own: one key is read per row in a dimension and after aggregation in a
  metric, and attaches once per phase (engine principle 4, `tests/test_dev1964_dual_phase_consumption.py`).
  `AttachedKey.phase` is therefore always ROW. The reading phase is positional: `_attached_reads` /
  `_walk_attached_reads` in `slayer/engine/compile/stages.py` derive it from the root's position and each edge's
  `EdgeRole.row_phase`, and skip a subtree equal to a dimension when read after aggregation.
- Every slot's phase is copied from `key.phase` when interned: `ValueRegistry.intern(phase=...)` called from
  `ProjectionPlanner.plan` and `intern_hidden` (`projection.py`), the order wrap and the mask pass (`stages.py`,
  two `projection.registry.intern` calls), and the join-member pass (`intern_hidden` in `stages.py`). After
  attaching, a term read after aggregation thus gets a phase that is too low: a window over an attached aggregate
  is ROW ("row-level"), a composite around it is ROW.
- `_attached_composite_phase` (`projection.py`) patches one shape: a non-dimension declared metric that is a
  composite of only attached values gets AGGREGATE. A composite that also reads a window, a window itself, and
  every hidden slot are unpatched.
- The three failures are that one phase: the generator's trailing composite step selects POST-phase slots; the
  host base is planned as non-empty; `build_response_metadata` reads `slot.phase == ROW` as "dimension".

Probe results (all reverted):

| Fix | Result |
| --- | --- |
| Generator's trailing step selects by stage over all slots | Fixes the column, order key and alias filter only. |
| Slot phase from the term at its read position, in the planner | Fixes all three failures with no `slayer/sql` or `response_meta` change; 3,609 tests pass unchanged (every `*golden_sql` suite, `test_dev1964_dual_phase_consumption`, `test_coordinate_phase`, `test_dev1800_materialisation_stage`, `test_dev2457_measure_windows`, `test_dev2579_query_windows`, `test_planned`, `test_stage_planner`, `test_staged_plan`, `test_column_metadata`, `test_dev1837_dimension_measure_matrix`, `test_dev2063_grain_guarantee`, `test_dev1733_order_only_transform_composite`, `test_law_lowering_soundness`). |
| `AttachedKey` carries its read phase | Fixes all three but fails 45 of those tests: it contradicts "one placeholder shared across phases" and changes golden SQL. |

The probe of the second row replaced every attached value in a metric or order key by its original; the rule below
is the position-aware form of it.

Principles that apply: engine 6 (phase is intrinsic to the term, so attaching must not change it), engine 4 (the
attached key stays phase-less, one placeholder across phases), engine 1 (typed pipeline), sql 9 (fail closed; the
generator's "rendered no column" check stays as the backstop). No arc42 contradiction and no arc42 edit.

## Goals / Non-Goals

**Goals:**

- A slot's phase is the phase of its term, whether or not an operand was attached.
- One place assigns it; no interning site passes a phase computed from `key.phase`.

**Non-Goals:**

- Changing `AttachedKey` or its `phase`.
- Any change in `slayer/sql` or `slayer/engine/response_meta.py`. The `placeholder_original` special case there
  stays: a bare attached slot keeps ROW.
- Any emitted-SQL or golden change.
- The observed format difference between `sum(items.unit_price)` (`None`) and `sum(items.qty)` (FLOAT) in the
  response attributes: not diagnosed, not touched.

## The rule

The phase of key `k` read at position `p` (per row, or after aggregation), given the plan's dimension keys:

- `k` is an attached value: ROW if `p` is per row, AGGREGATE if after aggregation.
- `k` read after aggregation and equal to a dimension key: its own `key.phase` (it is read from its column).
- Otherwise: `k`'s own phase rule over its children, each child read at `p` through an operand edge and per row
  through any other edge (`EdgeRole.row_phase`), as `_walk_attached_reads` walks them.

A slot that is itself a bare attached value keeps ROW: it is the placeholder shared by every phase's attach.

Read positions: a dimension or time dimension and a FIELD-typed filter are per row; a metric, an order key and a
METRIC-typed filter are after aggregation; a hidden dependency inherits its position through the edge it is reached
by; a join member is per row.

The registry computes the phase. Its `intern` takes the read position in place of `phase`, and `intern_hidden`
likewise. The registry's `SlotTyping` already holds each attached value's original key (`AttachedTyping.original`)
and gains an accessor for it, so the rule may be computed by substituting the after-aggregation attached values by
their originals and reading `.phase`; the implementation may equally walk edges directly. Either way there is one
function, and `_walk_attached_reads` and it agree on positions by sharing the edge-role walk.

## Decisions

1. **Fix at the planner, by read position.** Weighed against the generator selecting by stage (fixes one of three
   failures and leaves the phase wrong) and against an `AttachedKey` that carries its read phase (contradicts
   engine principle 4, 45 failing tests, golden changes). Taken after the user asked for the cleanest structural
   fix; supersedes the earlier choice of the generator-side fix. `(user)`
2. **DEV-2765 landed first**; this change is planned on the one-list shape. `(user)`
3. **The no-dimension empty `_base` is in scope.** It needs no fix of its own under decision 1; its cases stay in
   the tests. `(user)`
4. **The metadata role is in scope.** Likewise fixed by decision 1; its cases stay in the tests. `(user)`
5. **No arc42 edit.** The tag approved earlier for engine principle 6 named a law test that no longer exists in the
   plan; it is dropped. `(default)`
6. **No spec delta** (`skip_specs: true`): the window spec already requires the behaviour. `(default)`
7. **Backends: SQLite and DuckDB** through `make_exec_engine`, as the window spec's scenarios state. `(default)`
8. **A bare attached slot keeps ROW.** It has no single phase; giving it one would re-open principle 4.
   `(default)`
9. **The rule follows read position, not "replace every attached value".** A row-attached dimension used as a
   window's partition or order key, and an attached value inside an inline aggregate's inputs, must stay per row.
   `(codex)`
10. **The registry owns the phase; every interning site uses it**, the mask pass and the join-member pass
    included, so a key first interned through any site gets the right phase. `(codex)`
11. **Measure-filter slots get the rule and tests** (a window alone, a composite around one, an attached
    aggregate). `(codex)`
12. **`_cell_read_slots` keeps selecting ROW slots.** The reclassified slots are not row values; a regression test
    covers a window reading a row-attached and an aggregate-attached value together. `(codex)`
13. **`WindowKey.row_level` is not changed.** The checks reading it run before attaching; a test pins a
    measure-level window's classification and anchor across attaching. `(codex)`
14. **Assert `_placeholder` in SQL text and run more dialects: rejected.** Result assertions prove validity, and no
    dialect-specific SQL is added. `rejected (codex)`
15. **The issue's "only SLayer SQL hits it" claim is wrong**; the tests cover the JSON door and a saved metric.
    `(default)`

## Risks / Trade-offs

- [A slot now AGGREGATE or POST where it was ROW changes its place in `PlannedQuery.slots` (the planner sorts by
  phase), which could reorder hidden columns] → the golden-SQL suites; the probe changed none.
- [A METRIC-typed filter's slots were not covered by the probe] → tasks 1.5 and 2.3.
- [An interning site left passing `key.phase`] → `intern` no longer accepts a phase, so the type check finds it.
- [The rule and `_walk_attached_reads` drifting apart on what counts as a per-row read] → both use the one
  edge-role walk; task 1.3 pins the positions.

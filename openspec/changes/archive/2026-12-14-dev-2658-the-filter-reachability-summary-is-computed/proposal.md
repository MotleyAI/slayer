## Why

Every stage plan computes a filter-reachability summary: for each filter mask, whether the filter reads a field of
the host relation. Computing it expands and parses each field's definition fragments. Nothing in production reads
the result; only tests do. It is a second classifier of filter disposition beside the one seam that decides it
(DEV-2658).

## What Changes

- The summary is removed: its computation in the stage planner, `FilterReachability`, the
  `PlannedQuery.filter_reachability` field, and the module `slayer.engine.population.filter_reachability`.
- The 1.x moved-module path `slayer.engine.filter_reachability` keeps failing with a located `ImportError`; it now
  names `slayer.engine.reference_closure`, where the module's one surviving name (`UnhandledValueKindError`) lives.
- The safety property two of the summary's tests protected is pinned at the seam that decides filter disposition.
- No emitted SQL, result or error changes.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None — no specified behaviour changes (`skip_specs: true`). `compatibility/removal-tripwire` › Moved module paths
fail with their new location holds as written.

## Impact

- `slayer/engine/compile/stages.py`: `_emit_planned` loses the summary loop.
- `slayer/ir/planned.py`: `FilterReachability` and `PlannedQuery.filter_reachability` go.
- `slayer/engine/population/filter_reachability.py`: deleted.
- `slayer/engine/reference_closure.py`: `_expand_derived_refs_any_dialect` goes (no caller left).
- `slayer/engine/filter_reachability.py`: the stub's target.
- `docs/upgrading/2.0.md`: the moved-modules table row.
- Tests: `tests/test_dev1745_reachability.py`, `tests/test_dev1832_column_filter.py`,
  `tests/test_moved_module_paths.py`.
- Architecture: no arc42 or model edit; no model arrow loses its last import.

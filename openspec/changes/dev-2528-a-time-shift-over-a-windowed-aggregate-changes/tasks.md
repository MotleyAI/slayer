## 1. Tests (pr-tests stage)

- [ ] 1.1 Add `tests/test_dev2528_shifted_window_cells.py` with one test per new scenario of `queries/transforms` › *Transforms evaluate over their operand's domain*, on SQLite and DuckDB, over the spine seed of `tests/_dev2015_fixtures.py` (`spine_engine`, `spine_query`, `m`; customer 3 is region E); compare full responses (rows and `row_sources`) between frame starts on the cells both return; verify each fails before the implementation
- [ ] 1.2 The TIMESTAMP-axis run of the first scenario uses `spine_tables(date_type="TIMESTAMP")` with `orders_dataset(date_type=DataType.TIMESTAMP)`; verify it fails before the implementation
- [ ] 1.3 In `tests/test_dev2524_bound_row_supply.py::test_a_nested_window_and_shift_over_a_full_grain_supply`, assert every row (N's and S's: S 50, NULL, NULL, NULL for March to June) instead of N's alone, and drop the "S's value awaits DEV-2528" comment; verify it fails before the implementation

## 2. One rule for a windowed producer's cells under a shift

- [ ] 2.1 In `slayer/engine/compile/stages.py` `_windowed_attach_endpoints`, plan the own-cells branch's endpoints as the row supply's cells: the home's tuples on the producer's keys with the bucket, kept where the windowed witness `count(*, window=<the producer's window>)` is positive in a visible bucket of the moved frame (reuse `_plan_operand_cells` / `CellsSpec` with `witnesses`). Gotcha: the moved spine bounds are read on the home's own spine hop (the host-spine substitution already done for `bounds`), and every non-spine mask the branch inherits today is kept
- [ ] 2.2 Give the windowed outer under a shift (`_windowed_outer_kernel`, `own_window_cells`) the same cells: endpoints planned by the rule of 2.1 instead of its source rows' cells; its operand's supply keeps the `windowed_frame`-widened bounds its window values read
- [ ] 2.3 Verify 1.1–1.3 pass

## 3. Gates

- [ ] 3.1 Run the local test scope (`la-affected-tests --base main` plus `tests/test_dev2218_*`, `tests/test_dev2429_moved_frame_shift.py`, `tests/test_dev2524_bound_row_supply.py`, `tests/test_dev2457_measure_windows.py` and the SQL goldens covering shifted windowed spine shapes); show each changed golden to the user before re-blessing it
- [ ] 3.2 Verify `tests/test_dev2524_bound_row_supply.py::test_a_nested_window_and_shift_over_an_extended_supply` (strict xfail on DEV-2527) still reports XFAIL, not an error or XPASS; stop and report if it changes
- [ ] 3.3 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline), `poetry run la-arch-check`

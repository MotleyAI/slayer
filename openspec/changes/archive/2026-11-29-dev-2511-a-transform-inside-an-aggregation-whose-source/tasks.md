## 1. Failing tests (pr-tests)

- [x] 1.1 In `tests/test_transform_domain_in_aggregation.py`, remove the strict xfail on `test_a_sibling_from_another_dataset_keeps_the_transforms_cells`. Extend it to metric-position parity: run `T + 0 * count(orders.order_id)` as a metric too, and compare the whole cell set (design decision 9). Verify it fails on HEAD.
  Planning probe on `main` `38ee4f624`: EAST 1 / 0.0 / 2, NORTH missing.
- [x] 1.2 Add one test per extension scenario of the `queries/transforms` delta, on SQLite and DuckDB. Appendix B shapes run beside `count(orders.order_id)` and `sum(returns.amount)` so that WEST is a row; daily-sales shapes use `daily_engine` / `BY_DAY_MONTH` from `tests/test_dev2218_transform_domain.py`. Verify each fails on HEAD. Probe values on `main`:
  - coarser transform constituent: WEST 3 (want NULL);
  - transform over a re-aggregation: `NotImplementedError: AggregateKey source AggregateKey not supported`;
  - re-aggregation constituent: NORTH NULL (want 10);
  - aggregate-free `rank(customers.region)`: NORTH NULL and WEST 2 (want 2, 3);
  - `lag` / `cumsum` beside refunds: `AssertionError: Cross-dataset aggregate slot … survived the regroup desugar`;
  - `time_shift(..., -2)` beside refunds: March NULL (want 10);
  - `FILTER`ed inner rank: the same `AssertionError`.

  Watch out: `0 * sum(refunds.amount)` is NULL in a month without refunds, so the daily shapes need `coalesce(..., 0)` as the scenario writes it.
- [x] 1.3 Align `tests/test_transform_operand_grain.py` `PARAM_SHAPES` (user-approved, design decision 8): the NULL-status cell goes `sibling-dataset` None→2 and `population` None→3; drop the line "Values as before the defaulting pass". Add a metric-position parity assertion for each shape (the parameter scenario of the delta). Verify the two changed cases fail on HEAD.
- [x] 1.4 If any other existing test pins the old values, ASK the user's approval to align it, naming each file and change, before editing. None expected: the planning probe ran 137 files green apart from those named in design.md Context, and the row-supply probe ran 5,107 tests green.
- [x] 1.5 In `tests/test_dev2212_row_supply.py`, add one test per new `queries/population` scenario (design decision 15), on SQLite and DuckDB, each query as the only metric by `customers.region`:
  - `sum(coalesce(sum(returns.amount), 0) + count(orders.order_id))`, the same with its operands swapped, and the operand as a metric: EAST 28, NORTH 10, WEST 1 and `row_sources` `["orders", "returns"]` for all three;
  - `sum(sum(sum(returns.amount) + 0 * count(orders.order_id)))` and `sum(sum(returns.amount) + 0 * count(orders.order_id), partition_by=customers.region)`: EAST 25, NORTH 10, WEST NULL;
  - `avg(sum(returns.amount) / sum(orders.amount, partition_by=[]))`: EAST 25/650 and NORTH 10/650, no WEST row.

  Verify the first two fail on HEAD and the third passes. Values on `a5f01f8f5`, DuckDB: EAST 28, NORTH 10 (swapped: EAST 28, WEST 1); EAST 25, NORTH 10 for both forms of the second.
- [x] 1.6 In `tests/test_dev2218_spine_rows.py`, add the `queries/time-spine` scenario: the per-group query selecting only `sum(coalesce(sum(orders.amount), 0) + coalesce(sum(returns.amount), 0))`, the same with its operands swapped, and the operand as a metric. Over Feb–Mar all three return N Feb 90, N Mar 0, S Feb 0, S Mar 10 with `row_sources` `["orders", "returns"]`; over Mar–Jun the two second-order forms return the metric form's rows (N and S × Mar–Jun). Verify it fails on HEAD: orders written first returns N only over Feb–Mar and no rows over Mar–Jun.

## 2. One "rows are host cells" rule

- [x] 2.1 `compile_synthesized` takes the plan's own optional `PlannedRowSupply`, carried on the producer context and set on the planned query by the compile. `_build_carrier_attach` computes it before compiling (grain names from `carrier_prebound`) and drops its post-compile `model_copy` (design decision 2). Verify `tests/test_dev1903_producer_flag.py` passes (no boolean mode flag).
- [x] 2.2 One helper decides "rows are host cells": no supply, or a supply with no branches. `_route_top_level` uses it with the stage bundle's supply. `_route_producer` uses it with the producer's own supply, never `bundle.row_supply`, and passes the result as `TransformRouting.rows_are_host_cells`. Verify the golden `alt/last_over_change_cumsum` stays byte-identical.

## 3. Discovery is the only routing decision for transforms

- [x] 3.1 `_producer_nesting_rule`: every transform nests, and the producer-answers exemption for transforms retires (design decision 4). Keep its docstring accurate. Verify 1.1 on SQLite and DuckDB once 2.x lands.

## 4. One definition of a constituent's cells

- [x] 4.1 Implement design decision 3 in `_operand_supply`:
  - a plain aggregate supplies its home's cells, by its own home path;
  - a transform or re-aggregation supplies its own operand's cells, by the same rule, projected onto its result grain;
  - an operand with no aggregate constituent supplies the grain anchor's cells.

  Apply it to both the full-grain branches and the anchor restriction. Branches stay deduplicated by (home, route), and measure-local `FILTER` leaves cells unchanged. Verify every test of 1.2–1.3 passes and 1.1 reads the issue's EAST and NORTH values; 1.1's WEST row needs 5.1.

## 5. A second-order aggregation supplies the query's rows

- [x] 5.1 In `slayer/engine/population/row_supply.py`, implement design decision 13: the homes of a second-order aggregation are those of its constituents at the operand's union grain, recursively; `_operand` yields one `_Operand` per home; `_home` loses its first-inner shortcut; with no constituent at the union grain every constituent's home supplies (interim, DEV-2517). `classify_row_sources` uses it. Verify 1.1 and 1.5 pass on SQLite and DuckDB.
- [x] 5.2 `_spine_witnesses` uses the same homes, one witness per home (design decision 14). Verify 1.6 passes.
- [x] 5.3 Confirm no golden SQL file changes. If one does, ASK the user before regenerating it.
- [x] 5.4 In `docs/concepts/queries.md` § Population, replace "A metric's home row with no matching population row (an order whose customer is missing) lands in no row." with "A metric's home row with no matching population row (an order whose customer is missing) counts toward the population row that is NULL in every dimension it cannot reach; with no such row, it counts toward no row."

## 6. Gates

- [x] 6.1 Local test scope per `/la:pr`:
  - `la-affected-tests --base main`;
  - the goldens (`tests/test_dev1800_golden_sql.py` and the other `tests/golden`-backed suites);
  - `tests/test_transform_operand_grain.py`, `tests/test_transform_domain_in_aggregation.py`;
  - `tests/test_dev2218_*`, `tests/test_dev1832_*`, `tests/test_dev1847_*`, `tests/test_dev1859_*`, `tests/test_dev1946_*`, `tests/test_dev2419_*`, `tests/test_dev2457_measure_windows.py`, `tests/test_dev2212_*`;
  - `tests/test_dev1903_producer_flag.py`;
  - the time-spine test files (design decision 10), `tests/test_dev2015_*`, `tests/test_dev2429_*`;
  - the row-law suites: `tests/test_law_measure_monotonicity.py`, `tests/test_law_home_row_preservation.py`, `tests/test_law_filter_non_expansion.py`, `tests/test_law_population_invariance.py`, `tests/test_law_split_invariance.py`, `tests/test_law_unit.py`, `tests/test_law_grain_union.py`, `tests/test_law_broadcast_coherence.py`, `tests/test_law_dice_slice.py`;
  - `tests/test_saved_query_population_pinning.py`, `tests/test_dev1958_shifted_population.py`.

  Then run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs. the baseline), `poetry run la-arch-check` and `openspec validate dev-2511-a-transform-inside-an-aggregation-whose-source --strict`. All green.

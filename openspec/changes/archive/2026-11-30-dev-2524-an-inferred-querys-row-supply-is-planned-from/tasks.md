## 1. Tests (pr-tests stage)

- [x] 1.1 Add `tests/test_dev2524_bound_row_supply.py` with one test per new scenario of `queries/population` (no full-grain constituent in both operand orders; a finer operand read on the query's dimensions, single and nested; a saved metric inside an aggregation), on SQLite and DuckDB, asserting rows, values and `row_sources`; verify each fails before the implementation except the operand-as-a-metric halves
- [x] 1.2 In the same file, add the two new `queries/semantics` scenarios (each coarser constituent extends the operand's cells; the operand's anchor is the dimension anchor of its grain, in the many-to-one variant and with no declared cardinality and `customers_dataset(keyed=False)`); verify the second-order halves fail before the implementation
- [x] 1.3 In `tests/test_dev2218_spine_rows.py`, add the new `queries/time-spine` scenario (the four Mar–Jun forms); verify the two second-order forms fail before the implementation
- [x] 1.4 Add the parity matrix: for first-order, combined, transform, second-order, nested, partitioned, windowed and shifted metrics, and a saved metric by name and written out, the query's rows and `row_sources` equal those of the operand as a metric, on the plain and the spine path; verify it is collected and that the DEV-2517 and DEV-2523 shapes fail before the implementation
- [x] 1.5 Add tests for the supply's inputs wherever an existing suite does not already pin them: a field filter written through a dimension alias of an expression; a name shared by a saved metric and a field; a conjunction mixing field and aggregate conjuncts; a variable bound per stage; row-level security; a model filter; a list child; a keyless home; an extension dataset; a query zone; verify each passes before and after (regression guards) and name the existing test where one already covers the input. Two fail before by design: the extension dataset (its metric's name was read as a field and dropped NORTH; fixed here) and the extended form under a query zone (its rows are new here, from DEV-2517)
- [x] 1.6 Add the anchor-rule tests for operand grains: an expression key, a derived column, a time bucket, an attached value, an ambiguous route (refused with the population-inference error) and an unproven hop; verify the unproven-hop case fails before the implementation
- [x] 1.7 Add a nested-operand test where several finer cells collapse into one outer cell and a restriction on the finer key must hold (decision 16); verify it fails under a union that drops the finer restriction
- [x] 1.8 Add a stored inferred stage whose metric reads a query-backed dataset, so the first planning attempt precedes the splice (decision 15); verify it returns the rows of the same stage executed directly
- [x] 1.9 Add the host-independence test: the row plan computed under the provisional host equals the one computed under the final host, for host pairs differing in reachability, ambiguity and product-hop status; verify it fails to import before `slayer/engine/compile/row_supply.py` exists
- [x] 1.10 Add resolver tests: a rootless query with dimensions roots at its dimension anchor, one with none at the first dataset named; verify the no-dimension case naming two datasets fails before the implementation
- [x] 1.11 Apply the approved edit to `tests/test_dev2218_spine_rows.py` `test_a_saved_spine_pin_refuses_a_product_split_as_direct_execution_does` (design decision 6); verify the file no longer imports `slayer.engine.population.row_supply`
- [x] 1.12 Add a spine test with a nested `window=` plus `time_shift` over a full-grain and over an extended supply (decision 20); verify its rows equal the operand's as a metric. The extended-supply case is a strict xfail on DEV-2527
- [x] 1.13 Confirm `tests/test_dev2420_metric_name_parity.py::test_a_model_scoped_metric_as_an_order_key_and_inside_an_aggregation_source` is in the local test scope and red before the implementation

## 2. Supply rule and row plan

- [x] 2.1 Create `slayer/engine/compile/row_supply.py` with the supply rule of design decision 7, taking the cells planner as a callable; verify the 1.1, 1.2 and 1.7 tests' supply shapes with a unit test over bound keys
- [x] 2.2 Add the row plan (host, rows-are-host-cells, `row_sources`, product-split refusal) to the same module; verify 1.9 passes
- [x] 2.3 Factor the anchor solver out of `dimension_anchor` in `slayer/engine/population/inference.py` and add the bound-key adapter in `compile`; remove `_grain_anchor`; verify 1.6 passes
- [x] 2.4 Move the provisional host and the spine pin's anchor inference into `inference.py`; verify 1.10's inputs resolve

## 3. Cells

- [x] 3.1 Make `_operand_cells` the one cells builder, reading the elaborated stage's scope and bundle (decision 18) and the binder's field-typed conjuncts (decision 19); verify 1.5 passes
- [x] 3.2 Add spine cells at the bound level: bucketed cells, bound witnesses carrying every window and shift, anchor framing as decision 20; verify 1.3 and 1.12 pass and `tests/test_dev2218_spine_rows.py` is otherwise unchanged and green
- [x] 3.3 Give `PlannedRowBranch` agreement keys beyond the consuming grain and render them in `slayer/sql/generator.py` (decision 16); verify 1.7 passes
- [x] 3.4 Replace `_operand_supply`, `_operand_branches` and `_constituent_branches` in `compile/stages.py` by calls into `compile/row_supply.py`; verify the existing second-order suites pass

## 4. Pipeline

- [x] 4.1 In `slayer/engine/plan.py`, add the typing bind, the row plan and the re-rooted full bind inside `_StagePlanner._attempt` (decisions 8, 14, 15); remove `_plan_row_supply`, `_plan_cells` and `bound_supply`; verify 1.8 passes
- [x] 4.2 Reduce `RowSupply` to its flags, remove `RowSupplyBranch`, `SplicedRows` and `spliced_rows`, and add the per-stage anchor record in `slayer/ir/source_bundle.py`; verify `poetry run basedpyright` reports no new error
- [x] 4.3 In `slayer/engine/query_engine.py`, make inference return the anchor and the provisional host only, put stored inferred stages' anchors on the bundle, and read `row_sources` from the planned root stage; verify `tests/test_dev2212_row_supply.py` passes unchanged
- [x] 4.4 Point `slayer/memories/resolver.py` `_inferred_host` at the dimension anchor, else the provisional host; verify 1.10 passes
- [x] 4.5 Delete `slayer/engine/population/row_supply.py`; verify no module imports it and `la-arch-check` passes

## 5. Verification

- [x] 5.1 Run the local test scope (`la-affected-tests --base main` plus the golden, spine, row-supply, position-parity and law suites); verify all pass
- [x] 5.2 Collect every golden SQL diff, show each to the user and re-bless only on sign-off; a diff that changes meaning is a defect to fix, never re-blessed
- [x] 5.3 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check` and `npx -y likec4@1.47.0 validate architecture`; verify each is clean. If `la-arch-check` asks for a model or arc42 edit, stop and present the exact edit to the user
- [x] 5.4 Check `docs/` for text describing how an inferred query's rows are planned or the second-order rule (`docs/concepts/`), and update it where the DEV-2517 shapes change a documented result; verify by reading the pages touched
- [x] 5.5 If DEV-2523 has landed on `origin/main`, merge it in (its `row_supply.py` change conflicts only with the deleted file); verify the merge leaves the file deleted and the suite green

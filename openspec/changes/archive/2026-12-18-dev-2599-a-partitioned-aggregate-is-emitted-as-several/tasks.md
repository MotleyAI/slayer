Standing conditions for every stage (design.md, decisions 1 and 2):

- If more than about 15 golden or pinned-row files need re-blessing, stop and ask the user before going on.
- If a row of the windowed / shifted date-range matrix (1.7) differs from `main`'s, stop and show the user both.
- A test shape that is refused, or that shows a gap outside this change, goes to the user; it is never dropped,
  narrowed or marked xfail unasked.

Fixture: `tests/_slayer_sql_shop.py` (`shop_engine`, SQLite and DuckDB). It holds no customer without an order; the
cases needing one (1.6) use a fixture of their own and leave the shop seed untouched.

## 1. Failing tests

- [x] 1.1 Issue query (specs `sql/statement-assembly` › A partitioned aggregate in a dimension beside a cross-dataset
  metric): exactly one CTE groups `orders.amount` by `orders.status`, `tests/_one_relation_law.twin_relations` is
  empty, rows are `h` 2024-02-14 120 and `l` 2024-02-02 12, on SQLite and DuckDB. Verify it fails on `main` with
  three CTEs.
- [x] 1.2 The range written three ways, without the extension (› The range written three ways): one CTE each, equal
  rows. Verify it fails on `main`.
- [x] 1.3 Plan level: one `regroup_producer_identity` for the partitioned sum in the statement's producer registry —
  for 1.1, for 1.2's three spellings, and parametrised over a second reader: an order key, a windowed metric, a
  time-shifted metric (› Read through another producer route). Verify each fails or passes on
  `main` for the reason recorded in the test's parametrisation.
- [x] 1.4 One predicate as an aggregate's `FILTER (WHERE …)` and as a query filter (› A FILTER restriction equal to a
  query filter): values equal `main`'s, the restriction stays on its aggregate. Verify it passes on `main` and pins
  the behaviour.
- [x] 1.5 Row-supply filters (specs `queries/semantics`): the `paid` slice with both metrics → `paid` (3, 276.5);
  `date_range` 2024-02-10..2024-03-15 by status and day with `revenue_per_customer` → `open` 03-09 60, `paid`
  02-14 120; filter `orders.amount > 100` → `open` 05-18 210, `paid` 02-14 120; the issue query with `> 150` →
  `l` 02-02 12, `l` 02-14 120. Verify each fails on `main` with the extra rows.
- [x] 1.6 Edge cases by the oracle "rows = the union of the rows each metric alone returns": a null-accepting
  predicate (`orders.status is null or orders.status = 'open'`) over the Appendix B seed, whose C4 has no order; a conjunct reading the
  dimension's rows and a second fanning branch. Unchanged rows for a filter on a dataset the cells read no key
  through (still `EXISTS`), and for product-anchor, linkage and spine-backed cells. Verify the unchanged ones pass
  on `main`.
- [x] 1.7 Date-range matrix, rows compared with `main`'s: a trailing-window metric and a time-shifted metric, each
  with the range on the frame field, on another projected time field, on an unprojected time field, written as one
  combined filter string, and under `whole_periods_only`. Record `main`'s rows as the expected values; verify all
  pass on `main`.
- [x] 1.8 Assembly level (› Relations equal only once an untrusted hop is read through its distinct projection): two
  entries equal only after hop projection end as one in the built statement. Verify it fails on `main`.
- [x] 1.9 Add the issue's query as a fixed `@example` of
  `tests/test_slayer_sql_round_trip.py::test_a_generated_query_round_trips`. Verify it fails on `main` under the
  one-relation law.
- [x] 1.10 Align `tests/test_dev1909_population_pushdown.py` as design.md decision 3 states. Verify the test still
  passes on `main` with the two assertions gone.

## 2. One spelling of inherited filters

- [x] 2.1 One function gives a producer its inherited filters as top-level conjuncts in population order, a
  `row_restriction` filter kept whole and in place, no deduplication; apply it at both `PreboundQuery` constructors
  in `slayer/engine/compile/stages.py` (`_regroup_producer_prebound`, `_window_producer`). Verify 1.2 and the
  spelling cases of 1.3 pass.
- [x] 2.2 Remove `n_date_range_masks` from `PlannedQuery` (`slayer/ir/planned.py`) and the pass-along counts
  (`_PopulationMask.is_date_range`, `_PopulationMasks.n_date_range`, `_ShiftedFrame.n_date_range`,
  `MovedFrame.n_frame`, the `n_date_range` parameters of `_regroup_producer_prebound`, `moved_frame`,
  `windowed_frame`, `_axis_frame`); `_plan_src_row_filters` recognises frame bounds by `strip_frame_bounds` alone.
  `PreboundQuery.n_date_range` stays for the query's own bind product. Verify 1.7 and 1.10 pass and no reference to
  the removed names remains.
- [x] 2.3 Remove `SrcFilterRewrite`, `TrailingWindowProducerKernel.src_filter_rewrites` and `_effective_src_filters`;
  `_plan_src_row_filters` returns the `_src` filter ids alone.

## 3. Sharing sees final bodies

- [x] 3.1 In `slayer/sql/generator.py`, read untrusted hops through their distinct projection before
  `share_relations`, on the single-stage (`_build_single_stage_ast`) and multi-stage (`_build_planned_stages_ast`)
  paths; `build_planned_statement` returns the shared statement. Verify 1.8 passes and
  `tests/test_law_one_relation_per_statement.py` and `tests/test_dev2541_shared_relations.py` stay green.

## 4. Cells restrict the rows they read keys through

- [x] 4.1 `_cells_filters` disposes its general-branch conjuncts by the association producer's rule through one
  shared function: inline on the joined rows when the conjunct reads a dataset the cells read a key through,
  `EXISTS` otherwise. Its spine, product-crossing, linkage and witness branches are untouched. Verify 1.5 and 1.6
  pass.
- [x] 4.2 Verify 1.1, 1.9 and the route cases of 1.3 pass: the cells' nested producer now inherits the same filters
  and interns with the other two.

## 5. Goldens, docs, gates

- [x] 5.1 Re-bless the golden SQL and pinned rows that change, each file named to the user first (standing
  condition 1). Verify every diff is an `EXISTS` becoming an inline predicate, a flattened conjunction, a dropped
  duplicate CTE, or a spurious row removed.
- [x] 5.2 Docs: no page changes unless a documented example's output moves; verify with
  `tests/test_doc_examples.py` and the notebook tests in the local test scope.
- [x] 5.3 Run the local test scope (`la-affected-tests --base main` plus the golden, law and row-supply suites this
  change reaches), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check` and
  `npx -y likec4@1.47.0 validate architecture`. Verify all pass.

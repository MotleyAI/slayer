## 1. Tests (pr-tests)

- [x] 1.1 Add `tests/test_dev2420_metric_name_parity.py` on SQLite and DuckDB with the fixture of specs/queries/saved-measures (`orders`: North A [45], B [20, 20, 20]; South C [25, 25], D [60]; metrics `rev`, `city_total`, `rc_total`, row-level `grp` and `placed`) plus the cross-dataset fixture of `tests/_dev1842_fixtures.py`; verify it collects and fails only on the refusal
- [x] 1.2 Parametrise every position (filter, order key, bare aggregation source, source inside `CASE`, positional and keyword aggregation argument, transform input and argument, partition key, plain dimension entry, time-dimension field, `FILTER (WHERE …)`, raw-row filter and order, root-less filter-only, downstream stage) × {local, cross-dataset} × {ungrained, partitioned, row-level} × {`d.m`, `AGG(d.m)`, bare, model-scoped}; assert the same rows as the longhand or the same error type, and equal bound values where a longhand exists; verify each spec scenario maps to a test id
- [x] 1.3 Pin the issue's values: filter `orders.rev > 50` → `North, B` and `South, D`; `avg(orders.rc_total)` → North 52.5, South 55.0; `weighted_avg(orders.amount, weight=orders.city_total)` → North 25.0, South 38.125; the DEV-2387 table over `tests/_dev1866_fixtures.make_inference_storage`
- [x] 1.4 Add result-key assertions (decision 15), the aggregation-frame cases with metrics crossing relationships (decision 11), the composing-metric filter and aggregation-source cases (decision 10), cycle / sibling / diamond cases (decision 13), raw-row forms (decision 14), dimension and time-dimension cases (decision 16), variable cases (decision 17), and a stored metric aggregating another, saved through the engine
- [x] 1.5 Align `tests/test_dev1842_eligibility_errors.py::TestIneligiblePositions`: `test_aggregation_suffix_errors`, `test_plain_dimension_entry_errors`, `test_unselected_filter_errors`, `test_order_by_formula_errors` assert the longhand's outcome; `test_partition_by_member_errors` asserts the longhand's `PartitionKeyError`; delete `test_legal_positions_are_named`; update the module docstring
- [x] 1.6 Align `tests/test_dev1842_binder_measure_resolution.py`: the three `TestAggregationScopeNotExpanded` tests assert expansion equal to the longhand and the class is renamed; `TestTransformArgEligibilityDropped::test_transform_partition_by_measure_not_expanded` asserts equality with `partition_by=orders.status`
- [x] 1.7 Align `tests/test_named_measures.py::TestNamedMeasureSQL::test_aggregating_a_saved_measure_says_to_drop_the_suffix` to the outcome of `sum(sum(orders.revenue))`, and `tests/test_dev2217_output_names.py::test_a_qualified_order_key_naming_a_saved_metric_is_never_count_star` to ordering by the metric, never by the row count
- [x] 1.8 Remove the strict xfail markers on `tests/test_dev2243_model_scoped_metrics.py::test_a_model_scoped_metric_only_in_a_filter` and `tests/test_dev1871_anchors_fold.py::TestFoldPins::test_saved_measure_only_filter_has_the_unit_as_its_anchor`; verify both fail before the implementation and pass after

## 2. Binder

- [x] 2.1 Carry the metric-resolution context on every bind edge: remove `allow_metrics` and the `Optional`, create one immutable context per top-level bind (`bind_expr`, `bind_filter`, order and dimension binding), and pass it through aggregation source, arguments, partition keys, transform arguments and `FILTER (WHERE …)`; verify the filter, order and argument parity tests pass
- [x] 2.2 Delete `_ineligible_saved_metric_error` and `_METRIC_LEGAL_POSITIONS`; verify no production reference remains and the cycle tests pass through an aggregation
- [x] 2.3 Classify an aggregation source by its bound value, not by `Ref`/`DottedRef` spelling or the syntactic `_source_is_reaggregation`; derive the aggregation frame from the bound source; verify the bare-source and frame tests pass
- [x] 2.4 Route a plain dimension entry and a time-dimension field that resolve to a metric through the computed-dimension and expression paths, with the checker raising the longhand's typed errors; verify the dimension and time-dimension tests pass
- [x] 2.5 Make the raw-row refusal follow what a reference resolves to; verify the raw-row tests pass

## 3. Sweep of other readers of the position rule

- [x] 3.1 Check and fix each of: `slayer/engine/population/`, `slayer/core/recommend.py`, `slayer/engine/normalization.py`, `slayer/engine/dataset_reads.py`, `slayer/engine/elaborate_env.py`, `slayer/engine/compile/stages.py`, `slayer/facade/`, `slayer/ir/variables.py`, bind records, `_canonical_if_routed`, `spelled_aggregate_key`; verify the root-less, model-scoped and result-key tests pass
  - Note: the SQL facade (`slayer/facade/translator.py`) still refuses an aggregate over a saved metric (`AGG_OVER_METRIC_MESSAGE`): SQL mode is outside this change's scope (user, option A); DEV-2103 carries it.
- [x] 3.2 Confirm a stored metric that now binds is accepted at save by the same check (system P11); verify the stored-metric test passes

## 4. Docs and architecture

- [x] 4.1 Update `docs/concepts/expressions.md`, `references.md`, `datasets.md` and `terminology.md`, and the MCP help text and tool descriptions that state the two-position rule; verify a grep for "only in a metric expression" and "legal only" under `docs/` and `slayer/` finds nothing
- [x] 4.2 Apply the two tag additions of design.md decision 3 to `architecture/semantics.arc42.md` verbatim; verify `poetry run la-arch-check` passes

## 5. Gates

- [x] 5.1 Run the local test scope, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check` and `openspec validate dev-2420-dataset-metrics-are-refused-as-filter-order --strict`; verify all pass

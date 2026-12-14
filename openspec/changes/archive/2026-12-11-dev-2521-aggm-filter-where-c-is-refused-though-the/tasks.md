## 1. Tests first (pr-tests)

- [x] 1.1 Write `tests/test_filter_on_measures.py` covering every scenario of `aggregations/functional-form` › FILTER applies to every aggregate-valued term, parametrized over positions (metric, filter, order key, aggregation source, aggregation parameter, dimension where an aggregate is accepted) and shapes (dataset metric, `AGG(m)`, derived metric, parenthesised expression, transform, query alias, model-scoped metric, nested metric, metric with its own `FILTER`, `partition_by=`, `window=`, second-order, ranked over rows, ranked over an aggregate, components homed apart), each asserting position parity with the written-out form; plus filtered/unfiltered siblings (distinct keys and values), `m FILTER` beside its written-out form interning to one producer (one CTE in the dry-run SQL), a transform/window over a month with rows but none passing, the field refusal, stored-definition acceptance and save-time refusal, and the `SLAYER`-extension storage and export of a document metric; verify every test fails on the current code for the intended reason
- [x] 1.2 Add the `ossie-l3` scenarios of `queries/ossie-l3-binding` › Model-scoped metrics are judged by their components (filtered `AGG`, enclosing `FILTER`) to the existing `ossie-l3` suite; verify they fail now
- [x] 1.3 Add the `lang/conformance` scenarios (FILTER on a dataset measure, on a `METRIC` measure, each refused under `ossie-l2`) to `tests/test_slayer_sql_measures.py`; verify they fail now
- [x] 1.4 Write `tests/test_aggregate_bucket_attribution.py` covering `queries/time-dimensions` › A time bucket of an aggregate is attributed by the aggregate's grain on a hand-built customer/orders/lineitem DuckDB fixture (populations `orders`, `lineitem`, none; error mode; every bucketing spelling; the undetermined control), plus no association step in the dry-run SQL when the lineitem→orders hop is trusted; verify the warning tests fail now and the control passes
- [x] 1.5 Write `tests/test_coordinate_phase.py` covering `queries/semantics` › An aggregate read by another aggregate answers from any population on the same fixture, with hand-computed index values (with and without the cohort `date_range`), plus one producer for the cohort aggregate in the dry-run SQL; verify the `orders`-rooted case fails now with the regroup assertion
- [x] 1.6 Align the approved existing tests: drop the `filter` cases from `AGG_QUERY_REFUSALS` and the two save-refusal tables in `tests/test_dev2243_model_scoped_metrics.py` and from `tests/test_dev2394_agg_shapes.py`; move the `AGG(sum_sal) FILTER` statement out of `REFUSALS` in `tests/test_slayer_sql_measures.py`; verify the remaining cases still pass
- [x] 1.7 Apply the three approved arc42 tags verbatim (design.md decisions log entry 13) and verify `poetry run la-arch-check` passes

## 2. FILTER on aggregate-valued terms

- [x] 2.1 Add the `Filtered(operand, condition)` node to `core.syntax`: `_with_filters` builds it for every non-aggregation-call primary (native and statement alike), `AggOf(filtered=True)` retires; equality/hash, canonical rendering, `walk_parsed` / `map_refs`, nesting and the `OVER` order — verify the parser tests and 1.1's parse cases pass
- [x] 2.2 In `engine/binding.py`, one distribution function binds the operand, binds `c` once, and rewrites the bound key tree per design D2; `_bind_filtered_agg` becomes its one-aggregation case; the operand-without-rows refusal is a typed error naming the clause — verify 1.1 passes
- [x] 2.3 Lift the refusals in `storage/model_metric_rules.py` (and the dataset-metric save path), running the query binding at save so `c` is checked against every expanded aggregation; store the form only in the `SLAYER` extension of a document entity and export it there — verify 1.1's stored-definition cases pass
- [x] 2.4 Judge a component's `FILTER` as its own plus every enclosing one in `storage/semantic_models._component` / `engine/ossie_l3` — verify 1.2 passes
- [x] 2.5 SLayer SQL: lower `AGG(m) FILTER` and a bare measure with `FILTER` to the native `(<definition>) FILTER (WHERE <c>)` under `slayer`, refuse under `ossie-l2` naming the clause, and round-trip the printer — verify 1.3 passes

## 3. One determination walk

- [x] 3.1 Re-express `grain_member_attributable` through `undetermined_witness` with the home-attributability leaf test and opaque leaf closures; delete `_grain_nodes` / `_grain_node_attributable` — verify 1.4 passes and the association, attribution, row-supply and input-safety suites in the local test scope still pass unchanged

## 4. One phase policy, one answer-slot record

- [x] 4.1 Add the one phase policy for a key's edges (design D7) and route producer discovery (`walk_consumer_positions`), `_walk_attached_reads` and the substitution law through it — verify the cohort aggregate yields one producer (1.5)
- [x] 4.2 Make `compile_synthesized` return each declared root's answer slot keyed by root and phase, and switch every producer-synthesis site in `compile/stages.py` to read it, removing the `internal_map` / `at_grain` / `canonical_of` prediction and the projection-position fallback — verify 1.5 passes and `test_dev1964_dual_phase_consumption.py`, `test_producer_cte_sharing.py` and the re-aggregation and transform-domain suites still pass unchanged

## 5. Docs

- [x] 5.1 Update `slayer/memories/help_content/03_aggregations.md` (FILTER on measures; empty input: `agg(x) FILTER (WHERE c)` NULL vs `sum(iif(c, x, 0))` 0 on a group with rows but none matching) and `04_transforms.md` (`time_shift(cumsum(x), -1, 'year')` is prior year-to-date) — verify by reading the rendered help
- [x] 5.2 Update `docs/concepts/datasets.md` (FILTER on metrics; the `percentile` row is the continuous percentile, `PERCENTILE_CONT`), `docs/concepts/semantic-models.md:91` (drop the `AGG(...) FILTER` refusal), `docs/concepts/expressions.md`, and the `metrics` field description in `slayer/core/query.py` — verify `grep -rn "AGG(...) FILTER" docs/` finds no refusal

## 6. Review round 1

- [x] 6.1 Write the failing tests: the CodeRabbit thread repros (1–12) on the save path, `analyse_model_scoped`, `metric_references` and the stored `SLAYER` placement; population invariance of the save-time verdict; tree fidelity (`parse_slayer_reading(text)` equals `parse_ossie_sql(text)` wherever sqlglot reads the text); the consumer cases; `m FILTER (WHERE c)` under `ossie-l3` (own-dataset condition answers, another dataset raises `E_AMBIGUOUS_MEASURE_GRAIN`, also through a chain of two metrics); threads 13 and 14 and the two nitpicks; verify each fails now
- [x] 6.2 Record `Filtered` source spans in `core.syntax`; `parse_slayer_reading` builds `exp.Filter` in place from them; delete the token rewrite from `core/ossie_validity.py`
- [x] 6.3 Consumers: only a `FILTER`'s condition side counts as aggregated; `_filter_problem` and `_beyond_ossie` walk every enclosing `FILTER`; a `FILTER` on anything but a plain aggregate call is SLayer-only
- [x] 6.4 Move `ModelScope` to a storage-free engine module; one save-time `FILTER` check in `engine/field_dependency.py` binds model-scoped and dataset metrics as a query does; delete `_check_filters`
- [x] 6.5 `ModelScopedAnalysis` carries each filtered metric name's condition datasets; `engine/ossie_l3` judges them against the metric's components
- [x] 6.6 Fix threads 1 (ranked key keeps its source), 5 (inference skips `FILTER` conditions), 6 (distribution visits `args`/`kwargs`), 7 (answer slots by key), 8 (placeholders masked)
- [x] 6.7 Extend the law test in `tests/test_dev2172_one_mode_b_reader.py` to sqlglot's tokenizer (decisions log 28)

## 7. Gates

- [x] 7.1 Run the local test scope (`la-affected-tests --base main` plus the suites named above), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline) and `poetry run la-arch-check` — verify all green

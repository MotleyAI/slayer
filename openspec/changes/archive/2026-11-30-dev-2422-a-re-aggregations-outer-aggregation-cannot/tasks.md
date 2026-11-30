## 1. Tests (pr-tests stage)

- [x] 1.1 Add the dated fixture of `queries/partitioned-aggregates` › Re-aggregation consumes attached operands as datasets (orders rows, to-one `cities`, derived `is_alpha` / `big`, custom `dsum`) as a shared test fixture module, seeded on SQLite and DuckDB; verify a smoke test reads the cells `CRM` and `CR` list
- [x] 1.2 Write executed-value tests for every new scenario of the partitioned-aggregates delta (outer window over cells, cell window time, association, time-axis errors, bucket kept in the grain incl. the ungrained weight, outer FILTER, filtered/unfiltered distinct incl. distinct producers, undetermined condition, FILTER + window, every position, first/last FILTER and window, spine) on SQLite and DuckDB; verify each fails on the current code for the stated reason
- [x] 1.3 Write the stage-equality law test (two-stage query vs `CRM` with `window='3m'`, `'90d'` and `FILTER`); verify it fails today
- [x] 1.4 Write the snapshot-fixture tests of the semantics delta (windowed `first` / `last`, `FILTER (WHERE balance > 0)` error naming `balance`, `FILTER (WHERE customer_id = 100)`); verify they fail today
- [x] 1.5 Write the functional-form row tests (windowed `last` + FILTER, windowed star count over a joined condition) and the trailing-window tests (90-day cell vs row, 1-month identity); verify they fail today
- [x] 1.6 Add a structural test that a windowed outer reads the carrier's rows and never re-joins raw source rows (no multiplied cell); verify it fails or is pending today
- [x] 1.7 With the user's approval, align the pins of the retired refusals: `tests/test_dev1847_gate.py::test_outer_window_fails_closed`, `tests/test_dev2436_ranked_aggregation.py::TestReaggregationRefusals`, `tests/test_dev1976_dimension_values.py` (`reaggregation-window` family), `tests/_dev1871_raise_ledger.py`; verify each now asserts the new behaviour
- [x] 1.8 If the spine scenario fails only through DEV-2517 / DEV-2527 behaviour, stop and ask the user before any strict xfail against that issue

## 2. Binding

- [x] 2.1 In the filtered-aggregation binder, carry the condition on the key (`filter=`) for an attached source instead of refusing or input-masking it; keep the aggregate-in-condition refusal; verify the FILTER-over-cells tests reach the synthesis
- [x] 2.2 Remove the carried-filter-beside-`window=` refusal for every aggregation; verify the row windowed `last` + FILTER and star-count tests pass once 4.1 lands

## 3. Re-aggregation synthesis

- [x] 3.1 Delete `check_reaggregation_no_window` and its raise-ledger row; verify no reference remains (`grep`)
- [x] 3.2 Add the `AggregationFilterError` determination checker next to the parameter checker, judging the whole condition with the parameter's complete-value predicate (dependency closures, derived fields, unanalyzable dependencies fail closed); verify the undetermined-condition tests pass
- [x] 3.3 Let the condition's fields ride the carrier like field parameters, and substitute the condition into the outer aggregate so it masks (built-in) or is carried (ranked, custom) over the cells; verify the outer FILTER and first/last FILTER tests pass
- [x] 3.4 When windowed: check the active bucket is in the union grain (else `TimeAxisError` naming it and the `partition_by=` remedy), then add it to the requested outer grain BEFORE ungrained aggregate parameters are normalised to that grain; verify the time-axis and bucket-kept tests pass
- [x] 3.5 Make the outer producer's single kernel the trailing-window kernel when windowed — cell de-duplication in its association slot, endpoints filled so empty-interval buckets survive — with the carrier's bucket column as each interval row's time and `bucket_end` from each output endpoint; verify the outer-window, cell-window-time and FILTER + window tests pass
- [x] 3.6 Keep unattributable outer dimensions on the existing association of operand cells under a windowed outer; verify the association scenario and the structural no-re-join test pass

## 4. Kernels over rows

- [x] 4.1 Make the trailing-window kernel honour a carried filter on its interval rows (source, ranking key, picked parameters, star count); verify the functional-form row tests and the published "Filtered custom aggregation in a trailing window" pass

## 5. Docs and gates

- [x] 5.1 Update `docs/concepts/expressions.md`: the FILTER section (cells, window composition for ranked and star counts), the re-aggregation paragraph (outer `window=` / `FILTER`), and the `first` / `last` over an aggregate paragraph (drop "refused like any re-aggregation's"); verify `tests/test_doc_examples.py` passes
- [x] 5.2 Run the local test scope (`la-affected-tests --base main` plus the aligned files), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline) and `poetry run la-arch-check`; verify all green

## 1. Tests (pr-tests)

- [ ] 1.1 In `tests/test_dev2420_metric_name_parity.py`, on SQLite and DuckDB over `document_engine` (Appendix B.1), root-less by `customers.region`: `max(orders.total_revenue + count(distinct customers.customer_id))` and `max(AGG(orders.total_revenue) + count(distinct customers.customer_id))`, each in both operand orders, against the written-out formula, comparing rows (NORTH present, NULL) and `row_sources`; verify each fails on `main`
- [ ] 1.2 Add a `row_sources` comparison for `max(revenue_per_customer)` against its formula as a new test (the existing `test_a_model_scoped_metric_as_an_order_key_and_inside_an_aggregation_source` stays as written); verify it fails on `main`
- [ ] 1.3 Add a saved metric whose formula reads another saved metric (a document variant with an `orders` metric reading `total_revenue`) inside a root-less source beside `count(distinct customers.customer_id)`; and `max(d.m + d.m + count(distinct customers.customer_id))` against its written-out formula (design decision 8, codex); verify both fail on `main`
- [ ] 1.4 Add a template "aggregation source beside another dataset's aggregate" in `tests/_dev2420_fixtures.py`, root-less, for every `CROSS_KINDS` and `MODEL_KINDS` kind (`CROSS`: beside an `orders` aggregate; `MODEL`: beside a `customers` aggregate), comparing rows and `row_sources`; verify which cases fail on `main` and that every case maps to the scenario
- [ ] 1.5 Add a routed-path case: the shop fixture's `orders.customer.latest_total` inside a root-less aggregation source beside another dataset's aggregate, against `sum(orders.customer.last_order.amount)` written out, comparing rows and `row_sources` (codex)
- [ ] 1.6 Add a root-less cycle guard: `avg(orders.cyc_a)` and `avg(AGG(orders.cyc_a))` by `orders.region` raise `MetricCycleError` naming `cyc_a` and `cyc_b` (passes before and after; guards against unbounded recursion in row supply) (codex)
- [ ] 1.7 In `tests/test_dev2218_spine_rows.py`, with `orders.rev = sum(amount)` added to `spine_datasets()`: `sum(coalesce(orders.rev, 0) + coalesce(sum(returns.amount), 0))` and the swapped operand order against the formula over `FEB_MAR` and `MAR_JUN`, comparing rows and `row_sources` (`orders`, `returns`); verify it fails on `main`
- [ ] 1.8 Verify each new scenario of `specs/queries/saved-measures/spec.md` maps to a test id, and that the whole new set fails on `main` only where the bug is (guards excepted)

## 2. Row supply

- [ ] 2.1 In `slayer/engine/population/row_supply.py`, add the one resolving walk (design decisions 1–2) and build `_top_aggregates` and `_leaf_paths` on it; `_leaf_paths` returns each nested aggregation with its owner and reference chain as a Pydantic model; verify `ruff` and `basedpyright` report nothing new
- [ ] 2.2 Make `_home`, `_homes`, `_constituent_grain` and `_operands` read each constituent on its own owner with its own chain (decision 3); thread the chain per reference path (decision 4); verify tasks 1.1–1.7 pass and the failing `test_a_model_scoped_metric_as_an_order_key_and_inside_an_aggregation_source` passes
- [ ] 2.3 Confirm `_witnessed` resolves through the same `_saved_metric` and needs no change beyond what its `_operands` call inherits; verify the spine test 1.7 passes

## 3. Gates

- [ ] 3.1 Run the local test scope (`la-affected-tests --base main`, plus `tests/golden`, the law suites and the `test_dev2015*`, `test_dev2212*`, `test_dev2218*`, `test_dev2419*`, `test_dev2429*`, `test_dev1866*`, `test_dev1871*`, `test_dev1847*`, `test_dev1842*`, `test_dev2277*`, `test_dev2243*`, `test_dev2420*` and transform/re-aggregation files); verify all pass with no golden SQL change
- [ ] 3.2 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline), `poetry run la-arch-check` and `openspec validate dev-2523-an-aggregate-over-a-model-scoped-metric-drops --strict`; verify all pass

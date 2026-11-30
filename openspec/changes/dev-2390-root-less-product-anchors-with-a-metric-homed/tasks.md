## 1. Tests (pr-tests stage)

- [ ] 1.1 In `tests/test_dev2212_row_supply.py`, replace `test_a_product_anchor_beside_a_metric_of_its_first_group_is_refused` with the `queries/population` scenarios "A count homed in the first group broadcasts across the second", "A metric reaching the first group through a join supplies only its own regions" and "A product anchor on the spine keeps each home's buckets" (both metrics, spine and not); verify each fails before the implementation
- [ ] 1.2 Add `tests/test_dev2390_product_anchor_homes.py` with the remaining `queries/population` scenarios (group order, filters on either group, metrics of both groups and their ratio, three groups via a test-local `promos` dataset, the named-population refusal), on SQLite and DuckDB; verify the non-regression ones fail before the implementation and the named-population one passes before and after
- [ ] 1.3 In the same file, add the `queries/unrelated-datasets` scenarios: the three modes for `customers.customer_count` and `tickets.ticket_count` (warnings asserted by kind, metric and dimension), the dimension-only product anchor under `error`, and "A product anchor names each metric home" in both group orders; verify the broadcast and error cases fail before the implementation (main raises `PopulationInferenceError`) and the dimension-only case passes before
- [ ] 1.4 In the same file, add compiled-SQL assertions (design decision 9) for the count, spine, filtered and three-group shapes: `tickets` and `promos` occur only in their own producers, the anchor's product relation and uncorrelated `EXISTS` subqueries; verify they fail before the implementation only where the query cannot compile
- [ ] 1.5 In the same file, add the mixed-side filter refusals beside `customers.customer_count` (decision 10): `tickets.priority = customers.region`, `tickets.priority = 'high' or customers.region = 'EAST'`, and a derived `customers` field reading `tickets` through a filter; assert the typed split-conjunct error; verify they pass once the product refusal is gone
- [ ] 1.6 In the same file, add the structural test (decision 3): a single-stage product query's typing pass binds `tickets.priority` anchored at `tickets` (the key the planning pass binds), and `plan_query`, `elaborate_query` and `typing_bind` accept no `scope` argument; verify it fails before the implementation. Calibration: on main the typing pass binds `FieldKey(path=('tickets',), anchor=None)` with public name `customers.tickets.priority`
- [ ] 1.7 Add `tests/test_law_product_factorisation.py` (Law 11): for `customers.customer_count`, `sum(orders.amount)`, `customers.customer_count / orders.total_revenue`, `cumsum(customers.customer_count)` on the spine and `sum(sum(orders.amount))`, with and without the spine and with a filter on each group, the product query's rows equal the reduced query's rows paired with each priority and carrying their values; verify the spine `customers.customer_count` case fails before the implementation (main returns region totals in every month)
- [ ] 1.8 Apply the approved alignment (design decision 13): rename and rewrite `tests/test_dev2218_spine_rows.py` `test_a_saved_spine_pin_refuses_a_product_split_as_direct_execution_does` to `test_a_saved_spine_pin_answers_a_product_split_as_direct_execution_does`; drop the `refuse_product_split` row from `tests/_dev1871_raise_ledger.py`; verify the ledger's own test fails until 2.2 lands
- [ ] 1.9 Apply Law 11 to `architecture/semantics.arc42.md` §3 verbatim from design decision 2, after Law 10; verify `poetry run la-arch-check` passes

## 2. Scope and refusal

- [ ] 2.1 Derive the query scope from the bundle (design decision 3): drop `scope` from `plan_query`, `elaborate_query` and `typing_bind`; make `plan.py` `_universe`, `_framed`, `_stage_scope_and_bundle(_unframed)` and `extensions.apply_query_extensions` return a bundle only; remove `_extended_scope`; update `tests/test_source_bundle_builder.py` mechanically; verify 1.6 passes and `poetry run basedpyright` reports no new error
- [ ] 2.2 Remove `refuse_product_split`, its call in `row_plan` and `_connected` from `slayer/engine/compile/row_supply.py`; verify 1.1's non-spine cases and the ledger test pass

## 3. Producers

- [ ] 3.1 Make one rule decide the dimensions a home reaches (decision 5), read by `row_supply` and by producer synthesis in `slayer/engine/compile/stages.py`; verify the spine cases of 1.1 and 1.7 pass. Calibration: `customers` reaches the spine only through its fanning axis via `orders`, and the non-product query gives (EAST, Jan) 2, (EAST, Feb) 1, (WEST, Jan) 0, (WEST, Feb) 1
- [ ] 3.2 Apply another group's field filter to a host-group home as an uncorrelated existence test, by the path the other-group home already takes; verify the filter cases of 1.2 and 1.7 pass. Calibration: main fails in `generator._render_association_producer_body` with `UnknownReferenceError` on `tickets.priority`
- [ ] 3.3 Verify 1.4's SQL assertions pass

## 4. Modes and warnings

- [ ] 4.1 Infer the product anchor under `broadcast` and `error` beside a metric (decision 6), so each metric resolves the other groups' dimensions per mode; verify 1.3's mode cases pass
- [ ] 4.2 Emit one `unrelated_dataset` warning per metric home in a product anchor, naming the reported population (decision 7); verify 1.3's warning cases pass in both group orders

## 5. Docs and verification

- [ ] 5.1 In `docs/concepts/queries.md`, extend the row-supply bullet "A metric whose aggregates don't reach every dimension" with the product-anchor case; verify `poetry run pytest tests/test_doc_examples.py` passes
- [ ] 5.2 Run the local test scope (`la-affected-tests --base main` plus the row-supply, spine, unrelated-datasets, association and second-order suites); verify all pass
- [ ] 5.3 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check` and `npx likec4 validate architecture`; verify all are clean

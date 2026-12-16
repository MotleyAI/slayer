## 1. Tests (pr-tests stage; nothing for the notebook itself)

- [x] 1.1 Error-mode regression test at the execute boundary, parametrized over a local dimension the home does not
      determine and a cross-dataset one: `to_many_handling: "error"` raises `AssociationError` (exact class), its text
      has no "broadcast". Verify it fails on `main` (base `SlayerError`).
- [x] 1.2 INNER regression test (beside `tests/test_dev2102_query_inner_joins.py`): a query-declared INNER join's
      `semi_join_pushed` warning has `filter_text == "<dataset>.<relationship>.<key> is not null"`, no `_arith`.
      Verify it fails on `main`.
- [x] 1.3 Ledger row in `tests/_dev1871_raise_ledger.py` for the new checker raise (family `association`, owner
      `checker`). Verify `tests/test_dev1871_raise_parity.py` fails until 2.1 lands.
- [x] 1.4 `NAV_EXEMPT` in `tests/test_docs_guards.py` gains `examples/18_first_principles/4_association_nb.ipynb` (same
      terse comment as parts 1–3). Verify the nav-exemption test fails until the notebook exists.
- [x] 1.5 Existing tests pinning the old refusal text ("would broadcast", "error mode: metric '…'", `SlayerError` as the
      only accepted class) listed with the exact change for each; ask the user's approval to align them before editing.

## 2. Engine fixes

- [x] 2.1 `elaborate_env.py`: a checker function beside `check_reaggregation_dims_attributable` raising
      `AssociationError` when `policy.refuses` and an implicit dimension is unattributable (summary names the metric,
      the dimension(s) and the reason; suggestion: omit `to_many_handling` or set `associate`, declare cardinality or a
      covering unique key, or remove the dimension; no "broadcast"). Call it from `compile_query` once the stage is
      compiled, for the first attach recording an unattributable implicit dimension under a refusing policy. Widen `AssociationError`'s docstring per
      design decision 4. Verify 1.1 and 1.3 pass.
- [x] 2.2 Remove the `query_engine._raise_on_error_events` raise once both recording sites (plain arm, re-aggregation
      arm) are shown covered. Verify the error-mode, unrelated-datasets, time-spine, transform-operand-grain,
      degenerate-reaggregation, reagg-combined-inputs and product-anchor suites pass; any behaviour change from the
      earlier refusal (a pruned stage now refused) is raised with the user, not absorbed.
- [x] 2.3 Regenerate the `fanning/dim_error_mode` entries of `tests/golden/dev1900_sql_baseline.json` (class
      `AssociationError`, new text) with the golden's own regeneration path. Verify `tests/test_dev1900_golden_sql.py`.
- [x] 2.4 `bind_inputs.py` step 4: append `".".join(restriction.parts) + " is not null"` instead of `None`. Verify 1.2
      and the INNER-join suite pass.

## 3. Notebook `docs/examples/18_first_principles/4_association_nb.ipynb`

Every check below is a one-line `assert` (design decision 1); no `DEV-` keys anywhere; metric entries use `alias`;
current spellings only (`filter`, time-dimension `field`).

- [x] 3.1 Header markdown (title "SLayer from first principles, part 4: population and association", one-line purpose,
      CLI `slayer datasources create demo --years 3 --ingest` + one `slayer query` as markdown, prerequisites: a source
      checkout with the `client` extra and Jupyter started in the notebook's folder, the same in parts 1–3). Setup cell as
      part 3 (`sql()`, `refusal()`, `run()`), plus `response()` returning the full response;
      `DeprecatedInputFutureWarning` → error, `AssociatedGrainWarning` ignored. `cutoff` = `max(orders.ordered_at)` − 1
      month by hand SQL, as an ISO literal.
- [x] 3.2 Existence: `count(customers.*)` with filter `orders.ordered_at >= '<cutoff>'` equals hand
      `count(DISTINCT customer_id)`, beside the naive `JOIN` count (larger); response has `semi_join_pushed`.
      Disjunction `customers.loyalty_tier = 'gold' or orders.ordered_at >= '<cutoff>'` equals the hand union, and a
      gold customer without a recent order exists (hand SQL > 0). `not orders.status = 'cancelled'` equals hand
      non-cancelled customers and differs from hand "no cancelled order". `orders.id is null`: customers count equals
      hand (0); `stores.name` with `count(stores.*)` and that filter is exactly `['Los Angeles']`, equal to hand SQL.
      "Has no cancelled order": `count(customers.*)` with filter `not contains(collect(orders.status,
      partition_by=customers.id), 'cancelled')` equals the hand count; without `partition_by=` it returns no row.
- [x] 3.3 Association: `sum(orders.order_total)` by `products.type` — each cell equals the hand sum over distinct
      orders with an item of that type (NULL cell: orders with no items); cells sum to more than the total row (same
      metric, no dimensions); `associated` warning. One order with items of both types (hand SQL), its total counted in
      both cells. `count(customers.*)` by type equals hand `count(DISTINCT customer_id)` per type.
      `sum(orders.order_total, partition_by=[])` by type: the total on every row, no `associated` warning. The same
      association query with `"to_many_handling": "error"` → `refusal(..., AssociationError)`.
- [x] 3.4 Partition keys: `sum(orders.order_total, partition_by=products.type)` by `products.type` equals the plain
      association per type with no `associated` warning; under `"error"` → `PartitionKeyError`; a computed dimension
      `orders.order_total * supplies.cost` used as `partition_by=` key → `UnsafeRelationshipInputError` in both modes.
- [x] 3.5 Windowed: population `customers`, time dimension `orders.ordered_at` by month, `count(customers.*,
      window='1y')`; for the 13th month of the range and the last month, equals hand count of customers with an order
      in the trailing year.
- [x] 3.6 Populations: `count(orders.*)` by `stores.name` with population `stores`, `orders`, none, side by side; Los
      Angeles only under `stores` with 0; shared rows equal. Row supply: `sum(orders.order_total)` by `stores.name`
      omits Los Angeles; adding `count(stores.*)` brings it back; existing values unchanged.
- [x] 3.7 Anchor rows: by `stores.name` with no population, `sum(orders.order_total)` lists only stores with orders;
      `sum(orders.order_total, partition_by=[])` lists exactly the stores (hand SQL), the no-dimension total on every
      row; both together list every store, the plain sum NULL for stores with no orders.
- [x] 3.8 Sibling metric: `count(tweets.*)` by `customers.id`, then with `count(orders.*)` added: every first row
      present with the same value, plus exactly the customers with orders but no tweets (hand SQL, > 0).
- [x] 3.9 No metrics: `stores.name` alone gives all stores (hand SQL), Los Angeles included. No dimensions:
      `count(orders.*)` with a filter matching nothing returns one row. `products.type` × `promotions.id`
      dimension-only equals the hand distinct linked pairs. Field filter `orders.status = 'completed'` on
      `count(orders.*)` by `stores.name`: rows a subset of the unfiltered rows. Only metrics supply rows: the row-supply
      query plus filter `count(stores.*) > 0`, and separately order on `count(stores.*)`: Los Angeles absent in both.
- [x] 3.10 Raw rows: population `orders`, `distinct_dimension_values: false`, `orders.id` + `orders.status`: row count
      equals hand order count; adding `items.sku` → `DistinctDimensionValuesError`. Markdown: no product-of-groups
      example (design decision 14).
- [x] 3.11 List field: `count(orders.*)` by `orders.item_skus.value` equals hand distinct orders per sku;
      `contains(orders.item_skus, '<sku>')` equals hand; grouping by `orders.item_skus` carries `whole_list`.
- [x] 3.12 INNER: extension on `customers` repeating its tweets edge with `"join_type": "inner"`: `count(customers.*)`
      equals the same query with filter `tweets.id is not null` and hand customers with a tweet; by
      `customers.loyalty_tier` with `count(orders.*)`, the INNER and filter versions are equal row for row.
- [x] 3.13 What follows: `sum(orders.order_total)` and `count(customers.*)` filtered to `products.type = 'beverage'`
      with no dimensions equal the beverage cells of 3.3. Contrast: hand SQL `EXISTS` slice vs `JOIN … GROUP BY`
      beverage cell, asserted different, the `EXISTS` one equal to SLayer. Adding a metric: with population `stores`,
      `count(orders.*)` by `stores.name` before and after adding `count(stores.*)` has the same rows and values; with
      none, markdown pointing at 3.8. Combining: rows of `sum(orders.order_total) / count(items.*)` by `stores.name` contain those of each operand.
      Home rows: `sum(orders.order_total)` by `customers.loyalty_tier` (NULL cell included) sums to the total.
- [x] 3.14 Execute with `poetry run jupyter nbconvert --to notebook --execute --inplace`; verify
      `poetry run pytest tests/integration/test_notebooks.py -m integration -k first_principles` and
      `tests/test_docs_guards.py` pass.

## 4. Parts 1–3 and finish

- [x] 4.1 Re-execute parts 1–3; diff stored outputs: unchanged except reworded refusal text.
- [x] 4.2 Lint, type-check ratchet and `la-arch-check` green.
- [x] 4.3 Comment on DEV-2595: partition-key resolution, dice contrast, no product-of-groups shape (with the probe's
      errors), the found gaps (DEV-2597, DEV-2522 widening, the two fixes here).
- [x] 4.4 Update `external-brain-prototype/SLayer blog series/6 Which rows exist - population and association.md` from
      the notebook outputs (numbers, error classes, the partition-key rule, the contrast).
- [x] 4.5 `docs/concepts/queries.md` Population: the dimension anchor is the closest dataset determining every
      dimension (fewest relationship hops), and a tie is between closest candidates.
